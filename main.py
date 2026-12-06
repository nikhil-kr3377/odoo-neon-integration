"""
Odoo -> QED item sync service (FastAPI, deployed on Render).

    Odoo product.template                 ->  QED "SMEItem"
    Odoo product category (or custom fld) ->  QED "SMEItemConfiguration"   (matched by name)
    Odoo product attributes               ->  "SMEItem".<column> chosen by
                                              "SMEItemConfigurationDetail" (labelName -> keyName)

Odoo only needs to send the product id. The service reads the full product and its
attributes back from the Odoo JSON-2 API, so the data is always current.
"""

import html
import hmac
import json
import logging
import os
import re
import uuid
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import psycopg
import requests
from fastapi import FastAPI, HTTPException, Request
from psycopg import sql
from starlette.concurrency import run_in_threadpool

app = FastAPI(title="Odoo to QED item sync")
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("odoo-qed-sync")


# --------------------------------------------------------------------------- settings
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
# Defaults are the test org / user created by sql/02_seed_test_data.sql.
# Set QED_ORG_ID / QED_SYSTEM_USER_ID in Render only when moving to the real QED data.
QED_ORG_ID = os.getenv("QED_ORG_ID") or "00000000-0000-4000-8000-000000000001"          # QED_Client_Org.id
# Fallback for createBy / updateby, used only when Odoo returns no creator / editor
QED_SYSTEM_USER_ID = os.getenv("QED_SYSTEM_USER_ID") or "00000000-0000-4000-8000-000000000002"

# Odoo users who are not in QED yet are added to "User" with these values
QED_USER_AUTH_PROVIDER = "odoo"                                   # "authUid" = Odoo res.users id
QED_NEW_USER_TYPE = os.getenv("QED_NEW_USER_TYPE", "ManufacturerUser")   # enum USER_TYPE
QED_NEW_USER_ROLE = os.getenv("QED_NEW_USER_ROLE", "ManufacturerUser")   # enum USER_ROLE

ODOO_URL = os.getenv("ODOO_URL", "").rstrip("/")
ODOO_API_KEY = os.getenv("ODOO_API_KEY", "")
ODOO_DB = os.getenv("ODOO_DB", "")                              # only needed if the Odoo server hosts several DBs
ODOO_CONFIG_FIELD = os.getenv("ODOO_CONFIG_FIELD", "").strip()  # e.g. x_qed_configuration; empty = use product category

# Custom fields on product.template that hold QED's SKU Code and UPC Code
# (not Odoo's Internal Reference / Barcode, which mean something else).
ODOO_SKU_FIELD = os.getenv("ODOO_SKU_FIELD", "x_sku_code").strip()
ODOO_UPC_FIELD = os.getenv("ODOO_UPC_FIELD", "x_upc_code").strip()
ODOO_DATA_LINKS_FIELD = os.getenv("ODOO_DATA_LINKS_FIELD", "x_data_links").strip()
ODOO_MAX_SCAN_FIELD = os.getenv("ODOO_MAX_SCAN_FIELD", "x_max_scan_count").strip()

# Schema holding the QED tables: "marketplace" for testing, the QED schema (e.g. "public") later.
DB_SCHEMA = os.getenv("DB_SCHEMA", "marketplace").strip()
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", DB_SCHEMA):
    raise RuntimeError(f"Invalid DB_SCHEMA '{DB_SCHEMA}'")


def qualified(table):
    """marketplace + SMEItem -> marketplace."SMEItem" (DB_SCHEMA is validated above)."""
    return f'"{DB_SCHEMA}"."{table}"'


T_ITEM = qualified("SMEItem")
T_CONFIG = qualified("SMEItemConfiguration")
T_CONFIG_DETAIL = qualified("SMEItemConfigurationDetail")
T_FAILURES = qualified("webhook_sync_failures")
T_USER = qualified("User")


# --------------------------------------------------------------------------- SMEItem columns
ATTRIBUTE_COLUMNS = [f"attribute{i}" for i in range(1, 16)]
STANDARD_COLUMNS = [
    "name", "category", "shortdescription", "description", "upcCode",
    "skuCode", "identifierCode", "dataLinks", "maxscancountallowed",
]
# Whitelist: a keyName is only ever turned into a column name if it is in here.
WRITABLE_COLUMNS = STANDARD_COLUMNS + ATTRIBUTE_COLUMNS

# Hard varchar limits of SMEItem (Prisma @db.VarChar)
COLUMN_LIMITS = {"shortdescription": 500, "description": 2000}

# Character Length given to labels that are created automatically for new Odoo attributes
NEW_LABEL_LENGTH = int(os.getenv("NEW_LABEL_LENGTH", "250"))

def compact(text):
    """'SKU Code' / 'sku_code' / 'skuCode' -> 'skucode' (used for lenient matching)."""
    return re.sub(r"[^a-z0-9]", "", str(text or "").lower())


COLUMN_BY_KEY = {compact(c): c for c in WRITABLE_COLUMNS}
COLUMN_BY_KEY.update({
    "itemname": "name",
    "productname": "name",
    "sku": "skuCode",
    "upc": "upcCode",
    "barcode": "upcCode",
    "datalink": "dataLinks",
    "maxscancount": "maxscancountallowed",
})


def resolve_column(key_name, label_name):
    """Which SMEItem column a configuration label writes to (keyName first, then labelName)."""
    for candidate in (key_name, label_name):
        column = COLUMN_BY_KEY.get(compact(candidate))
        if column:
            return column
    return None


def clean(value):
    """Odoo returns False for empty fields; turn False / '' / whitespace into None."""
    if value is None or value is False:
        return None
    text = str(value).strip()
    return text or None


def strip_html(value):
    """Odoo 'description' is an HTML field; store it as plain text."""
    if not value:
        return None
    text = re.sub(r"<\s*br\s*/?>|</p\s*>|</div\s*>|</li\s*>", "\n", str(value), flags=re.I)
    text = html.unescape(re.sub(r"<[^>]+>", "", text))
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text).strip()
    return text or None


class SyncError(Exception):
    """A sync failure with the HTTP status to return and whether a retry can help."""

    def __init__(self, message, status_code=500, retryable=True):
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


def as_sync_error(exc):
    if isinstance(exc, SyncError):
        return exc
    log.exception("Unexpected sync error")
    return SyncError(f"Unexpected error: {exc}", 500, retryable=True)


def check_secret(secret):
    if not hmac.compare_digest(secret.encode(), WEBHOOK_SECRET.encode()):
        raise HTTPException(status_code=401, detail="Unauthorized")


# --------------------------------------------------------------------------- database
# Prisma-only URL parameters that libpq (psycopg) does not understand
_PRISMA_ONLY_PARAMS = {
    "schema", "connection_limit", "pool_timeout", "pgbouncer",
    "socket_timeout", "statement_cache_size", "connect_timeout_ms",
}


def _database_url():
    url = os.getenv("DATABASE_URL")
    if not url:
        return None
    parts = urlsplit(url)
    query = [(k, v) for k, v in parse_qsl(parts.query) if k not in _PRISMA_ONLY_PARAMS]
    return urlunsplit(parts._replace(query=urlencode(query)))


def get_db_connection():
    """Use the same DATABASE_URL as the QED Prisma app, or the PG* variables."""
    url = _database_url()
    if url:
        return psycopg.connect(url)
    return psycopg.connect(
        host=os.environ["PGHOST"],
        port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
        sslmode=os.environ.get("PGSSLMODE", "require"),
    )


# --------------------------------------------------------------------------- Odoo API
PRODUCT_FIELDS = [
    "id", "name", ODOO_SKU_FIELD, ODOO_UPC_FIELD, ODOO_DATA_LINKS_FIELD, ODOO_MAX_SCAN_FIELD,
    "description_sale", "description", "categ_id", "active",
    "create_uid", "write_uid",          # Odoo user who created / last changed the product
]


def odoo_call(model, method, payload):
    if not ODOO_URL or not ODOO_API_KEY:
        raise SyncError("ODOO_URL / ODOO_API_KEY are not configured", 500, retryable=False)

    headers = {
        "Authorization": f"bearer {ODOO_API_KEY}",
        "Content-Type": "application/json",
        "User-Agent": "odoo-qed-sync",
    }
    if ODOO_DB:
        headers["X-Odoo-Database"] = ODOO_DB

    try:
        response = requests.post(
            f"{ODOO_URL}/json/2/{model}/{method}",
            headers=headers, json=payload, timeout=30,
        )
    except requests.RequestException as exc:
        raise SyncError(f"Odoo is unreachable: {exc}", 502) from exc

    if not response.ok:
        raise SyncError(
            f"Odoo {model}.{method} returned {response.status_code}: {response.text[:500]}", 502
        )
    return response.json()


def fetch_odoo_product(odoo_id):
    fields = PRODUCT_FIELDS + ([ODOO_CONFIG_FIELD] if ODOO_CONFIG_FIELD else [])
    rows = odoo_call("product.template", "read", {"ids": [odoo_id], "fields": fields})
    if not rows:
        # Retryable: a just-created product may not be visible yet.
        raise SyncError(f"Odoo product {odoo_id} was not found", 404, retryable=True)
    return rows[0]


def fetch_odoo_attributes(odoo_id):
    """Returns {compact(attribute name): {"name": "Dial Size", "value": "42 mm"}}.
    Several values on one attribute line are joined with ', '."""
    lines = odoo_call("product.template.attribute.line", "search_read", {
        "domain": [["product_tmpl_id", "=", odoo_id]],
        "fields": ["attribute_id", "value_ids"],
        "limit": 200,
    })

    value_ids = sorted({v for line in lines for v in (line.get("value_ids") or [])})
    value_names = {}
    if value_ids:
        values = odoo_call("product.attribute.value", "read", {"ids": value_ids, "fields": ["name"]})
        value_names = {v["id"]: v["name"] for v in values}

    attributes = {}
    for line in lines:
        attribute = line.get("attribute_id")
        if not attribute:
            continue
        names = [value_names[v] for v in (line.get("value_ids") or []) if v in value_names]
        if names:
            attributes[compact(attribute[1])] = {"name": attribute[1], "value": ", ".join(names)}
    return attributes


def odoo_uid(value):
    """create_uid / write_uid come as [id, "name"] or False."""
    return value[0] if isinstance(value, list) and value else None


def fetch_odoo_users(user_ids):
    """{odoo user id: {"id", "name", "login", "email"}} for the given res.users ids."""
    ids = sorted({uid for uid in user_ids if uid})
    if not ids:
        return {}
    rows = odoo_call("res.users", "read", {"ids": ids, "fields": ["name", "login", "email"]})
    return {row["id"]: row for row in rows}


def configuration_name(product):
    """Which QED configuration (Watch, Earbud...) this product belongs to."""
    if ODOO_CONFIG_FIELD:
        value = product.get(ODOO_CONFIG_FIELD)
        if isinstance(value, list):              # many2one -> [id, "name"]
            value = value[1]
        if clean(value):
            return clean(value)

    category = product.get("categ_id")           # [id, "All / Watch"]
    if category:
        return category[1].split("/")[-1].strip()

    raise SyncError(
        "The product has no QED configuration (set its product category in Odoo)",
        400, retryable=False,
    )


# --------------------------------------------------------------------------- QED users
def odoo_user_email(user):
    """User.email is required and unique in QED: Odoo email, else login if it is an email."""
    for value in (user.get("email"), user.get("login")):
        value = clean(value)
        if value and "@" in value:
            return value.lower()
    return f"odoo-user-{user['id']}@odoo.local"


def find_qed_user(cur, odoo_user_id, email):
    """A QED user already linked to this Odoo user, or an existing QED user with the same email."""
    cur.execute(
        f"""
        SELECT id FROM {T_USER}
        WHERE ("authProvider" = %s AND "authUid" = %s) OR lower(email) = lower(%s)
        ORDER BY ("authProvider" = %s) DESC
        LIMIT 1
        """,
        (QED_USER_AUTH_PROVIDER, str(odoo_user_id), email, QED_USER_AUTH_PROVIDER),
    )
    row = cur.fetchone()
    return row[0] if row else None


def ensure_qed_user(cur, odoo_user, dry_run=False):
    """Return (QED User.id, created?) for an Odoo user, inserting the user into QED first
    if it is not there. In a dry run nothing is inserted and the id of a new user is None."""
    email = odoo_user_email(odoo_user)
    user_id = find_qed_user(cur, odoo_user["id"], email)
    if user_id:
        return user_id, False
    if dry_run:
        return None, True

    name = clean(odoo_user.get("name")) or email
    first_name, _, last_name = name.partition(" ")
    cur.execute(
        f"""
        INSERT INTO {T_USER}
            ("id", "authProvider", "authUid", "type", "role", "email",
             "displayName", "firstName", "lastName", "orgId", "timestamp")
        VALUES (%s, %s, %s, %s::"{DB_SCHEMA}"."USER_TYPE", %s::"{DB_SCHEMA}"."USER_ROLE", %s,
                %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT DO NOTHING
        """,
        (str(uuid.uuid4()), QED_USER_AUTH_PROVIDER, str(odoo_user["id"]),
         QED_NEW_USER_TYPE, QED_NEW_USER_ROLE, email,
         name, first_name, last_name or None, QED_ORG_ID),
    )
    created = cur.rowcount == 1

    # Re-read: also covers a parallel sync that inserted the same user a moment earlier
    user_id = find_qed_user(cur, odoo_user["id"], email)
    if not user_id:
        raise SyncError(f"Could not create QED user for Odoo user {odoo_user['id']} ({email})", 500)
    if created:
        log.info("Created QED user %s for Odoo user %s (%s)", user_id, odoo_user["id"], email)
    return user_id, created


def resolve_users(cur, odoo_users, creator_uid, updater_uid, dry_run=False):
    """QED user ids for the Odoo creator and last editor of the product.
    Returns (createBy id, updateby id, list of users created in QED)."""
    resolved, created = {}, []
    for uid in dict.fromkeys(u for u in (creator_uid, updater_uid) if u):
        odoo_user = odoo_users.get(uid)
        if not odoo_user:
            continue
        qed_id, was_created = ensure_qed_user(cur, odoo_user, dry_run=dry_run)
        resolved[uid] = qed_id
        if was_created:
            created.append({"odoo_user_id": uid, "name": odoo_user.get("name"),
                            "email": odoo_user_email(odoo_user)})

    creator_id = resolved.get(creator_uid) or QED_SYSTEM_USER_ID
    updater_id = resolved.get(updater_uid) or creator_id
    return creator_id, updater_id, created


# --------------------------------------------------------------------------- QED tables
# Labels every automatically created configuration starts with (the standard fields of
# QED's Add Item form). (labelName, keyName, labelType, isMandatory, characterLength)
DEFAULT_LABELS = [
    ("Category", "category", "text", False, 100),
    ("Item Name", "name", "text", True, 100),
    ("SKU Code", "skuCode", "text", False, 100),
    ("UPC Code", "upcCode", "text", False, 100),
    ("Short Description", "shortdescription", "textarea", False, 250),
    ("Description", "description", "textarea", False, 500),
    ("Data Links", "dataLinks", "text", False, 250),
    ("Max Scan Count Allowed", "maxscancountallowed", "number", False, 10),
]


def find_configuration(cur, config_name):
    cur.execute(
        f"""
        SELECT id
        FROM {T_CONFIG}
        WHERE "orgId" = %s
          AND "isActive" = true
          AND lower(trim(name)) = lower(trim(%s))
        ORDER BY "createdAt" DESC
        LIMIT 1
        """,
        (QED_ORG_ID, config_name),
    )
    row = cur.fetchone()
    return row[0] if row else None


def insert_detail(cur, config_id, label, key_name, label_type, mandatory, length, user_id):
    cur.execute(
        f"""
        INSERT INTO {T_CONFIG_DETAIL}
            ("id", "configurationId", "labelName", "keyName", "labelType",
             "isMandatory", "isSortable", "isSearchable", "isDisplayed",
             "characterLength", "updateby", "timestamp")
        VALUES (%s, %s, %s, %s, %s, %s, false, false, true, %s, %s, CURRENT_TIMESTAMP)
        """,
        (str(uuid.uuid4()), config_id, label, key_name, label_type, mandatory, length, user_id),
    )


def get_configuration(cur, config_name, user_id, dry_run=False):
    """Find the configuration by name, or create it with the default labels.
    Returns (configuration id, labels, created?). In a dry run nothing is created
    and the id is None."""
    config_id = find_configuration(cur, config_name)
    if config_id:
        return config_id, read_details(cur, config_id), False

    if dry_run:
        return None, [
            {"labelName": l, "keyName": k, "labelType": t, "isMandatory": m, "characterLength": n}
            for l, k, t, m, n in DEFAULT_LABELS
        ], True

    # Two products of the same new category can arrive together: lock, then check again.
    cur.execute(
        "SELECT pg_advisory_xact_lock(hashtext(%s))",
        (f"qed-config-name:{QED_ORG_ID}:{config_name.strip().lower()}",),
    )
    config_id = find_configuration(cur, config_name)
    if config_id:
        return config_id, read_details(cur, config_id), False

    config_id = str(uuid.uuid4())
    cur.execute(
        f"""
        INSERT INTO {T_CONFIG}
            ("id", "orgId", "name", "isActive", "createBy", "updateby", "timestamp")
        VALUES (%s, %s, %s, true, %s, %s, CURRENT_TIMESTAMP)
        """,
        (config_id, QED_ORG_ID, config_name.strip(), user_id, user_id),
    )
    for label, key_name, label_type, mandatory, length in DEFAULT_LABELS:
        insert_detail(cur, config_id, label, key_name, label_type, mandatory, length, user_id)

    log.info("Created QED configuration '%s' (%s)", config_name.strip(), config_id)
    return config_id, read_details(cur, config_id), True


def read_details(cur, config_id):
    cur.execute(
        f"""
        SELECT "labelName", "keyName", "labelType", "isMandatory", "characterLength"
        FROM {T_CONFIG_DETAIL}
        WHERE "configurationId" = %s
        """,
        (config_id,),
    )
    return [
        {"labelName": r[0], "keyName": r[1], "labelType": r[2],
         "isMandatory": r[3], "characterLength": r[4]}
        for r in cur.fetchall()
    ]


def ensure_labels(cur, config_id, details, attributes, user_id, dry_run=False):
    """Give every Odoo attribute a label in the QED configuration.

    An attribute that already has a label (same name, case and spaces ignored) uses it.
    A new attribute gets a new SMEItemConfigurationDetail row whose keyName is the next
    free attribute1..attribute15 column of this configuration.
    Returns (details incl. new labels, list of created labels, warnings).
    """
    def unlabelled(current):
        labelled = {compact(d["labelName"]) for d in current}
        return [key for key in attributes if key not in labelled]

    details = list(details)
    if not unlabelled(details):
        return details, [], []

    if not dry_run:
        # Only one sync at a time may add labels to a configuration; re-read after the lock
        # so two products with the same new attribute don't create it twice.
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"qed-config:{config_id}",))
        details = read_details(cur, config_id)

    used_columns = {resolve_column(d["keyName"], d["labelName"]) for d in details}
    free_columns = [c for c in ATTRIBUTE_COLUMNS if c not in used_columns]
    created, warnings = [], []

    for key in unlabelled(details):
        attribute = attributes[key]
        if not free_columns:
            warnings.append(
                f"Odoo attribute '{attribute['name']}' was not saved: all 15 attribute "
                f"columns of this configuration are already used"
            )
            continue

        column = free_columns.pop(0)
        length = max(NEW_LABEL_LENGTH, len(attribute["value"]))
        if not dry_run:
            insert_detail(cur, config_id, attribute["name"], column, "text", False, length, user_id)
        details.append({"labelName": attribute["name"], "keyName": column, "labelType": "text",
                        "isMandatory": False, "characterLength": length})
        created.append({"labelName": attribute["name"], "keyName": column})

    if created and not dry_run:
        cur.execute(
            f'UPDATE {T_CONFIG} SET "timestamp" = CURRENT_TIMESTAMP, updateby = %s WHERE id = %s',
            (user_id, config_id),
        )
        log.info("Added labels to configuration %s: %s", config_id, created)

    return details, created, warnings


def build_item_values(product, attributes, details):
    """Map an Odoo product onto SMEItem columns using the configuration's labels.

    - Standard Odoo fields fill the standard columns (name, skuCode, upcCode ...).
    - An Odoo attribute whose name equals a label's labelName fills that label's column
      (usually attribute1..attribute15, but it can also fill e.g. 'Max Scan Count Allowed').
    - attribute1..15 not used by the configuration are cleared, so stale values disappear.
    """
    category = product.get("categ_id")
    values = {column: None for column in ATTRIBUTE_COLUMNS}
    values.update({
        "name": clean(product.get("name")),
        "category": category[1].split("/")[-1].strip() if category else None,
        "skuCode": clean(product.get(ODOO_SKU_FIELD)),     # Odoo custom field "SKU Code"
        "upcCode": clean(product.get(ODOO_UPC_FIELD)),     # Odoo custom field "UPC Code"
        "dataLinks": clean(product.get(ODOO_DATA_LINKS_FIELD)),            # "Data Links"
        "maxscancountallowed": clean(product.get(ODOO_MAX_SCAN_FIELD)),    # "Max Scan Count Allowed"
        "shortdescription": clean(product.get("description_sale")),
        "description": strip_html(product.get("description")),
    })

    errors, warnings = [], []

    for detail in details:
        label = detail["labelName"]
        column = resolve_column(detail["keyName"], label)
        attribute = attributes.get(compact(label))

        if column is None:
            message = (f"Label '{label}' has keyName '{detail['keyName']}', "
                       f"which is not a column of SMEItem")
            (errors if detail["isMandatory"] or attribute else warnings).append(message)
            continue

        if attribute:
            values[column] = attribute["value"]

        value = values.get(column)
        if detail["isMandatory"] and clean(value) is None:
            errors.append(f"'{label}' is mandatory in the QED configuration but is empty in Odoo")
            continue

        limit = detail["characterLength"]
        if value is not None and column != "maxscancountallowed" and limit and len(str(value)) > limit:
            values[column] = str(value)[:limit]
            warnings.append(f"'{label}' was cut to {limit} characters")

    if not values.get("name"):
        errors.append("Item name is empty")

    if "maxscancountallowed" in values:
        raw = clean(values["maxscancountallowed"])
        try:
            values["maxscancountallowed"] = int(float(raw)) if raw else 0
        except ValueError:
            errors.append(f"'Max Scan Count Allowed' must be a number, got '{raw}'")

    for column, limit in COLUMN_LIMITS.items():
        if values.get(column) and len(values[column]) > limit:
            values[column] = values[column][:limit]
            warnings.append(f"{column} was cut to {limit} characters (database limit)")

    if errors:
        raise SyncError("; ".join(errors), 400, retryable=False)

    return values, warnings


def upsert_item(cur, odoo_id, config_id, values, is_active, creator_id, updater_id):
    odoo_key = str(odoo_id)

    # Two webhooks for the same product never run this block at the same time.
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"odoo-item:{QED_ORG_ID}:{odoo_key}",))

    # 1) item already linked to this Odoo product
    cur.execute(
        f'SELECT id, "index" FROM {T_ITEM} WHERE "orgId" = %s AND applicationproductid = %s',
        (QED_ORG_ID, odoo_key),
    )
    row = cur.fetchone()

    # 2) item created manually in QED with the same SKU, not linked yet
    if row is None and values.get("skuCode"):
        cur.execute(
            f"""
            SELECT id, "index" FROM {T_ITEM}
            WHERE "orgId" = %s AND "skuCode" = %s AND applicationproductid IS NULL
            ORDER BY id LIMIT 1
            """,
            (QED_ORG_ID, values["skuCode"]),
        )
        row = cur.fetchone()

    columns = {
        **values,
        "configurationId": config_id,
        "applicationproductid": odoo_key,
        "isActive": is_active,
        "updateby": updater_id,            # last Odoo editor
    }

    if row:
        assignments = sql.SQL(", ").join(
            sql.SQL("{} = %s").format(sql.Identifier(c)) for c in columns
        )
        cur.execute(
            sql.SQL('UPDATE {} SET {}, "timestamp" = CURRENT_TIMESTAMP WHERE id = %s')
            .format(sql.Identifier(DB_SCHEMA, "SMEItem"), assignments),
            [*columns.values(), row[0]],
        )
        return row[0], row[1], "updated"

    # 3) new item. "index" and "timestamp" are filled by Prisma in the QED app, so set them here.
    columns.update({
        "index": str(uuid.uuid4()),
        "orgId": QED_ORG_ID,
        "createBy": creator_id,            # Odoo user who created the product
    })
    cur.execute(
        sql.SQL('INSERT INTO {} ({}, "timestamp") VALUES ({}, CURRENT_TIMESTAMP) '
                'RETURNING id, "index"').format(
            sql.Identifier(DB_SCHEMA, "SMEItem"),
            sql.SQL(", ").join(sql.Identifier(c) for c in columns),
            sql.SQL(", ").join(sql.Placeholder() for _ in columns),
        ),
        list(columns.values()),
    )
    item_id, item_index = cur.fetchone()
    return item_id, item_index, "created"


# --------------------------------------------------------------------------- sync
def sync_product(odoo_id, dry_run=False):
    product = fetch_odoo_product(odoo_id)
    attributes = fetch_odoo_attributes(odoo_id)
    config_name = configuration_name(product)

    creator_uid = odoo_uid(product.get("create_uid"))
    updater_uid = odoo_uid(product.get("write_uid")) or creator_uid
    odoo_users = fetch_odoo_users([creator_uid, updater_uid])

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            # 1) the Odoo users must exist in QED before anything references them
            creator_id, updater_id, new_users = resolve_users(
                cur, odoo_users, creator_uid, updater_uid, dry_run=dry_run
            )
            # 2) configuration and labels, 3) the item
            config_id, details, config_created = get_configuration(
                cur, config_name, updater_id, dry_run=dry_run
            )
            details, new_labels, label_warnings = ensure_labels(
                cur, config_id, details, attributes, updater_id, dry_run=dry_run
            )
            values, warnings = build_item_values(product, attributes, details)
            warnings = label_warnings + warnings

            if dry_run:
                return {
                    "dry_run": True,
                    "odoo_product_id": odoo_id,
                    "configuration": config_name,
                    "configuration_id": config_id,
                    "configuration_to_create": config_created,
                    "labels_to_create": new_labels,
                    "users_to_create": new_users,
                    "smeitem_values": values,
                    "warnings": warnings,
                }

            item_id, item_index, action = upsert_item(
                cur, odoo_id, config_id, values, bool(product.get("active", True)),
                creator_id, updater_id,
            )

            # Earlier failures for this product are now fixed
            cur.execute(
                f"""
                UPDATE {T_FAILURES}
                SET sync_status = 'RESOLVED'
                WHERE odoo_product_id = %s AND sync_status IN ('PENDING', 'FAILED')
                """,
                (odoo_id,),
            )

    log.info("Odoo product %s %s as SMEItem %s", odoo_id, action, item_id)
    return {
        "success": True,
        "action": action,
        "odoo_product_id": odoo_id,
        "smeitem_id": item_id,
        "smeitem_index": item_index,
        "configuration": config_name,
        "configuration_created": config_created,
        "labels_created": new_labels,
        "users_created": new_users,
        "created_by": creator_id,
        "updated_by": updater_id,
        "warnings": warnings,
    }


def log_sync_failure(odoo_id, product_name, payload, error):
    """Keep one open failure row per product; retries pick up PENDING rows."""
    status = "PENDING" if error.retryable else "FAILED"
    message = str(error)[:4000]
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE {T_FAILURES}
                    SET last_error = %s, sync_status = %s, webhook_payload = %s::jsonb,
                        product_name = COALESCE(%s, product_name),
                        next_retry_at = CURRENT_TIMESTAMP
                    WHERE odoo_product_id = %s AND sync_status IN ('PENDING', 'FAILED')
                    """,
                    (message, status, json.dumps(payload), product_name, odoo_id),
                )
                if cur.rowcount == 0:
                    cur.execute(
                        f"""
                        INSERT INTO {T_FAILURES}
                            (odoo_product_id, product_name, webhook_payload, sync_status,
                             retry_count, max_retries, last_error, next_retry_at)
                        VALUES (%s, %s, %s::jsonb, %s, 0, 5, %s, CURRENT_TIMESTAMP)
                        """,
                        (odoo_id, product_name, json.dumps(payload), status, message),
                    )
        log.warning("Sync failure saved for Odoo product %s: %s", odoo_id, message)
    except Exception:
        log.exception("Could not save the sync failure for Odoo product %s", odoo_id)


def _client_message(error):
    """Don't send raw exception text (e.g. SQL errors) back to Odoo; it is in the logs and failure table."""
    if str(error).startswith("Unexpected error"):
        return "Sync failed. Check the server logs."
    return str(error)


# --------------------------------------------------------------------------- endpoints
@app.get("/")
def home():
    return {"status": "Odoo to QED item sync is running"}


@app.get("/db-check")
def db_check():
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f'SELECT current_database(), count(*) FROM {T_CONFIG} WHERE "orgId" = %s',
                            (QED_ORG_ID,))
                database, configurations = cur.fetchone()
        return {"database_status": "Connected", "database": database, "schema": DB_SCHEMA,
                "configurations_for_org": configurations}
    except Exception:
        log.exception("Database connection test failed")
        raise HTTPException(status_code=500, detail="Database connection failed. Check Render logs.")


@app.post("/webhook/{secret}")
async def receive_product(request: Request, secret: str):
    """Target of the Odoo automation rule 'Send Webhook Notification' on product.template."""
    check_secret(secret)

    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    model = payload.get("_model")
    if model and model != "product.template":
        raise HTTPException(status_code=400, detail=f"Unsupported model '{model}'")

    try:
        odoo_id = int(payload.get("id") or payload.get("_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Payload must contain the Odoo product id")

    try:
        return await run_in_threadpool(sync_product, odoo_id)
    except Exception as exc:
        error = as_sync_error(exc)
        await run_in_threadpool(log_sync_failure, odoo_id, clean(payload.get("name")), payload, error)
        raise HTTPException(status_code=error.status_code, detail=_client_message(error))


@app.get("/preview/{secret}/{odoo_id}")
def preview_product(secret: str, odoo_id: int):
    """Dry run: shows what would be written to SMEItem, writes nothing."""
    check_secret(secret)
    try:
        return sync_product(odoo_id, dry_run=True)
    except Exception as exc:
        error = as_sync_error(exc)
        raise HTTPException(status_code=error.status_code, detail=_client_message(error))


@app.post("/retry/{secret}")
def retry_failures(secret: str, limit: int = 20):
    """Re-sync PENDING failures. Call it from a Render Cron Job, e.g. every 10 minutes."""
    check_secret(secret)

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT id, odoo_product_id
                FROM {T_FAILURES}
                WHERE sync_status = 'PENDING'
                  AND retry_count < max_retries
                  AND next_retry_at <= CURRENT_TIMESTAMP
                  AND odoo_product_id IS NOT NULL
                ORDER BY next_retry_at
                LIMIT %s
                """,
                (limit,),
            )
            due = cur.fetchall()

    results = []
    for failure_id, odoo_id in due:
        try:
            sync_product(odoo_id)                    # marks the row RESOLVED
            results.append({"odoo_product_id": odoo_id, "status": "RESOLVED"})
        except Exception as exc:
            error = as_sync_error(exc)
            with get_db_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"""
                        UPDATE {T_FAILURES}
                        SET retry_count = retry_count + 1,
                            last_error = %s,
                            sync_status = CASE
                                WHEN NOT %s OR retry_count + 1 >= max_retries THEN 'FAILED'
                                ELSE 'PENDING' END,
                            next_retry_at = CURRENT_TIMESTAMP
                                + make_interval(mins => (5 * power(2, retry_count))::int)
                        WHERE id = %s
                        """,
                        (str(error)[:4000], error.retryable, failure_id),
                    )
            results.append({"odoo_product_id": odoo_id, "status": "FAILED_AGAIN", "error": str(error)})

    return {"processed": len(results), "results": results}
