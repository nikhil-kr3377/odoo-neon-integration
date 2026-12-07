"""
Odoo -> QED item sync service (FastAPI, deployed on Render). Multi-company.

Every client company is one QED_Client_Org plus one row in "OdooConnection" (its Odoo URL,
database and encrypted API key, and a secret webhook token). The client's Odoo calls
/webhook/<token>; the token tells the service which company the product belongs to.

Only standard Odoo fields are used:

    Odoo product.product (variant)  ->  QED "SMEItem"                (one item per variant)
    Odoo product category           ->  QED "SMEItemConfiguration"   (matched by name, per org)
    Odoo product attributes         ->  "SMEItem".<column> chosen by
                                        "SMEItemConfigurationDetail" (labelName -> keyName)

Odoo only sends the record id. The service reads the full product back from the client's
Odoo (JSON-2 API on Odoo 19+, JSON-RPC on older versions), so the data is always current.
"""

import html
import hmac
import json
import logging
import os
import re
import secrets
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import psycopg
import requests
from cryptography.fernet import Fernet, InvalidToken
from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from psycopg import sql
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool

app = FastAPI(title="Odoo to QED item sync")
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("odoo-qed-sync")


# --------------------------------------------------------------------------- settings
# Protects the admin endpoints (/admin, /preview, /retry). Client webhooks use their own token.
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
# Encrypts the clients' Odoo API keys stored in "OdooConnection" (Fernet key).
ENCRYPTION_KEY = os.getenv("ENCRYPTION_KEY", "").strip()
# Fallback for createBy / updateby, used only when Odoo returns no creator / editor
QED_SYSTEM_USER_ID = os.getenv("QED_SYSTEM_USER_ID") or "00000000-0000-4000-8000-000000000002"

# Odoo users who are not in QED yet are added to "User" with these values.
# "authUid" = "<OdooConnection.id>:<Odoo res.users id>" (Odoo user ids repeat across companies)
QED_USER_AUTH_PROVIDER = "odoo"
QED_NEW_USER_TYPE = os.getenv("QED_NEW_USER_TYPE", "ManufacturerUser")   # enum USER_TYPE
QED_NEW_USER_ROLE = os.getenv("QED_NEW_USER_ROLE", "ManufacturerUser")   # enum USER_ROLE

# Render sets this automatically; used to build the clients' webhook URLs
PUBLIC_URL = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")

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
T_ORG = qualified("QED_Client_Org")
T_CONNECTION = qualified("OdooConnection")


# --------------------------------------------------------------------------- SMEItem columns
ATTRIBUTE_COLUMNS = [f"attribute{i}" for i in range(1, 16)]
STANDARD_COLUMNS = [
    "name", "category", "shortdescription", "description", "upcCode",
    "skuCode", "identifierCode", "dataLinks", "maxscancountallowed",
]
# Whitelist: a keyName is only ever turned into a column name if it is in here.
WRITABLE_COLUMNS = STANDARD_COLUMNS + ATTRIBUTE_COLUMNS

# Columns Odoo has no standard field for. They are maintained in QED and only overwritten
# when the Odoo product has an attribute with the same name as the label.
QED_MANAGED_COLUMNS = {"dataLinks", "maxscancountallowed"}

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
    "internalreference": "skuCode",
    "defaultcode": "skuCode",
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


def many2one_id(value):
    """Odoo many2one fields come as [id, "name"] or False."""
    return value[0] if isinstance(value, list) and value else None


def many2one_name(value):
    return value[1] if isinstance(value, list) and len(value) > 1 else None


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


def _client_message(error):
    """Don't send raw exception text (e.g. SQL errors) back; it is in the logs and failure table."""
    if str(error).startswith("Unexpected error"):
        return "Sync failed. Check the server logs."
    return str(error)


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


# --------------------------------------------------------------------------- client connections
def _fernet():
    if not ENCRYPTION_KEY:
        raise SyncError("ENCRYPTION_KEY is not set on the server", 500, retryable=False)
    try:
        return Fernet(ENCRYPTION_KEY.encode())
    except ValueError as exc:
        raise SyncError("ENCRYPTION_KEY is not a valid Fernet key", 500, retryable=False) from exc


def encrypt_secret(value):
    return _fernet().encrypt(value.encode()).decode()


def decrypt_secret(value):
    try:
        return _fernet().decrypt(value.encode()).decode()
    except InvalidToken as exc:
        raise SyncError("A stored Odoo API key cannot be decrypted (was ENCRYPTION_KEY changed?)",
                        500, retryable=False) from exc


@dataclass
class Connection:
    """One client company's Odoo (a row of "OdooConnection", API key decrypted)."""
    id: str
    org_id: str
    url: str
    db: Optional[str]
    api_user: Optional[str]
    api_key: str
    protocol: str            # "json2" (Odoo 19+) or "jsonrpc" (older Odoo)
    version: Optional[str]


_CONNECTION_SELECT = f"""
    SELECT id, "orgId", "odooUrl", "odooDb", "apiUser", "apiKeyEncrypted", "apiProtocol", "odooVersion"
    FROM {T_CONNECTION}
"""


def _connection_from_row(row):
    return Connection(
        id=row[0], org_id=row[1], url=row[2], db=row[3], api_user=row[4],
        api_key=decrypt_secret(row[5]), protocol=row[6] or "json2", version=row[7],
    )


def get_connection_by_token(token):
    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute(_CONNECTION_SELECT + ' WHERE "webhookToken" = %s AND "isActive" = true', (token,))
        row = cur.fetchone()
    return _connection_from_row(row) if row else None


def get_connection_by_id(connection_id):
    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute(_CONNECTION_SELECT + ' WHERE id = %s AND "isActive" = true', (connection_id,))
        row = cur.fetchone()
    if not row:
        raise SyncError(f"Active Odoo connection {connection_id} not found", 404, retryable=False)
    return _connection_from_row(row)


def webhook_url(request, token):
    base = PUBLIC_URL or str(request.base_url).rstrip("/")
    return f"{base}/webhook/{token}"


# --------------------------------------------------------------------------- Odoo API
class OdooClient:
    """Reads from one client's Odoo, over JSON-2 (Odoo 19+) or JSON-RPC (older versions)."""

    _uids = {}           # (connection id, api key) -> res.users id, for JSON-RPC
    _has_stock = {}      # connection id -> whether product.product has qty_available

    def __init__(self, connection):
        self.c = connection

    # ---- transport
    def _post(self, url, **kwargs):
        try:
            return requests.post(url, timeout=30, **kwargs)
        except requests.RequestException as exc:
            raise SyncError(f"Odoo is unreachable: {exc}", 502) from exc

    def _json2(self, model, method, body):
        headers = {
            "Authorization": f"bearer {self.c.api_key}",
            "Content-Type": "application/json",
            "User-Agent": "odoo-qed-sync",
        }
        if self.c.db:
            headers["X-Odoo-Database"] = self.c.db
        response = self._post(f"{self.c.url}/json/2/{model}/{method}", headers=headers, json=body)
        if response.status_code in (401, 403):
            raise SyncError(f"Odoo refused access ({response.status_code}): {response.text[:300]}",
                            502, retryable=False)
        if not response.ok:
            raise SyncError(
                f"Odoo {model}.{method} returned {response.status_code}: {response.text[:500]}",
                502, retryable=response.status_code >= 500 or response.status_code == 429,
            )
        return response.json()

    def _rpc(self, service, method, *args):
        body = {"jsonrpc": "2.0", "method": "call", "id": 1,
                "params": {"service": service, "method": method, "args": list(args)}}
        response = self._post(f"{self.c.url}/jsonrpc", json=body,
                              headers={"User-Agent": "odoo-qed-sync"})
        if not response.ok:
            raise SyncError(f"Odoo /jsonrpc returned {response.status_code}: {response.text[:300]}",
                            502, retryable=response.status_code >= 500)
        data = response.json()
        if data.get("error"):
            error = data["error"]
            message = (error.get("data") or {}).get("message") or error.get("message")
            raise SyncError(f"Odoo error: {message}", 502, retryable=False)
        return data.get("result")

    def _uid(self):
        key = (self.c.id, self.c.api_key)
        if key not in self._uids:
            if not (self.c.db and self.c.api_user):
                raise SyncError("This Odoo version needs the database name and the API user login",
                                400, retryable=False)
            uid = self._rpc("common", "authenticate", self.c.db, self.c.api_user, self.c.api_key, {})
            if not uid:
                raise SyncError("Odoo rejected the API user login / API key", 502, retryable=False)
            self._uids[key] = uid
        return self._uids[key]

    def _execute(self, model, method, args, kwargs):
        return self._rpc("object", "execute_kw", self.c.db, self._uid(), self.c.api_key,
                         model, method, args, kwargs)

    # ---- ORM methods used by the sync
    def search_read(self, model, domain, fields, limit=None, offset=0, order=None, context=None):
        kwargs = {"fields": fields}
        if limit:
            kwargs["limit"] = limit
        if offset:
            kwargs["offset"] = offset
        if order:
            kwargs["order"] = order
        if context:
            kwargs["context"] = context
        if self.c.protocol == "json2":
            return self._json2(model, "search_read", {"domain": domain, **kwargs})
        return self._execute(model, "search_read", [domain], kwargs)

    def read(self, model, ids, fields):
        if not ids:
            return []
        if self.c.protocol == "json2":
            return self._json2(model, "read", {"ids": ids, "fields": fields})
        return self._execute(model, "read", [ids], {"fields": fields})

    def fields_get(self, model, allfields):
        kwargs = {"allfields": allfields, "attributes": ["type"]}
        if self.c.protocol == "json2":
            return self._json2(model, "fields_get", kwargs)
        return self._execute(model, "fields_get", [], kwargs)

    def version(self):
        try:
            return (self._rpc("common", "version") or {}).get("server_version")
        except Exception:
            return None

    def has_stock(self):
        """qty_available exists only when the Inventory app is installed."""
        if self.c.id not in self._has_stock:
            fields = self.fields_get("product.product", ["qty_available"])
            self._has_stock[self.c.id] = "qty_available" in (fields or {})
        return self._has_stock[self.c.id]

    @classmethod
    def forget(cls, connection_id):
        cls._has_stock.pop(connection_id, None)
        for key in [k for k in cls._uids if k[0] == connection_id]:
            cls._uids.pop(key, None)


def detect_odoo(url, db, api_user, api_key):
    """Check the credentials and find out which API the client's Odoo speaks."""
    probe = Connection(id="probe", org_id="", url=url, db=db, api_user=api_user,
                       api_key=api_key, protocol="json2", version=None)
    headers = {"Authorization": f"bearer {api_key}", "Content-Type": "application/json",
               "User-Agent": "odoo-qed-sync"}
    if db:
        headers["X-Odoo-Database"] = db
    try:
        response = requests.post(f"{url}/json/2/product.template/fields_get", headers=headers,
                                 json={"allfields": ["name"], "attributes": ["type"]}, timeout=30)
    except requests.RequestException as exc:
        raise SyncError(f"Odoo is unreachable: {exc}", 400, retryable=False) from exc

    if response.status_code in (401, 403):
        raise SyncError("Odoo rejected the API key, or its user cannot read products", 400, False)
    if not response.ok:
        # No JSON-2 API: Odoo older than 19 (or the database name is wrong). Use JSON-RPC.
        if not (db and api_user):
            raise SyncError(
                f"Odoo's JSON-2 API answered {response.status_code}. For Odoo older than 19, send "
                f"odoo_db and api_user (the login of the API key's user) as well; on Odoo 19+ "
                f"check odoo_db.", 400, retryable=False,
            )
        probe.protocol = "jsonrpc"
        try:
            OdooClient(probe).fields_get("product.template", ["name"])   # logs in, checks access
        except SyncError as exc:
            raise SyncError(str(exc), 400, retryable=False) from exc

    probe.version = OdooClient(probe).version()
    return probe


# --------------------------------------------------------------------------- reading a product
TEMPLATE_FIELDS = [
    "name", "categ_id", "description_sale", "description", "active", "currency_id",
    "create_uid", "write_uid", "write_date",
]
VARIANT_FIELDS = [
    "product_tmpl_id", "default_code", "barcode", "active", "lst_price",
    "product_template_attribute_value_ids", "create_uid", "write_uid", "write_date",
]
WITH_ARCHIVED = {"active_test": False}


def fetch_template(client, template_id):
    rows = client.search_read("product.template", [["id", "=", template_id]], TEMPLATE_FIELDS,
                              limit=1, context=WITH_ARCHIVED)
    return rows[0] if rows else None


def fetch_variants(client, template_id):
    fields = VARIANT_FIELDS + (["qty_available"] if client.has_stock() else [])
    return client.search_read("product.product", [["product_tmpl_id", "=", template_id]], fields,
                              order="id", context=WITH_ARCHIVED)


def fetch_template_attributes(client, template_id):
    """{compact(attribute name): {"name": "Colour", "value": "Blue, Red"}} for all attribute
    lines of the template (also the 'Never create variants' ones)."""
    lines = client.search_read("product.template.attribute.line",
                               [["product_tmpl_id", "=", template_id]],
                               ["attribute_id", "value_ids"], limit=200)
    value_ids = sorted({v for line in lines for v in (line.get("value_ids") or [])})
    value_names = {v["id"]: v["name"]
                   for v in client.read("product.attribute.value", value_ids, ["name"])}

    attributes = {}
    for line in lines:
        name = many2one_name(line.get("attribute_id"))
        values = [value_names[v] for v in (line.get("value_ids") or []) if v in value_names]
        if name and values:
            attributes[compact(name)] = {"name": name, "value": ", ".join(values),
                                         "count": len(values)}
    return attributes


def fetch_variant_values(client, variants):
    """{product.template.attribute.value id: {"attribute_id": [...], "name": "Blue"}}"""
    ids = sorted({v for variant in variants
                  for v in (variant.get("product_template_attribute_value_ids") or [])})
    return {row["id"]: row
            for row in client.read("product.template.attribute.value", ids, ["attribute_id", "name"])}


def variant_attributes(template_attributes, variant, values_by_id):
    """Attributes of one variant: the template's attributes, with the variant's own value
    (Colour = Blue) instead of all values (Colour = Blue, Red). Also returns the value names
    for the item name, picked the way Odoo names variants: only attributes whose line has
    more than one value ("Vivo X1 (Black, 256 GB)", not every single-value spec)."""
    attributes = dict(template_attributes)
    value_names = []
    for value_id in variant.get("product_template_attribute_value_ids") or []:
        value = values_by_id.get(value_id)
        name = many2one_name(value.get("attribute_id")) if value else None
        if not name:
            continue
        key = compact(name)
        if template_attributes.get(key, {}).get("count", 0) > 1:
            value_names.append(value["name"])
        attributes[key] = {"name": name, "value": value["name"]}
    return attributes, value_names


def fetch_odoo_users(client, user_ids):
    """{odoo user id: {"id", "name", "login", "email"}} for the given res.users ids."""
    ids = sorted({uid for uid in user_ids if uid})
    return {row["id"]: row for row in client.read("res.users", ids, ["name", "login", "email"])}


def configuration_name(template):
    """Which QED configuration (Watch, Mobile...) the product belongs to: its category."""
    category = many2one_name(template.get("categ_id"))          # "All / Mobile"
    if category:
        return category.split("/")[-1].strip()
    raise SyncError("The product has no category in Odoo (needed for the QED configuration)",
                    400, retryable=False)


def latest_editor(*records):
    """write_uid of the record changed last (write_date is 'YYYY-MM-DD HH:MM:SS')."""
    dated = [r for r in records if r and many2one_id(r.get("write_uid"))]
    if not dated:
        return None
    return many2one_id(max(dated, key=lambda r: r.get("write_date") or "")["write_uid"])


# --------------------------------------------------------------------------- QED users
def odoo_user_email(connection, user):
    """User.email is required and unique in QED: Odoo email, else login if it is an email."""
    for value in (user.get("email"), user.get("login")):
        value = clean(value)
        if value and "@" in value:
            return value.lower()
    return f"odoo-user-{user['id']}.{connection.id}@odoo.local"


def find_qed_user(cur, auth_uid, email):
    """A QED user already linked to this Odoo user, or an existing QED user with the same email."""
    cur.execute(
        f"""
        SELECT id FROM {T_USER}
        WHERE ("authProvider" = %s AND "authUid" = %s) OR lower(email) = lower(%s)
        ORDER BY ("authProvider" = %s AND "authUid" = %s) DESC
        LIMIT 1
        """,
        (QED_USER_AUTH_PROVIDER, auth_uid, email, QED_USER_AUTH_PROVIDER, auth_uid),
    )
    row = cur.fetchone()
    return row[0] if row else None


def ensure_qed_user(cur, connection, odoo_user, dry_run=False):
    """Return (QED User.id, created?) for an Odoo user, inserting the user into QED first
    if it is not there. In a dry run nothing is inserted and the id of a new user is None."""
    email = odoo_user_email(connection, odoo_user)
    auth_uid = f"{connection.id}:{odoo_user['id']}"
    user_id = find_qed_user(cur, auth_uid, email)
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
        (str(uuid.uuid4()), QED_USER_AUTH_PROVIDER, auth_uid, QED_NEW_USER_TYPE,
         QED_NEW_USER_ROLE, email, name, first_name, last_name or None, connection.org_id),
    )
    created = cur.rowcount == 1

    # Re-read: also covers a parallel sync that inserted the same user a moment earlier
    user_id = find_qed_user(cur, auth_uid, email)
    if not user_id:
        raise SyncError(f"Could not create QED user for Odoo user {odoo_user['id']} ({email})", 500)
    if created:
        log.info("Created QED user %s for Odoo user %s (%s)", user_id, auth_uid, email)
    return user_id, created


def resolve_users(cur, connection, odoo_users, dry_run=False):
    """Make sure every Odoo user involved exists in QED.
    Returns ({odoo user id: QED User.id}, list of users created in QED)."""
    resolved, created = {}, []
    for uid, odoo_user in odoo_users.items():
        qed_id, was_created = ensure_qed_user(cur, connection, odoo_user, dry_run=dry_run)
        resolved[uid] = qed_id
        if was_created:
            created.append({"odoo_user_id": uid, "name": odoo_user.get("name"),
                            "email": odoo_user_email(connection, odoo_user)})
    return resolved, created


# --------------------------------------------------------------------------- configurations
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


def find_configuration(cur, org_id, config_name):
    """(id, defaultMaxScanCount) of the org's active configuration with this name, or None."""
    cur.execute(
        f"""
        SELECT id, "defaultMaxScanCount"
        FROM {T_CONFIG}
        WHERE "orgId" = %s
          AND "isActive" = true
          AND lower(trim(name)) = lower(trim(%s))
        ORDER BY "createdAt" DESC
        LIMIT 1
        """,
        (org_id, config_name),
    )
    return cur.fetchone()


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


def get_configuration(cur, org_id, config_name, user_id, dry_run=False):
    """Find the org's configuration by name, or create it with the default labels.
    Returns (configuration id, labels, created?, defaultMaxScanCount).
    In a dry run nothing is created and the id is None."""
    found = find_configuration(cur, org_id, config_name)
    if found:
        return found[0], read_details(cur, found[0]), False, found[1]

    if dry_run:
        return None, [
            {"labelName": l, "keyName": k, "labelType": t, "isMandatory": m, "characterLength": n}
            for l, k, t, m, n in DEFAULT_LABELS
        ], True, None

    # Two products of the same new category can arrive together: lock, then check again.
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))",
                (f"qed-config-name:{org_id}:{config_name.strip().lower()}",))
    found = find_configuration(cur, org_id, config_name)
    if found:
        return found[0], read_details(cur, found[0]), False, found[1]

    config_id = str(uuid.uuid4())
    cur.execute(
        f"""
        INSERT INTO {T_CONFIG}
            ("id", "orgId", "name", "isActive", "createBy", "updateby", "timestamp")
        VALUES (%s, %s, %s, true, %s, %s, CURRENT_TIMESTAMP)
        """,
        (config_id, org_id, config_name.strip(), user_id, user_id),
    )
    for label, key_name, label_type, mandatory, length in DEFAULT_LABELS:
        insert_detail(cur, config_id, label, key_name, label_type, mandatory, length, user_id)

    log.info("Created QED configuration '%s' (%s) for org %s", config_name.strip(), config_id, org_id)
    return config_id, read_details(cur, config_id), True, None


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


# --------------------------------------------------------------------------- items
def build_item_values(template, variant, item_name, attributes, details,
                      default_max_scan=None, with_stock=False):
    """Map one Odoo variant onto SMEItem columns using the configuration's labels.

    - Standard Odoo fields fill the standard columns (name, skuCode, upcCode, price ...).
    - An Odoo attribute whose name equals a label's labelName fills that label's column
      (usually attribute1..attribute15, but it can also fill 'Max Scan Count Allowed').
    - attribute1..15 not used by the configuration are cleared, so stale values disappear.
    - Data Links / Max Scan Count are left as they are in QED unless an attribute sets them
      (Max Scan Count falls back to the configuration's defaultMaxScanCount).
    """
    values = {column: None for column in ATTRIBUTE_COLUMNS}
    values.update({
        "name": clean(item_name),
        "category": configuration_name(template),
        "skuCode": clean(variant.get("default_code")),       # Internal Reference
        "upcCode": clean(variant.get("barcode")),            # Barcode
        "shortdescription": clean(template.get("description_sale")),
        "description": strip_html(template.get("description")),
        "listPrice": variant.get("lst_price") or 0,
        "currency": many2one_name(template.get("currency_id")),
    })
    if with_stock:
        values["qtyAvailable"] = variant.get("qty_available") or 0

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
        if column in QED_MANAGED_COLUMNS and column not in values:
            continue                        # kept as it is in QED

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

    if "maxscancountallowed" not in values and default_max_scan is not None:
        values["maxscancountallowed"] = default_max_scan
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


def upsert_item(cur, connection, template_id, variant_id, config_id, values, is_active,
                creator_id, updater_id):
    org_id, variant_key = connection.org_id, str(variant_id)

    # Two webhooks for the same variant never run this block at the same time.
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"odoo-item:{org_id}:{variant_key}",))

    # 1) item already linked to this Odoo variant
    cur.execute(
        f'SELECT id, "index" FROM {T_ITEM} WHERE "orgId" = %s AND applicationproductid = %s',
        (org_id, variant_key),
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
            (org_id, values["skuCode"]),
        )
        row = cur.fetchone()

    columns = {
        **values,
        "configurationId": config_id,
        "applicationproductid": variant_key,          # product.product id
        "applicationtemplateid": str(template_id),    # product.template id
        "odooConnectionId": connection.id,
        "isActive": is_active,
        "updateby": updater_id,                       # last Odoo editor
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
        "orgId": org_id,
        "createBy": creator_id,                       # Odoo user who created the product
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


def deactivate_items(cur, connection, template_id=None, keep_variant_ids=None, variant_id=None):
    """Set isActive = false on items whose Odoo variant (or whole product) no longer exists.
    Returns the ids of the deactivated items."""
    if variant_id is not None:
        cur.execute(
            f"""
            UPDATE {T_ITEM} SET "isActive" = false, "timestamp" = CURRENT_TIMESTAMP
            WHERE "orgId" = %s AND applicationproductid = %s AND "isActive" = true
            RETURNING id
            """,
            (connection.org_id, str(variant_id)),
        )
    else:
        cur.execute(
            f"""
            UPDATE {T_ITEM} SET "isActive" = false, "timestamp" = CURRENT_TIMESTAMP
            WHERE "orgId" = %s AND applicationtemplateid = %s AND "isActive" = true
              AND NOT (applicationproductid = ANY(%s::text[]))
            RETURNING id
            """,
            (connection.org_id, str(template_id), [str(v) for v in (keep_variant_ids or [])]),
        )
    return [r[0] for r in cur.fetchall()]


def items_exist(cur, connection, template_id=None, variant_id=None):
    """Whether QED has any item (active or not) for this Odoo product / variant."""
    column, value = (("applicationproductid", variant_id) if variant_id is not None
                     else ("applicationtemplateid", template_id))
    cur.execute(f'SELECT 1 FROM {T_ITEM} WHERE "orgId" = %s AND {column} = %s LIMIT 1',
                (connection.org_id, str(value)))
    return cur.fetchone() is not None


def resolve_failures(cur, connection, template_id=None, variant_ids=()):
    """Earlier failures for this product (template or variant webhooks) are now fixed."""
    cur.execute(
        f"""
        UPDATE {T_FAILURES}
        SET sync_status = 'RESOLVED'
        WHERE connection_id = %s
          AND sync_status IN ('PENDING', 'FAILED')
          AND ((odoo_product_id = %s
                AND coalesce(webhook_payload->>'_model', 'product.template') = 'product.template')
               OR (webhook_payload->>'_model' = 'product.product'
                   AND odoo_product_id = ANY(%s::int[])))
        """,
        (connection.id, template_id, list(variant_ids)),
    )


def touch_connection(cur, connection):
    cur.execute(f'UPDATE {T_CONNECTION} SET "lastSyncAt" = CURRENT_TIMESTAMP WHERE id = %s',
                (connection.id,))


# --------------------------------------------------------------------------- sync
def sync_template(connection, template_id, dry_run=False):
    """Sync one Odoo product (product.template) and all its variants into SMEItem."""
    client = OdooClient(connection)
    template = fetch_template(client, template_id)

    if template is None:
        # Deleted in Odoo (or not visible yet): deactivate its items, if any.
        if dry_run:
            raise SyncError(f"Odoo product {template_id} was not found", 404, retryable=False)
        with get_db_connection() as conn, conn.cursor() as cur:
            deactivated = deactivate_items(cur, connection, template_id=template_id)
            known = bool(deactivated) or items_exist(cur, connection, template_id=template_id)
            if known:
                resolve_failures(cur, connection, template_id=template_id)
        if not known:
            raise SyncError(f"Odoo product {template_id} was not found", 404, retryable=True)
        return {"success": True, "action": "deactivated", "odoo_product_id": template_id,
                "smeitem_ids": deactivated}

    config_name = configuration_name(template)
    variants = fetch_variants(client, template_id)
    template_attributes = fetch_template_attributes(client, template_id)
    values_by_id = fetch_variant_values(client, variants)
    with_stock = client.has_stock()

    user_ids = {many2one_id(template.get("create_uid")), many2one_id(template.get("write_uid"))}
    for variant in variants:
        user_ids |= {many2one_id(variant.get("create_uid")), many2one_id(variant.get("write_uid"))}
    odoo_users = fetch_odoo_users(client, user_ids)

    # Per-variant attributes, and the longest value per attribute for new label lengths
    prepared, label_attributes = [], {}
    for variant in variants:
        attributes, value_names = variant_attributes(template_attributes, variant, values_by_id)
        name = clean(template.get("name")) or ""
        if value_names:
            name = f"{name} ({', '.join(value_names)})"
        prepared.append((variant, attributes, name))
        for key, attribute in attributes.items():
            if len(attribute["value"]) > len(label_attributes.get(key, {}).get("value", "")):
                label_attributes[key] = attribute
    for key, attribute in template_attributes.items():
        if len(attribute["value"]) > len(label_attributes.get(key, {}).get("value", "")):
            label_attributes[key] = attribute

    with get_db_connection() as conn, conn.cursor() as cur:
        # 1) the Odoo users must exist in QED before anything references them
        qed_users, new_users = resolve_users(cur, connection, odoo_users, dry_run=dry_run)

        def qed_user(odoo_uid, fallback):
            return qed_users.get(odoo_uid) or fallback

        template_creator = qed_user(many2one_id(template.get("create_uid")), QED_SYSTEM_USER_ID)
        template_editor = qed_user(latest_editor(template, *variants), template_creator)

        # 2) configuration and labels
        config_id, details, config_created, default_max = get_configuration(
            cur, connection.org_id, config_name, template_editor, dry_run=dry_run
        )
        details, new_labels, warnings = ensure_labels(
            cur, config_id, details, label_attributes, template_editor, dry_run=dry_run
        )

        # 3) one item per variant
        items = []
        for variant, attributes, name in prepared:
            try:
                values, item_warnings = build_item_values(
                    template, variant, name, attributes, details, default_max, with_stock
                )
            except SyncError as exc:
                raise SyncError(f"{name}: {exc}", exc.status_code, exc.retryable) from exc
            warnings += [f"{name}: {w}" for w in item_warnings]

            creator = qed_user(many2one_id(variant.get("create_uid")), template_creator)
            editor = qed_user(latest_editor(template, variant), creator)
            is_active = bool(template.get("active", True)) and bool(variant.get("active", True))

            if dry_run:
                items.append({"odoo_variant_id": variant["id"], "is_active": is_active,
                              "created_by": creator, "updated_by": editor,
                              "smeitem_values": values})
                continue

            item_id, item_index, action = upsert_item(
                cur, connection, template_id, variant["id"], config_id, values, is_active,
                creator, editor,
            )
            items.append({"odoo_variant_id": variant["id"], "action": action,
                          "smeitem_id": item_id, "smeitem_index": item_index,
                          "created_by": creator, "updated_by": editor})

        result = {
            "odoo_product_id": template_id,
            "connection_id": connection.id,
            "org_id": connection.org_id,
            "configuration": config_name,
            "configuration_id": config_id,
            "warnings": warnings,
        }
        if dry_run:
            return {"dry_run": True, **result, "configuration_to_create": config_created,
                    "labels_to_create": new_labels, "users_to_create": new_users, "items": items}

        # 4) variants removed in Odoo, earlier failures, last sync time
        variant_ids = [v["id"] for v in variants]
        deactivated = deactivate_items(cur, connection, template_id=template_id,
                                       keep_variant_ids=variant_ids)
        resolve_failures(cur, connection, template_id=template_id, variant_ids=variant_ids)
        touch_connection(cur, connection)

    log.info("Org %s: Odoo product %s synced (%s variants)", connection.org_id, template_id,
             len(items))
    return {"success": True, **result, "configuration_created": config_created,
            "labels_created": new_labels, "users_created": new_users, "items": items,
            "deactivated_smeitem_ids": deactivated}


def sync_record(connection, model, record_id, dry_run=False):
    """Entry point for webhooks: a product.template or a product.product (variant) id."""
    if model != "product.product":
        return sync_template(connection, record_id, dry_run=dry_run)

    client = OdooClient(connection)
    rows = client.search_read("product.product", [["id", "=", record_id]], ["product_tmpl_id"],
                              limit=1, context=WITH_ARCHIVED)
    if rows:
        return sync_template(connection, many2one_id(rows[0]["product_tmpl_id"]), dry_run=dry_run)

    # The variant was deleted in Odoo
    if dry_run:
        raise SyncError(f"Odoo variant {record_id} was not found", 404, retryable=False)
    with get_db_connection() as conn, conn.cursor() as cur:
        deactivated = deactivate_items(cur, connection, variant_id=record_id)
        known = bool(deactivated) or items_exist(cur, connection, variant_id=record_id)
        if known:
            resolve_failures(cur, connection, variant_ids=[record_id])
    if not known:
        raise SyncError(f"Odoo variant {record_id} was not found", 404, retryable=True)
    return {"success": True, "action": "deactivated", "odoo_variant_id": record_id,
            "smeitem_ids": deactivated}


def log_sync_failure(connection_id, model, record_id, product_name, payload, error):
    """Keep one open failure row per record; retries pick up PENDING rows."""
    status = "PENDING" if error.retryable else "FAILED"
    message = str(error)[:4000]
    payload = {**(payload or {}), "_model": model, "_id": record_id}
    try:
        with get_db_connection() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE {T_FAILURES}
                SET last_error = %s, sync_status = %s, webhook_payload = %s::jsonb,
                    product_name = COALESCE(%s, product_name),
                    next_retry_at = CURRENT_TIMESTAMP
                WHERE connection_id = %s AND odoo_product_id = %s
                  AND coalesce(webhook_payload->>'_model', 'product.template') = %s
                  AND sync_status IN ('PENDING', 'FAILED')
                """,
                (message, status, json.dumps(payload), product_name, connection_id, record_id, model),
            )
            if cur.rowcount == 0:
                cur.execute(
                    f"""
                    INSERT INTO {T_FAILURES}
                        (connection_id, odoo_product_id, product_name, webhook_payload,
                         sync_status, retry_count, max_retries, last_error, next_retry_at)
                    VALUES (%s, %s, %s, %s::jsonb, %s, 0, 5, %s, CURRENT_TIMESTAMP)
                    """,
                    (connection_id, record_id, product_name, json.dumps(payload), status, message),
                )
        log.warning("Sync failure saved for %s %s (connection %s): %s",
                    model, record_id, connection_id, message)
    except Exception:
        log.exception("Could not save the sync failure for %s %s", model, record_id)


# --------------------------------------------------------------------------- bulk import
SYNC_JOBS = {}              # connection id -> status of the last / running sync-all
_SYNC_JOBS_LOCK = threading.Lock()


def run_sync_all(connection_id):
    job = SYNC_JOBS[connection_id]
    try:
        connection = get_connection_by_id(connection_id)
        client = OdooClient(connection)
        offset = 0
        while True:
            rows = client.search_read("product.template", [], ["name"], limit=100,
                                      offset=offset, order="id")
            if not rows:
                break
            for row in rows:
                try:
                    sync_template(connection, row["id"])
                    job["synced"] += 1
                except Exception as exc:
                    error = as_sync_error(exc)
                    job["failed"] += 1
                    if len(job["errors"]) < 50:
                        job["errors"].append({"odoo_product_id": row["id"], "error": str(error)})
                    log_sync_failure(connection_id, "product.template", row["id"], row.get("name"),
                                     {"source": "sync-all"}, error)
            offset += len(rows)
        job["status"] = "finished"
    except Exception as exc:
        job["status"] = "error"
        job["errors"].append({"error": str(as_sync_error(exc))})
    finally:
        job["finished_at"] = datetime.now(timezone.utc).isoformat()
        log.info("sync-all for connection %s: %s", connection_id, job)


# --------------------------------------------------------------------------- endpoints
@app.get("/")
def home():
    return {"status": "Odoo to QED item sync is running"}


@app.get("/db-check")
def db_check():
    try:
        with get_db_connection() as conn, conn.cursor() as cur:
            cur.execute(f'SELECT current_database(), (SELECT count(*) FROM {T_CONNECTION} '
                        f'WHERE "isActive" = true)')
            database, connections = cur.fetchone()
        return {"database_status": "Connected", "database": database, "schema": DB_SCHEMA,
                "active_odoo_connections": connections,
                "encryption_key_set": bool(ENCRYPTION_KEY)}
    except Exception:
        log.exception("Database connection test failed")
        raise HTTPException(status_code=500, detail="Database connection failed. Check Render logs.")


@app.post("/webhook/{token}")
async def receive_product(request: Request, token: str):
    """Target of the client's Odoo automation rules (Product and Product Variant)."""
    try:
        connection = await run_in_threadpool(get_connection_by_token, token)
    except Exception as exc:
        error = as_sync_error(exc)
        raise HTTPException(status_code=error.status_code, detail=_client_message(error))
    if connection is None:
        raise HTTPException(status_code=404, detail="Unknown webhook")

    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    model = payload.get("_model") or "product.template"
    if model not in ("product.template", "product.product"):
        raise HTTPException(status_code=400, detail=f"Unsupported model '{model}'")
    try:
        record_id = int(payload.get("_id") or payload.get("id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Payload must contain the Odoo record id")

    try:
        return await run_in_threadpool(sync_record, connection, model, record_id)
    except Exception as exc:
        error = as_sync_error(exc)
        await run_in_threadpool(log_sync_failure, connection.id, model, record_id,
                                clean(payload.get("name")), payload, error)
        raise HTTPException(status_code=error.status_code, detail=_client_message(error))


class ConnectionIn(BaseModel):
    org_id: str                       # QED_Client_Org.id of the client company
    odoo_url: str                     # e.g. https://vivo.odoo.com
    odoo_db: Optional[str] = None     # needed if the Odoo server hosts several databases / Odoo < 19
    api_user: Optional[str] = None    # login of the API key's user, needed for Odoo < 19
    api_key: str


@app.post("/admin/{secret}/connections")
def register_connection(secret: str, body: ConnectionIn, request: Request):
    """Register (or update) a client's Odoo. Returns the webhook URL for its automation rules."""
    check_secret(secret)

    parts = urlsplit(body.odoo_url.strip())
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise HTTPException(status_code=400, detail="odoo_url must look like https://company.odoo.com")
    url = f"{parts.scheme}://{parts.netloc}"
    db = clean(body.odoo_db)
    api_user = clean(body.api_user)

    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT name FROM {T_ORG} WHERE id = %s", (body.org_id,))
        org = cur.fetchone()
        if not org:
            raise HTTPException(status_code=404, detail=f"QED_Client_Org {body.org_id} not found")
        cur.execute(
            f"""
            SELECT id, "webhookToken", "odooUrl", "odooDb" FROM {T_CONNECTION}
            WHERE "orgId" = %s AND "isActive" = true
            """,
            (body.org_id,),
        )
        active = cur.fetchone()
        if active and (active[2], active[3]) != (url, db):
            raise HTTPException(status_code=409, detail=(
                f"Org already has an active Odoo connection ({active[2]}, db {active[3]}). "
                f"Deactivate it first: one Odoo per company."))
        # Same Odoo registered before (maybe deactivated): reuse the row and its webhook token
        cur.execute(
            f"""
            SELECT id, "webhookToken" FROM {T_CONNECTION}
            WHERE "orgId" = %s AND "odooUrl" = %s AND "odooDb" IS NOT DISTINCT FROM %s
            """,
            (body.org_id, url, db),
        )
        existing = cur.fetchone()

    try:
        probe = detect_odoo(url, db, api_user, body.api_key)
        encrypted = encrypt_secret(body.api_key)
    except SyncError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc))

    with get_db_connection() as conn, conn.cursor() as cur:
        if existing:
            connection_id, token = existing[0], existing[1]
            cur.execute(
                f"""
                UPDATE {T_CONNECTION}
                SET "apiUser" = %s, "apiKeyEncrypted" = %s, "apiProtocol" = %s, "odooVersion" = %s,
                    "isActive" = true, "updatedAt" = CURRENT_TIMESTAMP
                WHERE id = %s
                """,
                (api_user, encrypted, probe.protocol, probe.version, connection_id),
            )
            action = "updated"
        else:
            connection_id, token = str(uuid.uuid4()), secrets.token_urlsafe(32)
            cur.execute(
                f"""
                INSERT INTO {T_CONNECTION}
                    ("id", "orgId", "odooUrl", "odooDb", "apiUser", "apiKeyEncrypted",
                     "apiProtocol", "odooVersion", "webhookToken")
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (connection_id, body.org_id, url, db, api_user, encrypted,
                 probe.protocol, probe.version, token),
            )
            action = "created"
    OdooClient.forget(connection_id)

    return {
        "action": action,
        "connection_id": connection_id,
        "org_id": body.org_id,
        "org_name": org[0],
        "odoo_url": url,
        "odoo_version": probe.version,
        "api_protocol": probe.protocol,
        "webhook_url": webhook_url(request, token),
        "next_steps": [
            "In the client's Odoo create two automation rules (Product, Product Variant), "
            "trigger 'On create and edit', action 'Send Webhook Notification' to webhook_url",
            f"Import existing products: POST /admin/<secret>/connections/{connection_id}/sync-all",
        ],
    }


@app.get("/admin/{secret}/connections")
def list_connections(secret: str, request: Request):
    check_secret(secret)
    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT c.id, c."orgId", o.name, c."odooUrl", c."odooDb", c."apiProtocol",
                   c."odooVersion", c."isActive", c."lastSyncAt", c."webhookToken"
            FROM {T_CONNECTION} c LEFT JOIN {T_ORG} o ON o.id = c."orgId"
            ORDER BY c."createdAt"
            """
        )
        rows = cur.fetchall()
    return [
        {"connection_id": r[0], "org_id": r[1], "org_name": r[2], "odoo_url": r[3],
         "odoo_db": r[4], "api_protocol": r[5], "odoo_version": r[6], "is_active": r[7],
         "last_sync_at": r[8], "webhook_url": webhook_url(request, r[9])}
        for r in rows
    ]


@app.post("/admin/{secret}/connections/{connection_id}/sync-all")
def start_sync_all(secret: str, connection_id: str, background_tasks: BackgroundTasks):
    """Import / refresh all active products of a client. Runs in the background."""
    check_secret(secret)
    try:
        get_connection_by_id(connection_id)
    except SyncError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc))

    with _SYNC_JOBS_LOCK:
        if SYNC_JOBS.get(connection_id, {}).get("status") == "running":
            raise HTTPException(status_code=409, detail="A sync-all is already running")
        SYNC_JOBS[connection_id] = {"status": "running", "synced": 0, "failed": 0, "errors": [],
                                    "started_at": datetime.now(timezone.utc).isoformat()}
    background_tasks.add_task(run_sync_all, connection_id)
    return {"started": True, "status_url": f"/admin/<secret>/connections/{connection_id}/sync-all"}


@app.get("/admin/{secret}/connections/{connection_id}/sync-all")
def sync_all_status(secret: str, connection_id: str):
    check_secret(secret)
    return SYNC_JOBS.get(connection_id) or {"status": "not started since the last restart"}


@app.get("/preview/{secret}/{connection_id}/{odoo_id}")
def preview_product(secret: str, connection_id: str, odoo_id: int):
    """Dry run for a product.template id: shows what would be written, writes nothing."""
    check_secret(secret)
    try:
        return sync_template(get_connection_by_id(connection_id), odoo_id, dry_run=True)
    except Exception as exc:
        error = as_sync_error(exc)
        raise HTTPException(status_code=error.status_code, detail=_client_message(error))


@app.post("/retry/{secret}")
def retry_failures(secret: str, limit: int = 20):
    """Re-sync PENDING failures. Call it from a Render Cron Job, e.g. every 10 minutes."""
    check_secret(secret)

    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT f.id, f.connection_id, f.odoo_product_id,
                   coalesce(f.webhook_payload->>'_model', 'product.template')
            FROM {T_FAILURES} f
            JOIN {T_CONNECTION} c ON c.id = f.connection_id AND c."isActive" = true
            WHERE f.sync_status = 'PENDING'
              AND f.retry_count < f.max_retries
              AND f.next_retry_at <= CURRENT_TIMESTAMP
              AND f.odoo_product_id IS NOT NULL
            ORDER BY f.next_retry_at
            LIMIT %s
            """,
            (limit,),
        )
        due = cur.fetchall()

    results, connections = [], {}
    for failure_id, connection_id, record_id, model in due:
        try:
            if connection_id not in connections:
                connections[connection_id] = get_connection_by_id(connection_id)
            sync_record(connections[connection_id], model, record_id)     # marks the row RESOLVED
            results.append({"connection_id": connection_id, "model": model,
                            "odoo_id": record_id, "status": "RESOLVED"})
        except Exception as exc:
            error = as_sync_error(exc)
            with get_db_connection() as conn, conn.cursor() as cur:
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
            results.append({"connection_id": connection_id, "model": model, "odoo_id": record_id,
                            "status": "FAILED_AGAIN", "error": str(error)})

    return {"processed": len(results), "results": results}
