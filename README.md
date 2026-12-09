# Odoo → QED item sync (multi-company)

Any company that sells with Odoo can publish its products on QED. Each company is a `QED_Client_Org` with one registered Odoo connection. When a product is created or edited in that company's Odoo, an automation rule calls this service. The service then creates or updates the matching **Items** in QED under that company's org.

Only **standard Odoo fields** are used. No custom fields or views are needed in the client's Odoo.

## How data maps

One QED item per Odoo **variant**. A product without variants has one variant, so it gives one item. A phone in 3 colours × 2 storage sizes gives 6 items.

| Odoo (standard) | QED |
|---|---|
| Product category, last part (`All / Mobile` → `Mobile`) | `SMEItemConfiguration.name` (per org) and `SMEItem.category` |
| Variant id / product id | `SMEItem.applicationproductid` / `applicationtemplateid` |
| Product name + variant values, e.g. `Vivo Y28 (Blue, 128GB)` | `SMEItem.name` |
| Internal Reference (`default_code`, per variant) | `SMEItem.skuCode` |
| Barcode (`barcode`, per variant) | `SMEItem.upcCode` |
| Sales Description | `SMEItem.shortdescription` |
| Internal Notes / Description (HTML → plain text) | `SMEItem.description` |
| Sales Price incl. variant extra (`lst_price`), currency | `SMEItem.listPrice`, `currency` |
| On hand quantity (only with the Inventory app) | `SMEItem.qtyAvailable` |
| Archived / active (product and variant) | `SMEItem.isActive` |
| Attribute, e.g. Colour = Blue | the column of the label with that name (`attribute1`…`attribute15`, created automatically) |
| Attribute **Max Scan Count Allowed** (optional) | `SMEItem.maxscancountallowed`. If absent: `SMEItemConfiguration.defaultMaxScanCount`, else left as it is in QED |
| — (no Odoo field) | `SMEItem.dataLinks`: maintained in QED, never overwritten |
| Created by / last updated by (Odoo users) | `createBy` / `updateby` → QED `User.id` (users are inserted first if missing) |

Rules:
- **Users first.** Odoo users are matched by `authProvider = 'odoo'` + `authUid = '<connection id>:<odoo user id>'`, then by email. Missing users are inserted into `User` with the client's `orgId`.
- **New categories become new configurations** with the standard labels. **New attributes become new labels** (the next free `attribute1..15`).
- Mandatory labels that are empty reject the product with a 400. Values longer than the label's Character Length are cut, with a warning.
- A variant deleted in Odoo sets its item inactive. A deleted product sets all its items inactive.
- Every product needs a category in Odoo.

## 1. Database

Run in order: `sql/01_create_tables.sql`, `sql/02_seed_test_data.sql`, `sql/03_multi_company.sql`. All three are safe to rerun. Script 03 adds `OdooConnection`, the new `SMEItem` columns, the per-org unique configuration name, `defaultMaxScanCount` and `webhook_sync_failures.connection_id`.

## 2. Render

| Variable | Value |
|---|---|
| `WEBHOOK_SECRET` | protects the admin endpoints (`/admin`, `/preview`, `/retry`) |
| `ENCRYPTION_KEY` | **new**: encrypts the clients' Odoo API keys. Generate once: `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`. Never change it, or stored keys can no longer be read. |
| `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` (or `DATABASE_URL`) | as before |
| `DB_SCHEMA` | optional, default `marketplace` |
| `QED_SYSTEM_USER_ID` | optional fallback when Odoo returns no user |

`ODOO_URL`, `ODOO_API_KEY`, `ODOO_DB` and `QED_ORG_ID` are **no longer used**. They now live in `OdooConnection`, one row per client, and can be removed from Render.

## 3. Onboarding a company (e.g. Vivo)

1. **QED org.** Create its `QED_Client_Org` row (type `Manufacturer`).
2. **In the client's Odoo:**
   1. Create an integration user (Settings → Users & Companies → Users → New) with *Sales: User* (and *Inventory: User* if they use stock).
   2. Log in as that user → My Preferences / Preferences → Account Security → **New API Key**. Send the key, the Odoo URL, the database name and the user's login.
3. **Register the connection:** open `https://<service>.onrender.com/docs` → `POST /admin/{secret}/connections`:
   ```json
   {"org_id": "<QED_Client_Org.id>", "odoo_url": "https://vivo.odoo.com",
    "odoo_db": "vivo", "api_user": "qed-integration@vivo.com", "api_key": "<key>"}
   ```
   The service checks the key, detects the Odoo version (JSON-2 API on Odoo 19+, JSON-RPC on older versions; `odoo_db` and `api_user` are required for the latter), stores the key encrypted and returns `webhook_url`.
4. **Automation rules in the client's Odoo** (developer mode → Settings → Technical → Automation Rules → New), **two** rules:
   - Model **Product** (`product.template`), trigger *On create and edit*, action *Send Webhook Notification*, URL = `webhook_url`, fields: ID, Name
   - The same with Model **Product Variant** (`product.product`). Editing a barcode or internal reference on a variant changes the variant, not the product.
5. **Import existing products:** `POST /admin/{secret}/connections/{connection_id}/sync-all`, then check progress with `GET` on the same URL.
6. Optional: give a configuration a default scan count:
   `UPDATE marketplace."SMEItemConfiguration" SET "defaultMaxScanCount" = 5 WHERE id = '<id>';`

## 4. Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /` , `GET /db-check` | health, DB connection, number of active connections |
| `POST /webhook/{token}` | called by the client's Odoo (`_model` + `_id` from the webhook payload) |
| `POST /admin/{secret}/connections` | register / update a client's Odoo, returns its webhook URL |
| `GET /admin/{secret}/connections` | list connections and their webhook URLs |
| `POST` / `GET /admin/{secret}/connections/{id}/sync-all` | start / watch a full import (runs in the background) |
| `GET /preview/{secret}/{connection_id}/{product_template_id}` | dry run, writes nothing |
| `POST /retry/{secret}` | retry PENDING failures (Render Cron Job every 10 min) |

Stock changes don't fire a product webhook in Odoo. To refresh price and stock, run `sync-all` nightly from a Render Cron Job. On Render's free plan the service can sleep during long imports, so use a paid instance for large catalogues.

## 5. Testing

1. Register two connections for two orgs (e.g. your Odoo for the test org, and a second Odoo database or trial for another org).
2. Product without variants → 1 item; SKU = Internal Reference, UPC = Barcode, price filled.
3. Add Colour with 2 values → 2 items, each with its own SKU/barcode and a Colour label.
4. Change a barcode on one variant → only that item changes (tests the Product Variant rule).
5. Archive the product → its items become inactive.
6. Same category name in both orgs → two separate configurations.
7. Wrong token in the URL → 404, nothing written.

Check rows with:
```sql
SELECT id, name, "skuCode", "upcCode", "listPrice", "isActive", applicationproductid, applicationtemplateid, "orgId"
FROM marketplace."SMEItem" ORDER BY id DESC LIMIT 20;
```

## Before going live on real QED

- Add the 03 changes and the `SMEItem ("orgId", "applicationproductid")` unique index through Prisma (models + `@@unique`), so `prisma migrate` doesn't report drift.
- Confirm with the QED team that custom labels use `keyName` `attribute1`…`attribute15`, and which event registers a new item on the blockchain.
