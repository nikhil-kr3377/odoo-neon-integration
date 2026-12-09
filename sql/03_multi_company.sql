-- ============================================================================
-- Multi-company Odoo sync + standard Odoo fields (run after 01 and 02).
-- Safe to run more than once.
-- ============================================================================

SET search_path TO marketplace;

-- 1. One row per client company's Odoo
CREATE TABLE IF NOT EXISTS "OdooConnection" (
    "id"               TEXT PRIMARY KEY,
    "orgId"            TEXT NOT NULL REFERENCES "QED_Client_Org"("id") ON DELETE RESTRICT,
    "odooUrl"          TEXT NOT NULL,
    "odooDb"           TEXT,
    "apiUser"          TEXT,                 -- login of the API key's user (Odoo < 19)
    "apiKeyEncrypted"  TEXT NOT NULL,
    "webhookToken"     TEXT NOT NULL UNIQUE,
    "odooVersion"      TEXT,
    "isActive"         BOOLEAN NOT NULL DEFAULT TRUE,
    "lastSyncAt"       TIMESTAMP(3),
    "createdAt"        TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt"        TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE ("orgId", "odooUrl", "odooDb")
);
-- "json2" = Odoo 19+ JSON-2 API, "jsonrpc" = older Odoo
ALTER TABLE "OdooConnection" ADD COLUMN IF NOT EXISTS "apiProtocol" TEXT;

-- 2. Items: one per Odoo variant, plus selling data
ALTER TABLE "SMEItem"
    ADD COLUMN IF NOT EXISTS "odooConnectionId"      TEXT REFERENCES "OdooConnection"("id"),
    ADD COLUMN IF NOT EXISTS "applicationtemplateid" TEXT,          -- product.template id
    ADD COLUMN IF NOT EXISTS "listPrice"             NUMERIC(14,2),
    ADD COLUMN IF NOT EXISTS "currency"              TEXT,
    ADD COLUMN IF NOT EXISTS "qtyAvailable"          NUMERIC(14,3);
-- applicationproductid now stores the product.product (variant) id.
CREATE INDEX IF NOT EXISTS "SMEItem_orgId_applicationtemplateid_idx"
    ON "SMEItem" ("orgId", "applicationtemplateid");

-- 3. Configurations are per company
CREATE UNIQUE INDEX IF NOT EXISTS "SMEItemConfiguration_orgId_name_key"
    ON "SMEItemConfiguration" ("orgId", lower("name"));
ALTER TABLE "SMEItemConfiguration"
    ADD COLUMN IF NOT EXISTS "defaultMaxScanCount" INTEGER;

-- 4. Failures know which client they belong to
ALTER TABLE webhook_sync_failures
    ADD COLUMN IF NOT EXISTS connection_id TEXT REFERENCES "OdooConnection"("id");

-- 5. Data Links / Max Scan Count have no standard Odoo field: never block a sync
UPDATE "SMEItemConfigurationDetail"
   SET "isMandatory" = FALSE
 WHERE "keyName" IN ('dataLinks', 'maxscancountallowed');
