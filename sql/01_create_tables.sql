-- ============================================================================
-- QED item tables for the TEST schema (marketplace)
--
-- Column names, types, defaults and keys copy QED's schema.prisma, so the
-- webhook code works unchanged when it is later pointed at the real QED schema.
-- Only foreign keys between these tables are created (QED_Themes etc. are left out).
--
-- Safe to run more than once. To use another schema, change the two lines below.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS marketplace;
SET search_path TO marketplace;


-- ---------------------------------------------------------------- enums
DO $$ BEGIN
    CREATE TYPE "USER_TYPE" AS ENUM ('Admin', 'Manufacturer', 'ManufacturerUser', 'TicketTaker',
        'Customer', 'Agent', 'AgentUser', 'Reseller', 'Verifier3rdParty');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    CREATE TYPE "USER_ROLE" AS ENUM ('Admin', 'User', 'Manufacturer', 'ManufacturerUser', 'TicketTaker',
        'Consumer', 'Agent', 'AgentUser', 'CompanyAdmin', 'TokenCreator', 'NoteCreator');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    CREATE TYPE "PERMISSIONS" AS ENUM ('Admin');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    CREATE TYPE "CLIENT_ORG_TYPE" AS ENUM ('Manufacturer');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;


-- ---------------------------------------------------------------- QED_Client_Org
CREATE TABLE IF NOT EXISTS "QED_Client_Org" (
    "id"                   TEXT              NOT NULL,
    "type"                 "CLIENT_ORG_TYPE" NOT NULL,
    "name"                 TEXT              NOT NULL,
    "themeColor"           TEXT,
    "isActive"             BOOLEAN           DEFAULT true,
    "walletName"           TEXT,
    "attribute1"           TEXT,
    "attribute2"           TEXT,
    "attribute3"           TEXT,
    "attribute4"           TEXT,
    "attribute5"           TEXT,
    "attribute6"           TEXT,
    "attribute7"           TEXT,
    "attribute8"           TEXT,
    "attribute9"           TEXT,
    "attribute10"          TEXT,
    "userId"               INTEGER,
    "qedThemeId"           INTEGER,          -- FK to QED_Themes not created in test schema
    "createdAt"            TIMESTAMP(3)      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "timestamp"            TIMESTAMP(3)      NOT NULL,
    "applicationsecretkey" TEXT,
    CONSTRAINT "QED_Client_Org_pkey" PRIMARY KEY ("id")
);


-- ---------------------------------------------------------------- User
CREATE TABLE IF NOT EXISTS "User" (
    "id"               TEXT          NOT NULL,
    "authProvider"     TEXT          NOT NULL,
    "authUid"          TEXT          NOT NULL,
    "fuid"             TEXT,
    "type"             "USER_TYPE"   NOT NULL,
    "email"            TEXT          NOT NULL,
    "phone"            TEXT,
    "invited"          BOOLEAN,
    "inviteCode"       TEXT,
    "accepted"         BOOLEAN,
    "displayName"      TEXT,
    "firstName"        TEXT,
    "lastName"         TEXT,
    "latitude"         TEXT,
    "longitude"        TEXT,
    "permissions"      "PERMISSIONS"[],
    "role"             "USER_ROLE"   NOT NULL,
    "orgId"            TEXT,
    "createdAt"        TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "timestamp"        TIMESTAMP(3)  NOT NULL,
    "isActive"         BOOLEAN       NOT NULL DEFAULT true,
    "isMFAEanbled"     BOOLEAN       NOT NULL DEFAULT false,
    "status"           TEXT,
    "displayRole"      TEXT,
    "companyName"      TEXT,
    "contactNumber"    TEXT,
    "productCategory"  TEXT,
    "systemIdentifier" TEXT,
    "walletName"       TEXT,
    "displayed"        BOOLEAN       NOT NULL DEFAULT true,
    "zipCode"          TEXT,
    "policyAcceptedAt" TIMESTAMP(3),
    "onboardingstatus" BOOLEAN       DEFAULT true,
    CONSTRAINT "User_pkey" PRIMARY KEY ("id"),
    CONSTRAINT "User_orgId_fkey" FOREIGN KEY ("orgId")
        REFERENCES "QED_Client_Org" ("id") ON DELETE SET NULL ON UPDATE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS "User_fuid_key"  ON "User" ("fuid");
CREATE UNIQUE INDEX IF NOT EXISTS "User_email_key" ON "User" ("email");
CREATE UNIQUE INDEX IF NOT EXISTS "User_phone_key" ON "User" ("phone");
CREATE UNIQUE INDEX IF NOT EXISTS "User_authProvider_authUid_key" ON "User" ("authProvider", "authUid");


-- ---------------------------------------------------------------- SMEItemConfiguration
-- (QED has no primary key here, only a unique index on id - copied as is)
CREATE TABLE IF NOT EXISTS "SMEItemConfiguration" (
    "id"              TEXT         NOT NULL,
    "orgId"           TEXT         NOT NULL,
    "isActive"        BOOLEAN      NOT NULL DEFAULT true,
    "createBy"        TEXT,
    "createdAt"       TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "createdDateOnly" DATE         NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updateby"        TEXT,
    "timestamp"       TIMESTAMP(3) NOT NULL,
    "name"            TEXT         DEFAULT 'Default',
    CONSTRAINT "SMEItemConfiguration_orgId_fkey" FOREIGN KEY ("orgId")
        REFERENCES "QED_Client_Org" ("id") ON DELETE RESTRICT ON UPDATE CASCADE,
    CONSTRAINT "SMEItemConfiguration_createBy_fkey" FOREIGN KEY ("createBy")
        REFERENCES "User" ("id") ON DELETE SET NULL ON UPDATE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS "SMEItemConfiguration_id_key" ON "SMEItemConfiguration" ("id");


-- ---------------------------------------------------------------- SMEItemConfigurationDetail
-- (QED has no foreign key on configurationId - copied as is)
CREATE TABLE IF NOT EXISTS "SMEItemConfigurationDetail" (
    "id"              TEXT         NOT NULL,
    "configurationId" TEXT         NOT NULL,
    "labelName"       TEXT         NOT NULL,
    "keyName"         TEXT         NOT NULL,
    "labelType"       TEXT         NOT NULL,
    "isMandatory"     BOOLEAN      NOT NULL DEFAULT false,
    "isSortable"      BOOLEAN      NOT NULL DEFAULT false,
    "isSearchable"    BOOLEAN      NOT NULL DEFAULT false,
    "characterLength" INTEGER      NOT NULL,
    "isDisplayed"     BOOLEAN      DEFAULT true,
    "timestamp"       TIMESTAMP(3) DEFAULT CURRENT_TIMESTAMP,
    "updateby"        TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS "SMEItemConfigurationDetail_id_key" ON "SMEItemConfigurationDetail" ("id");


-- ---------------------------------------------------------------- SMEItem
CREATE TABLE IF NOT EXISTS "SMEItem" (
    "id"                   SERIAL        NOT NULL,
    "index"                TEXT          NOT NULL,
    "name"                 TEXT          NOT NULL,
    "category"             TEXT,
    "shortdescription"     VARCHAR(500),
    "description"          VARCHAR(2000),
    "upcCode"              TEXT,
    "skuCode"              TEXT,
    "identifierCode"       TEXT,
    "dataLinks"            TEXT,
    "isActive"             BOOLEAN       NOT NULL DEFAULT true,
    "orgId"                TEXT,
    "createBy"             TEXT,
    "createdAt"            TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "createdDateOnly"      DATE          NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updateby"             TEXT,
    "timestamp"            TIMESTAMP(3)  NOT NULL,
    "attribute1"           TEXT,
    "attribute2"           TEXT,
    "attribute3"           TEXT,
    "attribute4"           TEXT,
    "attribute5"           TEXT,
    "attribute6"           TEXT,
    "attribute7"           TEXT,
    "attribute8"           TEXT,
    "attribute9"           TEXT,
    "attribute10"          TEXT,
    "attribute11"          TEXT,
    "attribute12"          TEXT,
    "attribute13"          TEXT,
    "attribute14"          TEXT,
    "attribute15"          TEXT,
    "configurationId"      TEXT,
    "applicationproductid" TEXT,
    "maxscancountallowed"  INTEGER       DEFAULT 0,
    CONSTRAINT "SMEItem_pkey" PRIMARY KEY ("id"),
    CONSTRAINT "SMEItem_createBy_fkey" FOREIGN KEY ("createBy")
        REFERENCES "User" ("id") ON DELETE SET NULL ON UPDATE CASCADE,
    CONSTRAINT "SMEItem_updateby_fkey" FOREIGN KEY ("updateby")
        REFERENCES "User" ("id") ON DELETE SET NULL ON UPDATE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS "SMEItem_index_key" ON "SMEItem" ("index");

-- Added for the Odoo sync (not in QED yet): one QED item per Odoo product per org.
-- Rows with NULL applicationproductid (items created in the QED UI) are not affected.
CREATE UNIQUE INDEX IF NOT EXISTS "SMEItem_orgId_applicationproductid_key"
    ON "SMEItem" ("orgId", "applicationproductid");


-- ---------------------------------------------------------------- webhook_sync_failures
-- Same table the old service used. If it already exists this does nothing.
CREATE TABLE IF NOT EXISTS webhook_sync_failures (
    id              BIGSERIAL PRIMARY KEY,
    odoo_product_id INTEGER,
    product_name    TEXT,
    webhook_payload JSONB,
    sync_status     TEXT      NOT NULL DEFAULT 'PENDING',   -- PENDING | FAILED | RESOLVED
    retry_count     INTEGER   NOT NULL DEFAULT 0,
    max_retries     INTEGER   NOT NULL DEFAULT 5,
    last_error      TEXT,
    next_retry_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS webhook_sync_failures_product_status_idx
    ON webhook_sync_failures (odoo_product_id, sync_status);
