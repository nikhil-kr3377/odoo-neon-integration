-- ============================================================================
-- Test data for the marketplace schema. It stands in for what the QED UI creates:
--   one organisation, one integration user, and the configurations "Watch" and
--   "Earbud" with their labels (as on the Item Configuration screen).
--
-- Use these ids in the Render environment variables:
--   QED_ORG_ID         = 00000000-0000-4000-8000-000000000001
--   QED_SYSTEM_USER_ID = 00000000-0000-4000-8000-000000000002
--
-- keyName rule used here: standard labels -> the SMEItem column,
-- custom labels -> attribute1, attribute2 ... (numbered per configuration).
-- Safe to run more than once.
-- ============================================================================

SET search_path TO marketplace;

-- ---------------------------------------------------------------- organisation
INSERT INTO "QED_Client_Org" ("id", "type", "name", "timestamp")
VALUES ('00000000-0000-4000-8000-000000000001', 'Manufacturer', 'Test Manufacturer', CURRENT_TIMESTAMP)
ON CONFLICT ("id") DO NOTHING;

-- ---------------------------------------------------------------- integration user
INSERT INTO "User" ("id", "authProvider", "authUid", "type", "email", "role",
                    "orgId", "displayName", "timestamp")
VALUES ('00000000-0000-4000-8000-000000000002', 'system', 'odoo-integration',
        'ManufacturerUser', 'odoo-integration@test.local', 'ManufacturerUser',
        '00000000-0000-4000-8000-000000000001', 'Odoo Integration', CURRENT_TIMESTAMP)
ON CONFLICT ("id") DO NOTHING;

-- ---------------------------------------------------------------- configurations
INSERT INTO "SMEItemConfiguration" ("id", "orgId", "name", "createBy", "timestamp")
VALUES
    ('00000000-0000-4000-8000-000000000101', '00000000-0000-4000-8000-000000000001', 'Watch',
     '00000000-0000-4000-8000-000000000002', CURRENT_TIMESTAMP),
    ('00000000-0000-4000-8000-000000000102', '00000000-0000-4000-8000-000000000001', 'Earbud',
     '00000000-0000-4000-8000-000000000002', CURRENT_TIMESTAMP)
ON CONFLICT ("id") DO NOTHING;

-- ---------------------------------------------------------------- labels
INSERT INTO "SMEItemConfigurationDetail"
    ("id", "configurationId", "labelName", "keyName", "labelType",
     "isMandatory", "isSortable", "isSearchable", "isDisplayed", "characterLength")
SELECT gen_random_uuid()::text, v.config_id, v.label, v.key_name, v.label_type,
       v.mandatory, true, true, true, v.char_length
FROM (VALUES
    -- Watch
    ('00000000-0000-4000-8000-000000000101', 'Category',               'category',            'text',     false, 100),
    ('00000000-0000-4000-8000-000000000101', 'Item Name',              'name',                'text',     true,  100),
    ('00000000-0000-4000-8000-000000000101', 'SKU Code',               'skuCode',             'text',     false, 100),
    ('00000000-0000-4000-8000-000000000101', 'UPC Code',               'upcCode',             'text',     false, 100),
    ('00000000-0000-4000-8000-000000000101', 'Short Description',      'shortdescription',    'textarea', true,  250),
    ('00000000-0000-4000-8000-000000000101', 'Description',            'description',         'textarea', true,  500),
    ('00000000-0000-4000-8000-000000000101', 'Data Links',             'dataLinks',           'text',     false, 250),
    ('00000000-0000-4000-8000-000000000101', 'Dial Size',              'attribute1',          'text',     false, 100),
    ('00000000-0000-4000-8000-000000000101', 'Strap Type',             'attribute2',          'text',     true,  100),
    ('00000000-0000-4000-8000-000000000101', 'Max Scan Count Allowed', 'maxscancountallowed', 'number',   false, 10),
    -- Earbud
    ('00000000-0000-4000-8000-000000000102', 'Category',               'category',            'text',     false, 100),
    ('00000000-0000-4000-8000-000000000102', 'Item Name',              'name',                'text',     true,  100),
    ('00000000-0000-4000-8000-000000000102', 'SKU Code',               'skuCode',             'text',     false, 100),
    ('00000000-0000-4000-8000-000000000102', 'UPC Code',               'upcCode',             'text',     false, 100),
    ('00000000-0000-4000-8000-000000000102', 'Short Description',      'shortdescription',    'textarea', true,  250),
    ('00000000-0000-4000-8000-000000000102', 'Description',            'description',         'textarea', false, 500),
    ('00000000-0000-4000-8000-000000000102', 'Battery Life',           'attribute1',          'text',     false, 100),
    ('00000000-0000-4000-8000-000000000102', 'Colour',                 'attribute2',          'text',     false, 100)
) AS v(config_id, label, key_name, label_type, mandatory, char_length)
WHERE NOT EXISTS (
    SELECT 1 FROM "SMEItemConfigurationDetail" d
    WHERE d."configurationId" = v.config_id AND d."labelName" = v.label
);

-- ---------------------------------------------------------------- check
SELECT c."name" AS configuration, d."labelName", d."keyName", d."isMandatory", d."characterLength"
FROM "SMEItemConfiguration" c
JOIN "SMEItemConfigurationDetail" d ON d."configurationId" = c."id"
ORDER BY c."name", d."keyName";
