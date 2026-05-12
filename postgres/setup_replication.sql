-- ============================================================
-- PostgreSQL Logical Replication Setup for Debezium CDC
-- Run as superuser on PostgreSQL at 34.93.93.62:5718
-- DB: bluet_devpy_rel_feb26
-- ============================================================

-- Step 1: Enable logical replication (requires PostgreSQL restart after this)
-- Verify current setting first:
SHOW wal_level;

-- If not 'logical', update and restart:
ALTER SYSTEM SET wal_level = logical;
-- >> Restart PostgreSQL now before continuing <<

-- Step 2: Create a dedicated CDC user with minimal permissions
CREATE USER vipani_cdc WITH
    REPLICATION
    LOGIN
    PASSWORD 'replace_with_strong_password';

GRANT CONNECT ON DATABASE bluet_devpy_rel_feb26 TO vipani_cdc;
GRANT USAGE ON SCHEMA public TO vipani_cdc;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO vipani_cdc;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO vipani_cdc;

-- Step 3: Create a publication scoped to analytics-relevant tables only
-- (Excludes Django, OAuth, notifications, bulk uploads, roles — matching gen_ch_ddl.py exclusion list)
CREATE PUBLICATION vipani_analytics_pub FOR TABLE
    -- Identity & Org
    "userApis_user",
    "userApis_organization",
    "userApis_team",
    "userApis_approvalflow",
    "userApis_approvallevel",
    "organization_levels",
    "vendor_contact_details",

    -- PRF
    "bt_prf",
    "bt_prf_products",
    "bt_prf_activity_logs",
    "bt_prf_approve_users",
    "bt_prf_status",

    -- RFQ
    "bt_rfq",
    "bt_rfq_products",
    "bt_rfq_quotes",
    "bt_rfq_quotes_history",
    "bt_rfq_activity_logs",
    "bt_rfq_address",
    "bt_rfq_status",

    -- Auctions
    "bt_auctions",
    "bt_auction_products",
    "auction_bidders_bidding",
    "auction_auto_bidding",
    "bt_auction_activity_logs",

    -- Purchase Orders
    "po_details",
    "po_items",
    "po_proforma_invoice",
    "po_tax_invoice",
    "po_tax_invoice_items",
    "po_asn",
    "po_asn_packages",
    "po_status",
    "bt_po_activity_logs",

    -- Payments
    "transactions",
    "pre_payment_data",
    "payments_sellerpaymentslog",

    -- Inventory
    "inventoryManagement_inventorystock",
    "inventoryManagement_stockledger",
    "inventoryManagement_warehouse",
    "inventoryManagement_prfmatrialrequest",

    -- Contracts
    "contracts",
    "contract_parties",
    "contract_documents",
    "contract_status",

    -- CRM
    "crm_leads",
    "crm_deals",
    "crm_customers",
    "crm_activity_logs",
    "crm_customer_activity_logs",
    "bt_crm_status",

    -- Products & Catalog
    "master_products",
    "vendor_products",
    "categories",
    "commodities",
    "category_codes",

    -- Social
    "sm_post",
    "sm_comments",
    "sm_likes"
;

-- Step 4: Verify publication was created
SELECT pubname, puballtables, pubinsert, pubupdate, pubdelete
FROM pg_publication
WHERE pubname = 'vipani_analytics_pub';

-- Step 5: Cap WAL accumulation in case ClickHouse/Kafka goes down
ALTER SYSTEM SET max_slot_wal_keep_size = '10GB';
SELECT pg_reload_conf();

-- Step 6: The replication slot is created automatically by Debezium on first connect.
-- To pre-create manually (optional):
-- SELECT pg_create_logical_replication_slot('vipani_cdc_slot', 'pgoutput');

-- Verify slot after Debezium starts:
-- SELECT slot_name, plugin, active, restart_lsn FROM pg_replication_slots;
