"""
gen_kafka_ddl.py — Generate ClickHouse Kafka engine layer for Debezium CDC ingestion.

Reads  : pg_schema_raw.json  (same source as gen_ch_ddl.py)
Writes :
  clickhouse_kafka_layer.sql      — Kafka engine tables + Materialized Views → pg_stage.raw_*
  debezium/connector-config.json  — Debezium PostgreSQL connector with computed table.include.list

Pattern per table:
  pg_stage.kafka_raw_{tbl}   ENGINE=Kafka  (reads from Kafka topic vipani.public.{tbl})
  pg_stage.mv_kafka_{tbl}    MATERIALIZED VIEW  (inserts into pg_stage.raw_{tbl})

Column type strategy in Kafka engine table:
  Integer types  → Nullable(Int64)   (JSON numbers always fit Int64)
  Float types    → Nullable(Float64)
  All others     → Nullable(String)  (Decimal as string per Debezium config, timestamps as ISO 8601)
MV handles explicit casting back to raw table types.
"""

import json
import re
import os
from pathlib import Path

# ── paths ─────────────────────────────────────────────────────────────────────

#BASE         = Path(r'/home/user/PROJECT/KAfka/VIPANI_DE')
SCHEMA_FILE  =  'pg_schema_raw.json'
OUT_DDL      = 'clickhouse_kafka_layer.sql'
OUT_CONNECTOR =  Path('debezium/connector-config.json')

# ── load schema ───────────────────────────────────────────────────────────────

with open(SCHEMA_FILE) as f:
    data = json.load(f)

schema = data['schema']
pks    = data['pks']

# ── exclusion / classification (identical to gen_ch_ddl.py) ──────────────────

EXCLUDED = {
    'django_admin_log','django_celery_results_chordcounter','django_celery_results_customtaskresult',
    'django_celery_results_groupresult','django_celery_results_taskresult','django_content_type',
    'django_migrations','django_session',
    'oauth2_provider_accesstoken','oauth2_provider_application','oauth2_provider_grant',
    'oauth2_provider_idtoken','oauth2_provider_refreshtoken','social_auth_association',
    'social_auth_code','social_auth_nonce','social_auth_partial','social_auth_usersocialauth',
    'all_notifications','notification_device_info','notification_template','notification_types',
    'notification_user_config','core_notification','auction_autobid_notification',
    'dealroom_messages_notification',
    'crm_bulk_uploads','rfq_bulk_uploads','prf_bulk_uploads','order_bulk_uploads','bom_upload',
    'catalog_products_upload','catalog_upload_items','order_bulk_upload_items','rfq_upload_items',
    'prf_upload_items','crm_deal_upload_items','crm_lead_upload_items','user_bulk_upload_items',
    'bluet_uploads','bluet_file_uploads','bluet_temp_products','user_bom_upload',
    'auth_group','auth_group_permissions','auth_permission','role_access_table','user_role_table',
    'userApis_user_groups','userApis_user_userRole','userApis_user_user_permissions',
    'userApis_roletemplates','userApis_userotps',
    'module_form_elements','module_requirement_fields','module_structure','modules',
    'default_actions','default_module_table','default_requirement_fields','default_sub_module_table',
    'module_sequence_generation','service_form_core_elements','service_form_element_types',
    'service_form_elements','signature_providers',
    'vendorTemplates_templatecategories','vendorTemplates_templateshtml','vendorTemplates_vendortemplates',
    'vendor_contact_form',
    'queue_result','temp_po_users','temp_preferred_partners','po_manual_temp_products',
    'po_purchaseordertempproducts','warehouse_temp_products','bt_rfq_temp_products',
    'core_api_call_log','core_task_error_log','logs','matomo_logs_ds','saved_search',
}

LOG_TABLE_NAMES = {
    'bt_auction_activity_logs','bt_prf_activity_logs','bt_rfq_activity_logs','bt_po_activity_logs',
    'crm_activity_logs','crm_customer_activity_logs','core_user_activity_log','dealroom_call_logs',
}

MONETARY_RE = re.compile(
    r'(price|amount|charges?|discount|gst|increment|earnest|fee|'
    r'shipping|logistics|insurance|net_pay|payable|platform_fee|vipani_fee|'
    r'balance_amount|paid_amount|net_amount|gross_amount)',
    re.IGNORECASE
)
BOOL_NAME_RE  = re.compile(r'^(is_|has_|can_|show_|allow_|enable_)', re.IGNORECASE)
BOOL_EXACT    = {'awarded','manually_changed','active','is_active','is_re_listed',
                 'is_question_type','is_default','re_listed'}
LC_NULLABLE   = {
    'status','currency','visibility','input_type','type','level','gender','country',
    'state','source','award_status','bid_status','bidding_status','auction_type',
    'buyer_type','product_type','rfq_product_type','address_type','document_type',
    'evaluation_type','approval_auth_type','module_type','match_status','payment_status',
    'shipment_type','warranty_status','condition_grading','audit_type',
}

# ── pg → ClickHouse type (copied from gen_ch_ddl.py) ─────────────────────────

def pg_to_ch(col):
    dt  = col['data_type']
    udt = col['udt_name']
    nullable  = col['nullable'] == 'YES'
    max_len   = col['max_len']
    np_       = col['num_precision']
    ns_       = col['num_scale']
    name      = col.get('column', '')

    if dt == 'ARRAY' or (udt and udt.startswith('_')):
        inner_udt = udt[1:] if udt and udt.startswith('_') else 'varchar'
        inner_col = dict(col, udt_name=inner_udt, data_type='', nullable='NO')
        return 'Array({})'.format(pg_to_ch(inner_col))

    if udt in ('int4', 'serial'):
        base = 'Bool' if (BOOL_NAME_RE.match(name) or name in BOOL_EXACT) else 'Int32'
    elif udt in ('int8', 'bigserial'): base = 'Int64'
    elif udt in ('int2',):             base = 'Int16'
    elif udt in ('bool',):             base = 'Bool'
    elif udt in ('float4',):           base = 'Float32'
    elif udt in ('float8',):
        base = 'Decimal(18, 4)' if MONETARY_RE.search(name) else 'Float64'
    elif dt in ('numeric', 'decimal'):
        p = np_ if np_ else 18
        s = ns_ if ns_ else 4
        base = 'Decimal({}, {})'.format(p, s)
    elif udt == 'date':                base = 'Date'
    elif 'timestamp' in dt or udt in ('timestamp', 'timestamptz'): base = 'DateTime'
    elif udt == 'uuid':                base = 'UUID'
    elif udt in ('json', 'jsonb'):     base = 'String'
    elif udt in ('varchar','bpchar','char','name','text','citext'):
        if nullable:
            if name.lower() in LC_NULLABLE and (not max_len or max_len <= 100):
                return 'LowCardinality(Nullable(String))'
            return 'Nullable(String)'
        else:
            if max_len and max_len <= 100:
                return 'LowCardinality(String)'
            return 'String'
    else:
        base = 'String'

    return 'Nullable({})'.format(base) if nullable else base


# ── Kafka engine table type (all nullable, simplified for JSON ingestion) ─────

def kafka_col_type(ch_type):
    """Map raw table ClickHouse type → Kafka engine table type.

    Kafka engine reads JSON from Debezium. All types are nullable because
    DELETEs send null for every column. Debezium config:
      decimal.handling.mode=string  → Decimal arrives as JSON string
      time.precision.mode=connect   → Timestamps arrive as ISO 8601 strings
    """
    inner = ch_type
    # Strip wrappers iteratively
    changed = True
    while changed:
        changed = False
        for prefix in ('LowCardinality(Nullable(', 'LowCardinality(', 'Nullable('):
            if inner.startswith(prefix):
                inner = inner[len(prefix):]
                # Remove matching trailing ')'
                close = prefix.count('(')
                for _ in range(close):
                    if inner.endswith(')'):
                        inner = inner[:-1]
                changed = True
                break

    if inner in ('Int8', 'Int16', 'Int32', 'Int64', 'Bool'):
        return 'Nullable(Int64)'
    elif inner in ('Float32', 'Float64'):
        return 'Nullable(Float64)'
    else:
        # Decimal, DateTime, Date, UUID, String, Array → all as Nullable(String)
        return 'Nullable(String)'


# ── MV cast expression ────────────────────────────────────────────────────────

def mv_cast_expr(col_name, ch_type):
    """Return SELECT expression to cast Kafka table column → raw table type."""
    col  = '`{}`'.format(col_name)
    inner = ch_type

    # Determine nullability and strip wrappers
    is_nullable = 'Nullable' in inner
    changed = True
    while changed:
        changed = False
        for prefix in ('LowCardinality(Nullable(', 'LowCardinality(', 'Nullable('):
            if inner.startswith(prefix):
                inner = inner[len(prefix):]
                close = prefix.count('(')
                for _ in range(close):
                    if inner.endswith(')'):
                        inner = inner[:-1]
                changed = True
                break

    if inner in ('Int64',):
        return col  # Nullable(Int64) → Int64: ClickHouse implicit cast

    if inner in ('Int8', 'Int16', 'Int32'):
        if is_nullable:
            return 'toInt32OrNull(toString({}))'.format(col)
        return 'toInt32OrZero(toString({}))'.format(col)

    if inner == 'Bool':
        return 'CAST(toInt8OrNull(toString({})) AS Nullable(Bool))'.format(col)

    if inner in ('Float32', 'Float64'):
        return col  # Nullable(Float64) → Float32/64: implicit OK

    if inner.startswith('Decimal('):
        m = re.search(r'Decimal\(\s*\d+\s*,\s*(\d+)\s*\)', inner)
        scale = m.group(1) if m else '4'
        return 'toDecimal64OrNull(toString({}), {})'.format(col, scale)

    if inner == 'DateTime':
        return 'parseDateTimeBestEffortOrNull({})'.format(col)

    if inner == 'Date':
        return 'toDateOrNull({})'.format(col)

    if inner == 'UUID':
        return 'toUUIDOrNull({})'.format(col)

    if inner.startswith('Array('):
        return "JSONExtract(coalesce({}, '[]'), '{}')".format(col, inner)

    return col  # String, LowCardinality(String) → direct


# ── Debezium CDC fields present in Kafka message after ExtractNewRecordState ──

DEBEZIUM_COLS = [
    ('__op',            'Nullable(String)'),
    ('__ts_ms',         'Nullable(Int64)'),
    ('__source_ts_ms',  'Nullable(Int64)'),
    ('__lsn',           'Nullable(Int64)'),
    ('__txId',          'Nullable(Int64)'),
    ('__db',            'Nullable(String)'),
    ('__schema',        'Nullable(String)'),
    ('__table',         'Nullable(String)'),
    ('__deleted',       'Nullable(String)'),
]

# ── High-volume tables needing more Kafka consumers ───────────────────────────

HIGH_VOLUME = {
    'auction_bidders_bidding':             3,
    'inventoryManagement_stockledger':     2,
    'master_products':                     2,
    'vendor_products':                     2,
}

# ── Generate SQL ──────────────────────────────────────────────────────────────

lines = []
lines.append('-- ============================================================')
lines.append('-- ClickHouse Kafka Engine Layer  --  pg_stage database')
lines.append('-- Generated by: gen_kafka_ddl.py')
lines.append('-- Pairs with  : clickhouse_ddl_raw_layer.sql (raw_* sink tables)')
lines.append('--')
lines.append('-- Pattern per table:')
lines.append('--   kafka_raw_{t}  ENGINE=Kafka  (consumes vipani.public.{t})')
lines.append('--   mv_kafka_{t}   MATERIALIZED VIEW  (→ pg_stage.raw_{t})')
lines.append('--')
lines.append('-- Before applying: set KAFKA_BROKER_LIST in your env / run_kafka_ddl.py')
lines.append('-- Broker placeholder: {KAFKA_BROKER_LIST}  (e.g. 127.0.0.1:29092)')
lines.append('-- ============================================================')
lines.append('')
lines.append('CREATE DATABASE IF NOT EXISTS pg_stage;')
lines.append('')

included_tables = []
included_count  = 0

for tbl in sorted(schema.keys()):
    cols = schema[tbl]
    if tbl in EXCLUDED:
        continue

    included_tables.append('public.{}'.format(tbl))
    included_count += 1
    num_consumers = HIGH_VOLUME.get(tbl, 1)

    # ── Kafka Engine Table ────────────────────────────────────────────────────
    lines.append('-- --------------------------------------------------------')
    lines.append('-- Source PG table: public.{}'.format(tbl))
    lines.append('-- --------------------------------------------------------')
    lines.append('')
    lines.append('CREATE TABLE IF NOT EXISTS pg_stage.`kafka_raw_{}`'.format(tbl))
    lines.append('(')

    col_defs = []
    col_cast_map = {}  # col_name → cast expression for MV

    for c in cols:
        ch_type  = pg_to_ch(c)
        k_type   = kafka_col_type(ch_type)
        cast_exp = mv_cast_expr(c['column'], ch_type)
        col_defs.append('    `{}`  {}'.format(c['column'], k_type))
        col_cast_map[c['column']] = (cast_exp, ch_type)

    # Debezium CDC fields
    col_defs.append('    -- Debezium ExtractNewRecordState SMT fields')
    for fname, ftype in DEBEZIUM_COLS:
        col_defs.append('    `{}`  {}'.format(fname, ftype))

    lines.append(',\n'.join(col_defs))
    lines.append(')')
    lines.append('ENGINE = Kafka')
    lines.append('SETTINGS')
    lines.append("    kafka_broker_list     = '{KAFKA_BROKER_LIST}',")
    lines.append("    kafka_topic_list      = 'vipani.public.{}',".format(tbl))
    lines.append("    kafka_group_name      = 'clickhouse-pg-stage-consumer',")
    lines.append("    kafka_format          = 'JSONEachRow',")
    lines.append("    kafka_skip_broken_messages = 100,")
    lines.append("    kafka_num_consumers   = {};".format(num_consumers))
    lines.append('')

    # ── Materialized View ─────────────────────────────────────────────────────
    lines.append('CREATE MATERIALIZED VIEW IF NOT EXISTS pg_stage.`mv_kafka_{}`'.format(tbl))
    lines.append('TO pg_stage.`raw_{}`'.format(tbl))
    lines.append('AS SELECT')

    mv_cols = []
    for col_name, (cast_exp, ch_type) in col_cast_map.items():
        mv_cols.append('    {} AS `{}`'.format(cast_exp, col_name))

    # CDC envelope mapping: Debezium fields → raw table _cdc_* columns
    mv_cols.append("    coalesce(`__op`, 'r')                 AS _cdc_op")
    mv_cols.append('    coalesce(`__ts_ms`, 0)                AS _cdc_ts_ms')
    mv_cols.append('    coalesce(`__source_ts_ms`, 0)         AS _cdc_source_ts_ms')
    mv_cols.append('    `__lsn`                               AS _cdc_lsn')
    mv_cols.append('    `__txId`                              AS _cdc_txid')
    mv_cols.append("    coalesce(`__db`, '')                  AS _cdc_db")
    mv_cols.append("    coalesce(`__schema`, 'public')        AS _cdc_schema")
    mv_cols.append("    coalesce(`__table`, '{}')             AS _cdc_table".format(tbl))
    # Virtual columns from ClickHouse Kafka engine (not defined in table schema)
    mv_cols.append('    _topic                                AS _kafka_topic')
    mv_cols.append('    _partition                            AS _kafka_partition')
    mv_cols.append('    _offset                               AS _kafka_offset')
    mv_cols.append('    now()                                 AS _ingested_at')

    lines.append(',\n'.join(mv_cols))
    lines.append('FROM pg_stage.`kafka_raw_{}`;'.format(tbl))
    lines.append('')

lines.append('-- ============================================================')
lines.append('-- {} tables included'.format(included_count))
lines.append('-- ============================================================')

with open(OUT_DDL, 'w', encoding='utf-8') as f:
    f.write('\n'.join(lines))

print('Wrote {} with {} tables.'.format(OUT_DDL, included_count))

# ── Generate Debezium Connector Config ────────────────────────────────────────

OUT_CONNECTOR.parent.mkdir(parents=True, exist_ok=True)

table_include_list = ','.join('public."{}"'.format(t.split('.', 1)[1]) for t in included_tables)

connector_config = {
    "name": "vipani-postgres-connector",
    "config": {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",

        # Source connection
        "database.hostname":   "34.93.93.62",
        "database.port":       "5718",
        "database.user":       "vipani_cdc",
        "database.password":   "${env:CDC_DB_PASSWORD}",
        "database.dbname":     "bluet_devpy_rel_feb26",
        "database.server.name": "vipani",

        # Replication
        "plugin.name":         "pgoutput",
        "publication.name":    "vipani_analytics_pub",
        "slot.name":           "vipani_cdc_slot",
        "snapshot.mode":       "initial",
        "snapshot.fetch.size": "10000",

        # Table filter (auto-generated from inclusion list)
        "table.include.list": table_include_list,

        # Topic config
        "topic.prefix":                           "vipani",
        "topic.creation.enable":                  "true",
        "topic.creation.default.replication.factor": "1",
        "topic.creation.default.partitions":      "3",
        "topic.creation.default.retention.ms":    "604800000",

        # ExtractNewRecordState SMT — flattens Debezium envelope to flat row
        "transforms": "unwrap",
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
        "transforms.unwrap.add.fields": "op,ts_ms,source.ts_ms,source.lsn,source.txId,source.db,source.schema,source.table",
        "transforms.unwrap.add.headers": "",
        "transforms.unwrap.delete.handling.mode": "rewrite",
        "transforms.unwrap.drop.tombstones":      "true",
        "transforms.unwrap.add.fields.prefix":    "__",

        # Type handling
        "decimal.handling.mode":   "string",
        "time.precision.mode":     "connect",
        "binary.handling.mode":    "base64",
        "interval.handling.mode":  "string",

        # Performance
        "heartbeat.interval.ms":   "30000",
        "max.batch.size":          "4096",
        "max.queue.size":          "32768",
        "poll.interval.ms":        "500",
        "snapshot.max.threads":    "4",

        # Fault tolerance: route broken messages to DLQ instead of stopping
        "errors.tolerance":                              "all",
        "errors.deadletterqueue.topic.name":             "vipani.dlq",
        "errors.deadletterqueue.context.headers.enable": "true",
    }
}

import json as _json
with open(OUT_CONNECTOR, 'w', encoding='utf-8') as f:
    _json.dump(connector_config, f, indent=2)

print('Wrote {}.'.format(OUT_CONNECTOR.name))
print('Table include list: {} tables'.format(len(included_tables)))
print('')
print('Next steps:')
print('  1. python run_kafka_ddl.py --broker 127.0.0.1:29092')
print('  2. curl -X POST http://<kafka-connect-host>:8083/connectors \\')
print('       -H "Content-Type: application/json" \\')
print('       -d @debezium/connector-config.json')
