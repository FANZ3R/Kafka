"""
schema_monitor.py — Detect PostgreSQL schema drift and alert via email.

Compares current PG information_schema against a saved snapshot (pg_schema_raw.json).
Detects: new tables, dropped tables, new columns, dropped columns, type changes.
On change:
  - Sends email alert with a summary and remediation DDL
  - Writes remediation SQL to schema_changes/<timestamp>.sql
  - Updates the snapshot file

Setup:
  pip install -r requirements.txt
  cp config.yaml.example config.yaml   # fill in SMTP credentials
  python schema_monitor.py             # run once
  crontab -e                           # add: 0 * * * * /path/to/run_monitor.sh
"""

import json
import os
import re
import smtplib
import sys
from datetime import datetime, timezone
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

import psycopg2
import yaml

# ── paths ─────────────────────────────────────────────────────────────────────

BASE         = Path(__file__).resolve().parent.parent
CONFIG_FILE  = Path(__file__).resolve().parent / 'config.yaml'
SNAPSHOT     = BASE / 'pg_schema_raw.json'
CHANGES_DIR  = Path(__file__).resolve().parent / 'schema_changes'
LOG_FILE     = Path(__file__).resolve().parent / 'runs.log'

CHANGES_DIR.mkdir(exist_ok=True)

# ── load config ───────────────────────────────────────────────────────────────

with open(CONFIG_FILE) as f:
    cfg = yaml.safe_load(f)

pg_cfg   = cfg['postgres']
smtp_cfg = cfg['email']

# ── helpers: type mapping (same logic as gen_ch_ddl.py) ──────────────────────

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

def pg_to_ch(col):
    """Convert PG column metadata to ClickHouse type string."""
    dt = col.get('data_type', '')
    udt = col.get('udt_name', '')
    nullable = col.get('nullable', 'YES') == 'YES'
    max_len  = col.get('max_len')
    np_ = col.get('num_precision')
    ns_ = col.get('num_scale')
    name = col.get('column', '')

    if dt == 'ARRAY' or (udt and udt.startswith('_')):
        return 'Array(String)'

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


# ── introspect current PG schema ──────────────────────────────────────────────

EXCLUDED_TABLES = {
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


def fetch_pg_schema():
    """Return {table: [col_dict, ...]} for analytics-relevant tables in PG."""
    conn = psycopg2.connect(
        host=pg_cfg['host'], port=pg_cfg['port'],
        dbname=pg_cfg['dbname'], user=pg_cfg['user'], password=pg_cfg['password']
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT
            c.table_name,
            c.column_name,
            c.data_type,
            c.character_maximum_length,
            c.is_nullable,
            c.column_default,
            c.ordinal_position,
            c.numeric_precision,
            c.numeric_scale,
            c.udt_name
        FROM information_schema.columns c
        JOIN information_schema.tables t
          ON c.table_name = t.table_name AND c.table_schema = t.table_schema
        WHERE c.table_schema = 'public'
          AND t.table_type = 'BASE TABLE'
        ORDER BY c.table_name, c.ordinal_position
    """)
    rows = cur.fetchall()
    cur.close()
    conn.close()

    schema = {}
    for (tname, cname, dtype, maxlen, nullable, default, ordinal,
         np_, ns_, udt) in rows:
        if tname in EXCLUDED_TABLES:
            continue
        schema.setdefault(tname, []).append({
            'column':        cname,
            'data_type':     dtype,
            'max_len':       maxlen,
            'nullable':      nullable,
            'default':       default,
            'ordinal':       ordinal,
            'num_precision': np_,
            'num_scale':     ns_,
            'udt_name':      udt,
        })
    return schema


# ── load snapshot ─────────────────────────────────────────────────────────────

def load_snapshot():
    with open(SNAPSHOT) as f:
        data = json.load(f)
    return data['schema']


def save_snapshot(schema):
    with open(SNAPSHOT) as f:
        data = json.load(f)
    data['schema'] = schema
    with open(SNAPSHOT, 'w') as f:
        json.dump(data, f, indent=2)


# ── diff logic ────────────────────────────────────────────────────────────────

def diff_schemas(baseline, current):
    """Return dict of changes between baseline and current schema dicts."""
    b_tables = set(baseline.keys())
    c_tables = set(current.keys())

    changes = {
        'new_tables':     sorted(c_tables - b_tables),
        'dropped_tables': sorted(b_tables - c_tables),
        'new_columns':    {},   # {table: [col_dict, ...]}
        'dropped_columns':{},   # {table: [col_name, ...]}
        'type_changes':   {},   # {table: [(col, old_type, new_type), ...]}
    }

    for tbl in sorted(b_tables & c_tables):
        b_cols = {c['column']: c for c in baseline[tbl]}
        c_cols = {c['column']: c for c in current[tbl]}

        new_cols = [c_cols[cn] for cn in sorted(set(c_cols) - set(b_cols))]
        if new_cols:
            changes['new_columns'][tbl] = new_cols

        dropped = sorted(set(b_cols) - set(c_cols))
        if dropped:
            changes['dropped_columns'][tbl] = dropped

        type_diffs = []
        for cn in sorted(set(b_cols) & set(c_cols)):
            old_type = pg_to_ch(b_cols[cn])
            new_type = pg_to_ch(c_cols[cn])
            if old_type != new_type:
                type_diffs.append((cn, old_type, new_type))
        if type_diffs:
            changes['type_changes'][tbl] = type_diffs

    return changes


def has_changes(changes):
    return (changes['new_tables'] or changes['dropped_tables'] or
            changes['new_columns'] or changes['dropped_columns'] or changes['type_changes'])


# ── DDL generation for new tables / columns ───────────────────────────────────

LOG_TABLE_NAMES = {
    'bt_auction_activity_logs','bt_prf_activity_logs','bt_rfq_activity_logs','bt_po_activity_logs',
    'crm_activity_logs','crm_customer_activity_logs','core_user_activity_log','dealroom_call_logs',
}

CDC_COLS = """    -- Debezium CDC envelope
    `_cdc_op`               LowCardinality(String),
    `_cdc_ts_ms`            Int64  CODEC(Delta(8), LZ4),
    `_cdc_source_ts_ms`     Int64  CODEC(Delta(8), LZ4),
    `_cdc_lsn`              Nullable(Int64)  CODEC(Delta(8), LZ4),
    `_cdc_txid`             Nullable(Int64),
    `_cdc_db`               LowCardinality(String),
    `_cdc_schema`           LowCardinality(String),
    `_cdc_table`            LowCardinality(String),
    -- Kafka envelope
    `_kafka_topic`          LowCardinality(String),
    `_kafka_partition`      Int32  CODEC(Delta(4), LZ4),
    `_kafka_offset`         Int64  CODEC(Delta(8), LZ4),
    -- ClickHouse ingestion metadata
    `_ingested_at`          DateTime  DEFAULT now()  CODEC(Delta(4), LZ4)"""


def generate_new_table_ddl(tbl, cols):
    """Generate raw_*, kafka_raw_*, mv_kafka_* DDL for a new table."""
    is_log = tbl in LOG_TABLE_NAMES
    engine = 'MergeTree()' if is_log else 'ReplacingMergeTree(_cdc_ts_ms)'

    nullable_map = {c['column']: c['nullable'] == 'YES' for c in cols}
    cols_set = set(nullable_map)

    # Partition
    partition = None
    for c in ('created_at','created_date','cdate','event_time','updated_at'):
        if c in cols_set:
            expr = 'assumeNotNull({})'.format(c) if nullable_map.get(c) else c
            partition = 'toYYYYMM({})'.format(expr)
            break

    # Order
    order_parts = []
    if 'id' in cols_set:
        order_parts.append('id')
    for c in ('created_at','created_date','cdate','event_time'):
        if c in cols_set and c not in order_parts:
            if not nullable_map.get(c):
                order_parts.append(c)
            break
    if not order_parts:
        order_parts = list(cols_set)[:1]

    col_defs = ',\n'.join('    `{}`  {}'.format(c['column'], pg_to_ch(c)) for c in cols)
    partition_clause = 'PARTITION BY {}\n'.format(partition) if partition else ''

    raw_ddl = (
        '-- New table detected: public.{tbl}\n'
        'CREATE TABLE IF NOT EXISTS pg_stage.`raw_{tbl}`\n'
        '(\n{col_defs},\n{cdc_cols}\n)\n'
        'ENGINE = {engine}\n'
        '{partition_clause}'
        'ORDER BY ({order});\n'
    ).format(
        tbl=tbl, col_defs=col_defs, cdc_cols=CDC_COLS,
        engine=engine, partition_clause=partition_clause,
        order=', '.join(order_parts)
    )

    return raw_ddl


def generate_add_column_ddl(tbl, new_cols):
    lines = ['-- New columns in public.{}'.format(tbl)]
    for c in new_cols:
        ch_type = pg_to_ch(c)
        lines.append(
            'ALTER TABLE pg_stage.`raw_{tbl}` ADD COLUMN IF NOT EXISTS `{col}` {typ};'.format(
                tbl=tbl, col=c['column'], typ=ch_type)
        )
        lines.append(
            'ALTER TABLE pg_stage.`kafka_raw_{tbl}` ADD COLUMN IF NOT EXISTS `{col}` Nullable(String);'.format(
                tbl=tbl, col=c['column'])
        )
    return '\n'.join(lines)


def generate_type_change_warnings(tbl, type_changes):
    lines = ['-- TYPE CHANGES in public.{} — review before applying:'.format(tbl)]
    for col, old_type, new_type in type_changes:
        lines.append(
            '-- Column `{col}`: {old} → {new}'.format(col=col, old=old_type, new=new_type)
        )
        lines.append(
            '-- ALTER TABLE pg_stage.`raw_{tbl}` MODIFY COLUMN `{col}` {new};  -- VERIFY compatibility first'.format(
                tbl=tbl, col=col, new=new_type)
        )
    return '\n'.join(lines)


# ── build remediation SQL ─────────────────────────────────────────────────────

def build_remediation_sql(changes, current_schema):
    ts    = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    parts = ['-- Schema Change Remediation SQL', '-- Generated: {}'.format(ts), '']

    for tbl in changes['new_tables']:
        cols = current_schema.get(tbl, [])
        parts.append(generate_new_table_ddl(tbl, cols))
        parts.append('-- Also register in Debezium publication:')
        parts.append('-- ALTER PUBLICATION vipani_analytics_pub ADD TABLE "{}";'.format(tbl))
        parts.append('')

    for tbl in changes['dropped_tables']:
        parts.append('-- TABLE DROPPED: public.{}'.format(tbl))
        parts.append('-- ACTION: Remove from Debezium publication and consider archiving:')
        parts.append('-- ALTER PUBLICATION vipani_analytics_pub DROP TABLE "{}";'.format(tbl))
        parts.append('-- DROP TABLE IF EXISTS pg_stage.`kafka_raw_{}`;'.format(tbl))
        parts.append('-- DROP VIEW IF EXISTS pg_stage.`mv_kafka_{}`;'.format(tbl))
        parts.append('')

    for tbl, new_cols in changes['new_columns'].items():
        parts.append(generate_add_column_ddl(tbl, new_cols))
        parts.append('')

    for tbl, drops in changes['dropped_columns'].items():
        parts.append('-- DROPPED COLUMNS in public.{}: {}'.format(tbl, ', '.join(drops)))
        parts.append('-- ACTION: ClickHouse will simply receive nulls for these columns — no DDL required.')
        parts.append('-- Review downstream dbt models that reference these columns.')
        parts.append('')

    for tbl, type_changes in changes['type_changes'].items():
        parts.append(generate_type_change_warnings(tbl, type_changes))
        parts.append('')

    return '\n'.join(parts)


# ── email alert ───────────────────────────────────────────────────────────────

def build_email_body(changes, remediation_sql):
    ts = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
    lines = [
        'Vipani Schema Change Alert — {}'.format(ts),
        '=' * 60,
        '',
    ]

    if changes['new_tables']:
        lines.append('NEW TABLES ({})'.format(len(changes['new_tables'])))
        for t in changes['new_tables']:
            lines.append('  + public.{}'.format(t))
        lines.append('  ACTION: Run the remediation SQL to create pg_stage.raw_{}, kafka_raw_{}, mv_kafka_{}.')
        lines.append('')

    if changes['dropped_tables']:
        lines.append('DROPPED TABLES ({})'.format(len(changes['dropped_tables'])))
        for t in changes['dropped_tables']:
            lines.append('  - public.{}'.format(t))
        lines.append('  ACTION: Remove from Debezium publication and review downstream dbt models.')
        lines.append('')

    if changes['new_columns']:
        lines.append('NEW COLUMNS')
        for tbl, cols in changes['new_columns'].items():
            names = ', '.join(c['column'] for c in cols)
            lines.append('  + public.{}: {}'.format(tbl, names))
        lines.append('  ACTION: Run ALTER TABLE statements in remediation SQL.')
        lines.append('')

    if changes['dropped_columns']:
        lines.append('DROPPED COLUMNS')
        for tbl, cols in changes['dropped_columns'].items():
            lines.append('  - public.{}: {}'.format(tbl, ', '.join(cols)))
        lines.append('  ACTION: ClickHouse tolerates missing fields (nulls). Review dbt models.')
        lines.append('')

    if changes['type_changes']:
        lines.append('TYPE CHANGES')
        for tbl, diffs in changes['type_changes'].items():
            for col, old_t, new_t in diffs:
                lines.append('  ~ public.{}.{}: {} -> {}'.format(tbl, col, old_t, new_t))
        lines.append('  ACTION: Review ALTER TABLE suggestions in remediation SQL before applying.')
        lines.append('')

    lines.append('=' * 60)
    lines.append('REMEDIATION SQL')
    lines.append('=' * 60)
    lines.append(remediation_sql)

    return '\n'.join(lines)


def send_email(subject, body):
    msg = MIMEMultipart('alternative')
    msg['Subject'] = subject
    msg['From']    = smtp_cfg['from_addr']
    msg['To']      = ', '.join(smtp_cfg['to_addrs'])
    msg.attach(MIMEText(body, 'plain'))

    with smtplib.SMTP(smtp_cfg['smtp_host'], smtp_cfg['smtp_port']) as s:
        s.ehlo()
        s.starttls()
        s.login(smtp_cfg['smtp_user'], smtp_cfg['smtp_password'])
        s.sendmail(smtp_cfg['from_addr'], smtp_cfg['to_addrs'], msg.as_string())


# ── logging ───────────────────────────────────────────────────────────────────

def log(msg):
    ts = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
    line = '[{}] {}'.format(ts, msg)
    print(line)
    with open(LOG_FILE, 'a', encoding='utf-8') as f:
        f.write(line + '\n')


# ── main ──────────────────────────────────────────────────────────────────────

def main():
    log('Schema monitor run started.')

    try:
        current_schema = fetch_pg_schema()
        log('Fetched current PG schema: {} tables.'.format(len(current_schema)))
    except Exception as e:
        log('ERROR: Could not connect to PostgreSQL: {}'.format(e))
        sys.exit(1)

    baseline_schema = load_snapshot()
    log('Loaded snapshot: {} tables.'.format(len(baseline_schema)))

    changes = diff_schemas(baseline_schema, current_schema)

    if not has_changes(changes):
        log('No schema changes detected. Done.')
        return

    # Summarise
    summary = (
        'new_tables={}, dropped_tables={}, new_columns={}, dropped_columns={}, type_changes={}'.format(
            len(changes['new_tables']),
            len(changes['dropped_tables']),
            sum(len(v) for v in changes['new_columns'].values()),
            sum(len(v) for v in changes['dropped_columns'].values()),
            sum(len(v) for v in changes['type_changes'].values()),
        )
    )
    log('Changes detected: {}'.format(summary))

    # Build remediation SQL
    remediation_sql = build_remediation_sql(changes, current_schema)
    ts_str = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H%M%S')
    sql_path = CHANGES_DIR / '{}.sql'.format(ts_str)
    with open(sql_path, 'w', encoding='utf-8') as f:
        f.write(remediation_sql)
    log('Remediation SQL written to {}'.format(sql_path))

    # Send email
    body    = build_email_body(changes, remediation_sql)
    subject = '[Vipani] Schema Change Detected — {} — {}'.format(
        summary, datetime.now(timezone.utc).strftime('%Y-%m-%d'))
    try:
        send_email(subject, body)
        log('Alert email sent to {}.'.format(smtp_cfg['to_addrs']))
    except Exception as e:
        log('ERROR: Failed to send email: {}. Check config.yaml SMTP settings.'.format(e))

    # Update snapshot so next run diffs against current state
    save_snapshot(current_schema)
    log('Snapshot updated.')
    log('Run complete.')


if __name__ == '__main__':
    main()
