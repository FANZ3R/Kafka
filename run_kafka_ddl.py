"""
run_kafka_ddl.py — Apply clickhouse_kafka_layer.sql to ClickHouse.

Usage:
    python run_kafka_ddl.py --broker 127.0.0.1:29092
    python run_kafka_ddl.py --broker kafka.internal:9092 --dry-run

The broker address is substituted for {KAFKA_BROKER_LIST} in the DDL file.
Use the address that ClickHouse can reach Kafka on (external listener port 29092
if ClickHouse is outside the Docker network, or kafka:9092 if inside).
"""

import re
import sys
import io
import argparse
import requests

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')

DDL_FILE = r'C:\Users\abhik\Documents\Claude\Projects\Vipani Data Engineering\clickhouse_kafka_layer.sql'
CH_URL   = 'http://34.136.105.102:8123/'
CH_AUTH  = ('default', 'HrV^:?Le69\\[I2>~')
TARGET_DB = 'pg_stage'

# ── args ──────────────────────────────────────────────────────────────────────

parser = argparse.ArgumentParser()
parser.add_argument('--broker', required=True,
                    help='Kafka broker address reachable by ClickHouse, e.g. 127.0.0.1:29092')
parser.add_argument('--dry-run', action='store_true',
                    help='Print statements without executing')
args = parser.parse_args()

# ── helpers ───────────────────────────────────────────────────────────────────

def ch_exec(sql, db=None):
    params = {}
    if db:
        params['database'] = db
    r = requests.post(CH_URL, data=sql.encode('utf-8'), auth=CH_AUTH, params=params)
    return r.status_code == 200, r.text.strip()

# ── read & patch DDL ──────────────────────────────────────────────────────────

with open(DDL_FILE, 'r', encoding='utf-8') as f:
    content = f.read()

content = content.replace('{KAFKA_BROKER_LIST}', args.broker)

# ── parse statements ──────────────────────────────────────────────────────────
# Three statement types:
#   1. CREATE DATABASE IF NOT EXISTS pg_stage;
#   2. CREATE TABLE IF NOT EXISTS pg_stage.`kafka_raw_*` (...) ENGINE = Kafka SETTINGS ...;
#   3. CREATE MATERIALIZED VIEW IF NOT EXISTS pg_stage.`mv_kafka_*` ... FROM ...;

db_re  = re.compile(r'(CREATE DATABASE IF NOT EXISTS \S+;)')
tbl_re = re.compile(
    r'(CREATE TABLE IF NOT EXISTS\s+.*?kafka_num_consumers\s*=\s*\d+\s*;)',
    re.DOTALL
)
mv_re  = re.compile(
    r'(CREATE MATERIALIZED VIEW IF NOT EXISTS\s+.*?FROM\s+pg_stage\.`kafka_raw_[^`]+`\s*;)',
    re.DOTALL
)

db_stmts  = db_re.findall(content)
tbl_stmts = tbl_re.findall(content)
mv_stmts  = mv_re.findall(content)

# Interleave: for each table create both Kafka table then its MV
all_stmts = db_stmts + tbl_stmts + mv_stmts

print('Statements to execute: {} ({} DB, {} Kafka tables, {} MVs)'.format(
    len(all_stmts), len(db_stmts), len(tbl_stmts), len(mv_stmts)))
print('Broker: {}'.format(args.broker))
print('Dry run: {}'.format(args.dry_run))
print('')

if args.dry_run:
    for stmt in all_stmts:
        print(stmt[:200])
        print('---')
    sys.exit(0)

# ── execute ───────────────────────────────────────────────────────────────────

ok_count  = 0
err_count = 0
errors    = []

for i, stmt in enumerate(all_stmts, 1):
    name_match = re.search(r'`([^`]+)`|EXISTS\s+(\S+);', stmt)
    label = (name_match.group(1) or name_match.group(2)) if name_match else 'unknown'

    success, msg = ch_exec(stmt)
    if success:
        ok_count += 1
        status = 'OK '
    else:
        err_count += 1
        errors.append((label, msg[:400]))
        status = 'ERR'

    print('[{:>4}/{}]  {}  {}'.format(i, len(all_stmts), status, label))

print('\n' + '=' * 60)
print('Done.  {} OK   {} errors'.format(ok_count, err_count))

if errors:
    print('\nErrors:')
    for name, msg in errors:
        print('  [{}]'.format(name))
        print('    {}'.format(msg[:300]))
