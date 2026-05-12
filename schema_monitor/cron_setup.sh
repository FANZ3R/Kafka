#!/bin/bash
# Run schema_monitor.py on a schedule using system cron.
# Deploy this file to the same server where PostgreSQL is reachable.
#
# Usage:
#   chmod +x cron_setup.sh
#   ./cron_setup.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON="$(which python3)"
MONITOR="${SCRIPT_DIR}/schema_monitor.py"
LOG="${SCRIPT_DIR}/cron.log"

echo "Installing cron job: run schema_monitor.py every hour"
echo "  Script : ${MONITOR}"
echo "  Python : ${PYTHON}"
echo "  Cron log: ${LOG}"
echo ""

# Install pip deps if not already installed
cd "${SCRIPT_DIR}"
"${PYTHON}" -m pip install -q -r requirements.txt

# Write cron entry: run at minute 0 of every hour
CRON_CMD="0 * * * * ${PYTHON} ${MONITOR} >> ${LOG} 2>&1"

# Add to crontab without duplicating
( crontab -l 2>/dev/null | grep -v schema_monitor; echo "${CRON_CMD}" ) | crontab -

echo "Cron job installed:"
crontab -l | grep schema_monitor

echo ""
echo "To run immediately:  python3 ${MONITOR}"
echo "To remove:           crontab -e  (delete the schema_monitor line)"
