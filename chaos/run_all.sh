#!/usr/bin/env bash
# Run all five chaos scenarios sequentially and print a consolidated summary.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE/.."

for script in \
  01_connect_crash.sh \
  02_schema_evolution_duplicates.sh \
  03_poison_pills_quarantine.sh \
  04_gdpr_erasure.sh \
  05_replay_idempotency.sh; do
  echo "============================================================"
  echo "Running chaos/$script"
  echo "============================================================"
  bash "$HERE/$script"
done

echo "============================================================"
echo "All chaos scenarios completed. Evidence files:"
ls -1 docs/evidence/chaos-0*.json
