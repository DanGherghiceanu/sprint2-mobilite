#!/usr/bin/env bash
# deploy/run_etl.sh — Path A wrapper that cron calls on the VM.
#
#   ./deploy/run_etl.sh                          # default: --from-gcs --sample
#   ./deploy/run_etl.sh --from-gcs --last-month  # what a real monthly schedule would run
#   ./deploy/run_etl.sh --from-gcs --file data/bronze/_fake/OD_2024_unknown_format.csv --skip-weather
#
# Secrets: NOT in a file on the VM. They are read from Secret Manager at run time, using the VM's
# service account (mobilite-etl), and only live in this process's environment while it runs.
set -uo pipefail
cd "$(dirname "$0")/.."                          # project root (~/mobilite)
mkdir -p logs

export MONGODB_URI="$(gcloud secrets versions access latest --secret mobilite-mongo)"
export DATABASE_URL="$(gcloud secrets versions access latest --secret mobilite-neon)"
export GCS_BUCKET="bixi-517418-mobilite" GCS_PREFIX="bronze" PYTHONUNBUFFERED=1

ARGS=("$@"); [ ${#ARGS[@]} -eq 0 ] && ARGS=(--from-gcs --sample)

echo "===== $(date '+%F %T %Z') start: ${ARGS[*]}"
.venv/bin/python -m src.run_pipeline "${ARGS[@]}"
code=$?
echo "===== $(date '+%F %T %Z') end: exit $code"
echo "$(date '+%F %T %Z') exit=$code args=${ARGS[*]}" >> logs/runs.log   # one line per run: the cron history
exit $code
