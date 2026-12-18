# Deployment: Path A (VM + cron) vs Path B (Cloud Run Job + Scheduler)

Filled in from our own runs on 15 and 17 Dec 2026. Project `bixi-517418`, region `northamerica-northeast1` (Montréal).
Both paths run **the same code** (`python -m src.run_pipeline`), read bronze from the **same bucket**
(`gs://bixi-517418-mobilite/bronze/`, `--from-gcs`), use the **same secrets** (Secret Manager `mobilite-mongo`, `mobilite-neon`)
and the **same service account** (`mobilite-etl`, which can only read those two secrets and read the bucket). They write to the same Atlas and Neon.

## The single command and its exit codes

| | Command | Exit code |
|---|---|---|
| Normal run | `python -m src.run_pipeline --from-gcs --sample` (monthly with real data: `--from-gcs --last-month`) | **0**: `EXIT 0 — pipeline ok` |
| Gated run | `… --from-gcs --file data/bronze/_fake/OD_2024_unknown_format.csv --skip-weather` | **1**: `SchemaDriftError` → `EXIT 1 — stopped by a gate`, gold untouched |
| Crash | any unexpected exception | **1**: `EXIT 1 — unexpected error` + traceback |

## Evidence collected

| Check | Path A (VM + cron) | Path B (Cloud Run Job + Scheduler) |
|---|---|---|
| Successful run | manual 09:52 EST, `exit=0`, 60.5 s | executions `7lmxq`, `dxhgz`, `jqqmx`: completed, ~51–79 s |
| Run started by the scheduler, not by me | **cron** at 10:10 → `10:11:10 EST exit=0` in `logs/runs.log` | **Cloud Scheduler** → execution `98b9z`, "run by `mobilite-etl@…`", exit code 0 |
| Gated failure | 09:54 EST, `exit=1`, `SchemaDriftError … UNKNOWN` | execution `psckt`/`xbm4w`: **Failed**, exit code 1, same message in Cloud Logging |
| Idempotency (`src/report_counts --compare`) | all gold tables, `ops.schema_registry`, SUM(rides) = 213,577 identical | identical |
| Schedule | crontab `15 6 1 * *`, VM clock `America/Toronto` | Scheduler `15 6 1 * *`, time zone `America/Toronto`, next run 1 Jan 2027 06:15 |

`ops.dq_results` grows by 37 rows per run on both paths. That's expected: it's an audit log (one quality record per file per run), not a mart.

## Comparison table (deploy_guide.md)

| | Path A (VM + cron) | Path B (Cloud Run Job + Scheduler) |
|---|---|---|
| **Steps done by hand** | Create the VM; set its timezone; install `python3-venv`; copy the code (tar + `gcloud compute scp`, PuTTY key prompt); create the venv and `pip install`; fix Windows line endings on the script; edit the crontab in nano; test cron with a temporary `*/10` line; remember to stop the VM. | Enable 5 APIs; create the secrets (script); create the service account + 3 role bindings; **one** `gcloud run jobs deploy --source .`; create the Scheduler job. One-time fix: grant `roles/run.builder` to the compute default account so Cloud Build could read the uploaded source. |
| **Time to redeploy after a code change** | ~1–2 min: tar → scp → untar (+ `pip install` if requirements changed). Easy to forget a file, nothing records which version is deployed. | ~3–5 min: the same `gcloud run jobs deploy --source .` rebuilds the image in Cloud Build. Slower, but one command, and every image is versioned in Artifact Registry (rollback = deploy the previous image). |
| **What runs when nothing is scheduled (and what it costs)** | The whole VM, 24/7, for a job that runs ~1 min a month: e2-medium ≈ US$25/month + 20 GB disk (the disk is billed even when the VM is stopped). Stopping the VM saves money **but then cron never fires**. | Nothing. Cloud Run bills per second only while the job runs (~1 min/month, inside the free tier). Scheduler: 3 jobs free per billing account. Small cost for image storage in Artifact Registry. |
| **Where the secrets live** | Secret Manager. `deploy/run_etl.sh` reads them at run time with the VM's service account; they only exist in the process environment while it runs. No `.env` on the VM. (A plain `.env` with `chmod 600` would also work, but then the secret sits on a disk.) | Secret Manager, injected by Cloud Run as environment variables (`--set-secrets`). Not in the image (`.dockerignore`), not in the upload (`.gcloudignore`), not in the code. |
| **How you know a run failed** | Only if you look: `logs/runs.log` (`exit=1`) and `logs/cron.log` on the VM. No alert unless we add one (e.g. Ops Agent + log-based alert). If the VM is stopped or cron is broken, there is **no** record at all. | Execution marked **Failed** (red) in the console, exit code shown, logs in Cloud Logging; an alert policy on `run.googleapis.com/job/completed_execution_count` with `result=failed` can email us. Scheduler also shows the last result. |
| **What breaks if Python or a library is upgraded on the host** | Everything can: an `apt upgrade` or Ubuntu release can change `python3` (the venv points to it), and `pip install` without pinned versions installs whatever is newest on the next redeploy. The VM drifts over time. | Nothing on a "host" we manage: Python 3.12 and the libraries are frozen inside the image. An upgrade only happens when we rebuild, and we test it locally first (`docker run`, step 8.2). |

## Which one we would keep

**Path B.** It costs nothing between runs, its secrets are managed for us, a failed run is visible without logging into a server, and the
environment is frozen in the image (the same image we tested on the laptop). Path A was easier to understand and to debug (SSH in, run
the script, read the log), and redeploys faster, but it needs a server that is always on and someone to look after it.
