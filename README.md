# Mobilité Montréal: BIXI + weather data pipeline (Sprint 2)

**420-977-VA · AI Development Project · Vanier College** · Student: Dan Gherghiceanu 

A monthly batch pipeline for the City of Montréal's mobility platform. It takes **BIXI trip files** (three incompatible
formats since 2014) and **hourly weather** (Open-Meteo), and runs them through
**bronze** (raw files + MongoDB manifest) → **silver** (one validated parquet schema) → **gold** (PostgreSQL marts).
It is idempotent, stops on unknown formats and failed quality gates, reports drift, and is deployed on GCP twice:
**VM + cron** and **Cloud Run Job + Cloud Scheduler**.

![architecture](docs/architecture/architecture_mobilite.png)

| Document | What it contains |
|---|---|
| [`notebooks/pipeline_walkthrough.ipynb`](notebooks/pipeline_walkthrough.ipynb) | Evidence for every layer, executed with outputs (sample data + real-data section) |
| [`docs/architecture/`](docs/architecture/) | Architecture diagram (SVG + PNG) |
| [`docs/DESIGN_DECISIONS.md`](docs/DESIGN_DECISIONS.md) | Five design decisions, each with the alternative we rejected |
| [`docs/LIMITATIONS.md`](docs/LIMITATIONS.md) | What the marts cannot say, and the data to request |
| [`docs/EXECUTIVE_SUMMARY.md`](docs/EXECUTIVE_SUMMARY.md) | One page for the mobility director |
| [`docs/deploy_evidence/`](docs/deploy_evidence/) | Scheduler config, logs of an ok run and a gated failure on both paths, screenshots, comparison table |

## Run it from a fresh clone

Needs Python 3.12 or 3.13. Atlas, Neon and GCP are optional: without credentials the same code uses
local fallbacks (`data/bronze/_mongo_fallback/*.jsonl` and `data/gold.db` SQLite).

**Windows (PowerShell)**
```powershell
git clone <repo-url>; cd <repo>
py -3.13 -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env        # fill MONGODB_URI and DATABASE_URL, or leave them empty to run locally
```
**macOS / Linux**
```bash
git clone <repo-url> && cd <repo>
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```
Then:
```bash
python -m src.apply_schema                 # create gold.* and ops.* in Neon (also done automatically by the pipeline)
python -m src.make_sample_data             # ~15 s: sample files in the three real formats, with planted defects
python -m src.run_pipeline --sample        # bronze → silver → gold → Mongo→PG landing   ("EXIT 0 — pipeline ok")
python -m src.run_pipeline --drift 2021 2023
python -m src.run_pipeline --drift 2023 2024
pytest -q                                  # 8 passed, 1 skipped (the skip needs the real files)
```
Re-run any command: the counts don't change (`python -m src.report_counts --save a`, run again, `--compare a`).
To start over: `python -m src.reset --yes` (drops the Mongo collections and the gold/ops schemas, deletes local silver and sample files; keeps real downloads).

**Real data** (needs internet, ~1 GB):
```bash
python -m src.download_bixi --seasons 2021 2023 2024
python -m src.run_pipeline --season 2021      # also fetches the season's weather from Open-Meteo
python -m src.run_pipeline --season 2023
python -m src.run_pipeline --season 2024
python -m src.run_pipeline --drift 2021 2023  # across the 2022 format break
python -m src.run_pipeline --drift 2023 2024  # inside the new format
```

### The command and its exit codes
`python -m src.run_pipeline [--sample | --season YYYY [--month MM] | --last-month] [--from-gcs] [--file PATH] [--skip-weather] [--drift REF CUR]`

| Exit | Meaning |
|---|---|
| 0 | `EXIT 0 — pipeline ok` |
| 1 | `EXIT 1 — stopped by a gate` (`SchemaDriftError`: unknown header · `QualityGateError`: pandera contract / weather arrays) **or** `EXIT 1 — unexpected error` |

Gated-failure demo: `python -m src.run_pipeline --file data/bronze/_fake/OD_2024_unknown_format.csv --skip-weather` → exit 1, gold untouched.

## Repository layout
```
src/
  config.py            paths, env (.env is read, never printed), constants (America/Toronto, Apr–Nov)
  storage.py           MongoDB Atlas or JSONL fallback · Neon PostgreSQL or SQLite fallback
  bronze.py            sha256 file manifest, Open-Meteo fetch → weather_raw as received, run log
  schema_registry.py   era detection (era_a 2014–20 / era_b 2021 / era_c 2022+), one adapter per era, SchemaDriftError
  silver.py            cleaning rules with counters, pandera gates, parquet partitions, weather tidy-up (gaps, DST)
  gold.py              marts, delete-insert by season/month
  mongo_to_pg.py       MongoDB documents → typed PostgreSQL rows, upsert with provenance (source_doc_id)
  drift.py             schema drift · KPI continuity · PSI/KS → ops.drift_report
  run_pipeline.py      the CLI the schedulers call (exit 0 / 1)
  download_bixi.py     discovers and downloads the season zips from bixi.com
  gcs_sync.py          copies bronze/ from the bucket to the job's disk (--from-gcs)
  make_sample_data.py  our replica of the three formats + weather JSON, with planted defects (answer key: docs/sample_data_truth.json)
  apply_schema.py · report_counts.py · reset.py   schema DDL, idempotency counts, full reset
sql/schema.sql         gold + ops DDL
tests/                 pytest: registry, cleaning rules, PSI, Mongo→PG landing, end to end on the sample
deploy/                create_secrets.py (Secret Manager, values never printed) · run_etl.sh (Path A cron wrapper)
Dockerfile · requirements-job.txt · .dockerignore · .gcloudignore     Path B image (no data, no secrets)
```

## Deployment (both paths, evidence in `docs/deploy_evidence/`)

| | Path A: VM + cron (no Docker) | Path B: Cloud Run Job + Scheduler |
|---|---|---|
| Steps done by hand | Create VM, set timezone, install python3-venv, copy code (tar + scp), venv + pip, fix line endings, edit crontab, test cron, stop the VM | Enable APIs, create secrets, service account + roles, one `gcloud run jobs deploy --source .`, create the Scheduler job (+ one IAM fix for Cloud Build) |
| Time to redeploy after a code change | ~1–2 min (tar, scp, untar; pip if requirements changed), no record of the deployed version | ~3–5 min (Cloud Build rebuild), one command, every image versioned |
| What runs when nothing is scheduled (cost) | The VM, 24/7: ≈ US$25/month + disk, for ~1 min of work a month. Stopped VM = cron never fires | Nothing: billed per second while the job runs (free tier at our volume) |
| Where the secrets live | Secret Manager, read at run time by `run_etl.sh` with the VM's service account; no `.env` on the VM | Secret Manager, injected as env vars by Cloud Run; not in the image, not in the upload |
| How you know a run failed | Only by reading `logs/runs.log` / `cron.log` on the VM; no alert unless added | Red "Failed" execution + exit code, Cloud Logging, alert policy possible; Scheduler shows the last result |
| What breaks if Python or a library is upgraded on the host | The venv depends on the VM's python3; an OS upgrade or an unpinned `pip install` changes the environment | Nothing until we rebuild: Python 3.12 + libraries frozen in the image, tested locally with `docker run` first |

Both: schedule `15 6 1 * *`, America/Toronto · service account `mobilite-etl` (read 2 secrets, read the bucket) ·
bronze copied from `gs://<project>-mobilite/bronze/` at start, because the Cloud Run disk is ephemeral.
Idempotency proved on both (identical gold counts after a second run). **Path B is the one we would keep.** Details: [`DEPLOYMENT_COMPARISON.md`](docs/deploy_evidence/DEPLOYMENT_COMPARISON.md).

## Personal data (Québec Law 25)
**This pipeline processes no personal information.** BIXI open data contains no rider identifier, name, card or account. A ride is
only start/end station, start/end time and (until 2021) a member flag. The weather data describes the weather, not people.

If rides carried a user id, we would change the following:
- Pseudonymise at ingestion (keyed hash, key in Secret Manager) so that bronze never stores the raw id.
- Restrict bronze access, and set a retention period with deletion.
- Publish only aggregates with a minimum cell size (no station-day with fewer than k riders).
- Complete a privacy impact assessment (PIA) before any new use.
- Make sure a single rider's trips can't be followed across stations (trajectories re-identify people even without a name).

## Data and licences
- **BIXI Montréal open data**: trip histories, © BIXI Montréal, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) (via bixi.com / Ville de Montréal open-data portal).
- **Weather**: [Open-Meteo](https://open-meteo.com/) historical weather API, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- Raw data is not committed (`data/` is in `.gitignore`). It can be re-downloaded with the commands above.

## Use of AI assistants
AI assistants were allowed for this sprint (brief, section 6). I used **Claude (Anthropic)** as a step-by-step tutor and pair programmer.
Generated or AI-modified code is marked below. I ran every step myself, and I can explain each file.

| File(s) | Origin |
|---|---|
| `src/config.py`, `storage.py`, `bronze.py`, `schema_registry.py`, `silver.py`, `gold.py`, `drift.py`, `run_pipeline.py`, `download_bixi.py`, `sql/schema.sql`, `tests/test_pipeline.py`, `Dockerfile` | Course starter package, **modified with AI assistance** (era-safe keys and dtypes, season detection, UNKNOWN re-registration, gates raising `QualityGateError`, self-healing DDL, `--file/--from-gcs/--last-month`, extra tests) |
| `src/make_sample_data.py`, `mongo_to_pg.py`, `apply_schema.py`, `reset.py`, `gcs_sync.py`, `report_counts.py`, `deploy/*`, `requirements-job.txt`, `.gcloudignore` | **AI-generated**, reviewed and run by me |
| `notebooks/pipeline_walkthrough.ipynb` | Code cells AI-assisted. Interpretations (§1.1, §2.6, §5.3) written by me |
| `docs/*.md`, architecture diagram | Drafted with AI assistance from our runs, edited by me |

## Contributions
| Member | Work |
|---|---|
| Dan Gherghiceanu | Everything (individual submission) |

## Limitations
See [`docs/LIMITATIONS.md`](docs/LIMITATIONS.md). In short: no member flag after 2021 (member share is NULL, never 0). Station keys
don't join across the 2022 format change. No bike type, no dock availability. One weather point for the island. The monthly schedule
is a demonstration, because BIXI publishes after the season.
