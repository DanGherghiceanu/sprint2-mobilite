"""
deploy/create_secrets.py — copy MONGODB_URI and DATABASE_URL from your local .env into GCP Secret Manager,
WITHOUT the values ever appearing on screen, in the shell history or in a file.

    python deploy/create_secrets.py --project bixi-517418

Creates the secrets mobilite-mongo and mobilite-neon (or adds a new version if they already exist).
"""
from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src import config  # noqa: E402  (reads .env into the environment)

SECRETS = {"mobilite-mongo": "MONGODB_URI", "mobilite-neon": "DATABASE_URL"}


def main() -> int:
    ap = argparse.ArgumentParser(); ap.add_argument("--project", required=True)
    project = ap.parse_args().project
    gcloud = shutil.which("gcloud") or shutil.which("gcloud.cmd")
    if not gcloud:
        print("gcloud not found on PATH"); return 1
    for name, var in SECRETS.items():
        value = getattr(config, var)
        if not value:
            print(f"{var} is empty in .env — skipped"); continue
        exists = subprocess.run([gcloud, "secrets", "describe", name, "--project", project],
                                capture_output=True).returncode == 0
        cmd = ([gcloud, "secrets", "versions", "add", name] if exists else
               [gcloud, "secrets", "create", name, "--replication-policy=automatic"])
        r = subprocess.run(cmd + ["--data-file=-", "--project", project], input=value.encode(), capture_output=True)
        print(f"{name} <- {var}: {'new version added' if exists else 'created'}" if r.returncode == 0
              else f"{name}: FAILED\n{r.stderr.decode()[-500:]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
