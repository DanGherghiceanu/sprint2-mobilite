"""
gcs_sync.py — bring the bronze files from the bucket onto the job's local disk.

A Cloud Run Job's disk is EPHEMERAL: every execution starts empty and loses everything when it ends.
So the raw files cannot live "next to the code" as they do on a laptop. They live in the bucket
(gs://<GCS_BUCKET>/<prefix>/bixi/..., /weather/..., /_fake/...) and each run copies what it needs
into data/bronze/ before processing. The bucket is the durable bronze zone; the local copy is a cache.

    python -m src.run_pipeline --from-gcs --sample        # what the Cloud Run Job runs
    python -m src.gcs_sync                                 # just download, print what was copied

Auth: on Cloud Run / Compute Engine the job's service account is used automatically (no key file).
On a laptop: `gcloud auth application-default login` once.
"""
from __future__ import annotations

import os
from pathlib import Path

from . import config


def sync_bronze_from_gcs(prefix: str | None = None, bucket_name: str | None = None) -> int:
    """Download every object under gs://bucket/<prefix>/ into data/bronze/, keeping the sub-folders.
    Skips files already present with the same size (cheap re-runs on a VM). Returns the number downloaded."""
    from google.cloud import storage            # imported here: only needed when we actually use GCS

    bucket_name = bucket_name or config.GCS_BUCKET
    prefix = (prefix or os.environ.get("GCS_PREFIX", "bronze")).strip("/")
    if not bucket_name:
        raise RuntimeError("GCS_BUCKET is not set: cannot read bronze files from the bucket")
    client = storage.Client()
    n = 0
    for blob in client.list_blobs(bucket_name, prefix=prefix + "/"):
        if blob.name.endswith("/"):
            continue
        rel = Path(blob.name[len(prefix) + 1:])            # e.g. bixi/OD_2021.csv
        dest = config.BRONZE / rel
        if dest.exists() and dest.stat().st_size == blob.size:
            continue
        dest.parent.mkdir(parents=True, exist_ok=True)
        blob.download_to_filename(dest)
        n += 1
    print(f"gcs: {n} file(s) downloaded from gs://{bucket_name}/{prefix}/ to data/bronze/")
    return n


if __name__ == "__main__":
    sync_bronze_from_gcs()
