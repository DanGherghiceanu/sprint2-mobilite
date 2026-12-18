# Path B — container for Cloud Run Jobs. One execution = one run of the pipeline, then the container exits.
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
# 1. dependencies first: this layer is cached and only rebuilt when requirements-job.txt changes
COPY requirements-job.txt .
RUN pip install --no-cache-dir -r requirements-job.txt
# 2. then the code
COPY src ./src
COPY sql ./sql
# NOT copied (see .dockerignore): .env, data/, notebooks, tests. The image holds NO secret and NO data:
#   - secrets (MONGODB_URI, DATABASE_URL) arrive as environment variables from Secret Manager at run time
#   - bronze files are copied from the bucket at run time (--from-gcs), onto the ephemeral disk
RUN useradd --create-home runner && mkdir -p data && chown -R runner /app
USER runner
ENTRYPOINT ["python", "-m", "src.run_pipeline"]
CMD ["--from-gcs", "--sample"]
