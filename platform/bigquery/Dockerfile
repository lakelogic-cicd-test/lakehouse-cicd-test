# One image runs every job in this project (runtime/run.py). Built by deploy/deploy.py with
# Cloud Build from the repository root, so the contracts travel with the code that runs them.
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY platform/bigquery/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY contracts /app/contracts
COPY platform/bigquery /app/platform/bigquery
WORKDIR /app/platform/bigquery
ENTRYPOINT ["python", "-m", "runtime.run"]
