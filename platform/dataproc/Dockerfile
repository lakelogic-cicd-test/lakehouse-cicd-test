# The image every Dataproc Serverless batch of this project runs in (deploy/deploy.py builds it).
#
# Dataproc brings Spark, Java and Apache Iceberg (runtime 2.3: Spark 3.5, Scala 2.13, Iceberg
# bundled); this image adds the Python side: LakeLogic, the contracts and the runtime. Dataproc
# requires a `spark` user with uid 1099 and `procps` / `tini` in a custom image.
FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends procps tini \
 && rm -rf /var/lib/apt/lists/*
ENV PYSPARK_PYTHON=/usr/local/bin/python3

# LakeLogic, exactly as deploy/project.json says (`lakelogic` there: a version or a wheel URL).
ARG LAKELOGIC_SPEC
COPY platform/dataproc/requirements.txt /tmp/requirements.txt
# A wheel from Cloud Storage (lakelogic_wheel: gs://...) is copied here by deploy.py first.
COPY platform/dataproc/wheels /tmp/wheels
RUN test -n "$LAKELOGIC_SPEC" \
 && pip install --no-cache-dir "$LAKELOGIC_SPEC" -r /tmp/requirements.txt \
 && (pip uninstall -y pyspark || true)

COPY contracts /opt/lakelogic/contracts
COPY platform/dataproc /opt/lakelogic/platform/dataproc
RUN groupadd -g 1099 spark && useradd -u 1099 -g 1099 -d /home/spark -m spark
USER spark
