"""This project's settings and Spark session on AWS Glue, read from ``deploy/project.json``.

ONE file holds every value a run needs (account region, bucket, Glue job, the LakeLogic version):
deploy.py and every job run read it, so a value is changed in one place.

On Glue the job's script is ``run.py`` on S3; it first unpacks this project's bundle (the
contracts and this runtime) into ``REPO`` (``/tmp/lakelogic``), which deploy.py uploads.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict

#: Where run.py unpacks the bundle on the Glue worker; locally, the repository root.
REPO = Path(os.getenv("LAKELOGIC_REPO") or Path(__file__).resolve().parents[3])
PLATFORM = REPO / "platform" / "glue"
CONTRACTS = REPO / "contracts"
#: The Spark catalog every table is named under (Iceberg on S3, registered in the Glue Data Catalog).
CATALOG = "glue"


def settings(environment: str = "") -> Dict[str, Any]:
    """``deploy/project.json`` for one environment (``LAKELOGIC_ENV``, else the first)."""
    cfg = json.loads((PLATFORM / "deploy" / "project.json").read_text(encoding="utf-8"))
    env = environment or os.getenv("LAKELOGIC_ENV") or cfg["environment"]
    out = {**cfg, **(cfg.get("environments") or {}).get(env, {})}
    out["environment"] = env
    return out


def spark_session(cfg: Dict[str, Any]):
    """The job's SparkSession. The Iceberg extensions and the ``glue`` catalog are set on the job
    itself (deploy.py ``--conf``): Glue requires them when Spark starts."""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName(f"lakelogic-{cfg['project_name']}").getOrCreate()
    # Spark 3.5 (Dataproc 2.3, Glue 5.0) infers constraints from every filter; a table with many
    # nullable rules ("x IS NULL OR x >= 0") makes that blow up exponentially and the driver ran
    # out of heap on 400 rows (seen live 2026-11-29). The standard mitigation: switch it off.
    spark.conf.set("spark.sql.constraintPropagation.enabled", "false")
    return spark
