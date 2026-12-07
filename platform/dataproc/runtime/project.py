"""This project's settings and Spark session, read from ``deploy/project.json``.

ONE file holds every value a run needs (project, region, Iceberg catalogs, warehouse, the
LakeLogic version): the image build, ``deploy.py`` and every Dataproc batch read it, so a value
is changed in one place (owner, 2026-11-29: centralise the LakeLogic pin).
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict, List

#: ``platform/dataproc/runtime/project.py`` -> the repository root (contracts/ beside platform/).
REPO = Path(__file__).resolve().parents[3]
PLATFORM = REPO / "platform" / "dataproc"
CONTRACTS = REPO / "contracts"


def settings(environment: str = "") -> Dict[str, Any]:
    """``deploy/project.json`` for one environment (``LAKELOGIC_ENV``, else the first)."""
    cfg = json.loads((PLATFORM / "deploy" / "project.json").read_text(encoding="utf-8"))
    env = environment or os.getenv("LAKELOGIC_ENV") or cfg["environment"]
    out = {**cfg, **(cfg.get("environments") or {}).get(env, {})}
    out["environment"] = env
    return out


def domains() -> List[str]:
    return sorted(p.name for p in CONTRACTS.iterdir() if (p / "_domain.yaml").exists() or any(p.glob("*/_system.yaml")))


def catalog_for(cfg: Dict[str, Any], domain: str) -> str:
    """The Spark catalog a domain's tables live in."""
    return f"{cfg['iceberg_catalog']}_{domain}" if cfg.get("catalog_layout") == "per_domain" else cfg["iceberg_catalog"]


def spark_session(cfg: Dict[str, Any]):
    """The batch's SparkSession with this project's Iceberg catalogs.

    The Iceberg SQL extensions are set on the batch itself (``deploy.py`` / the workflows), since
    they must be present when Spark starts. The catalogs are plain SQL settings, set here."""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName(f"lakelogic-{cfg['project_name']}").getOrCreate()
    # Spark 3.5 (Dataproc 2.3, Glue 5.0) infers constraints from every filter; a table with many
    # nullable rules ("x IS NULL OR x >= 0") makes that blow up exponentially and the driver ran
    # out of heap on 400 rows (seen live 2026-11-29). The standard mitigation: switch it off.
    spark.conf.set("spark.sql.constraintPropagation.enabled", "false")
    warehouse = cfg["iceberg_warehouse"].rstrip("/")
    per_domain = cfg.get("catalog_layout") == "per_domain"
    for name, domain in {catalog_for(cfg, d): d for d in domains()}.items():
        prefix = f"spark.sql.catalog.{name}"
        spark.conf.set(prefix, "org.apache.iceberg.spark.SparkCatalog")
        spark.conf.set(f"{prefix}.type", "hadoop")
        # A catalog per domain keeps each domain's tables under its own folder.
        spark.conf.set(f"{prefix}.warehouse", f"{warehouse}/{domain}" if per_domain else warehouse)
    return spark
