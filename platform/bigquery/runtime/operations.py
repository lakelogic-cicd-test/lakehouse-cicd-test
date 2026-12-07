"""Operational jobs on BigQuery: setup, maintenance, erasure, service levels, retention.

The BigQuery form of the jobs every LakeLogic project ships (``platform_project_layout``):

* ``setup``       admin: one dataset per domain, in the project's location. Safe to re-run.
* ``maintenance`` admin: BigQuery manages storage itself (no OPTIMIZE / VACUUM), so this
  reports each governed table's rows and bytes, so the step exists and says what it measured.
* ``erasure``     privacy: find (dry run) or nullify a data subject's personal data.
* ``slo``         monitor: service levels. Needs LakeLogic's BigQuery service-level checks,
  which are not released yet; until then the job says so and fails, rather than passing.
* ``retention``   privacy: the same, for the retention check.
"""
from __future__ import annotations

import datetime
from pathlib import Path
from typing import Any, Dict, List

#: Raised by the two jobs whose checks LakeLogic cannot yet run on BigQuery. Failing (not
#: passing) is deliberate: a scheduled check that reports nothing must not read as a pass.
NOT_YET = (
    "{job} is not available on BigQuery yet: LakeLogic's service-level checks do not query "
    "BigQuery in this release. Nothing was measured, so nothing passed."
)


def _registry(sys_yaml: str, environment: str):
    from lakelogic.core.registry import DomainRegistry

    return DomainRegistry.from_yaml(str(sys_yaml), environment=environment, storage_mode="catalog")


def domains(contracts_root: Path) -> List[str]:
    """Every domain in the contract tree (a folder with a ``_domain.yaml``)."""
    return sorted(p.parent.name for p in Path(contracts_root).glob("*/_domain.yaml"))


def setup(client, project: str, location: str, contracts_root: Path, log=print) -> Dict[str, Any]:
    """Create one dataset per domain. Existing datasets are left as they are."""
    from google.cloud import bigquery

    made = []
    for domain in domains(contracts_root):
        ds = bigquery.Dataset(f"{project}.{domain}")
        ds.location = location or None
        client.create_dataset(ds, exists_ok=True)
        made.append(domain)
        log(f"  dataset {project}.{domain} ready")
    return {"datasets": made}


def _tables(registry) -> List[str]:
    out = []
    for c in registry.get_active_contracts():
        info = (c.contract_dict or {}).get("info") or {}
        table = str(info.get("table_name") or "").strip()
        if table:
            out.append(table)
    return out


def maintenance(client, project: str, sys_yaml: str, *, environment: str = "dev", log=print) -> Dict[str, Any]:
    """Each governed table's row count and bytes. BigQuery manages storage itself."""
    registry = _registry(sys_yaml, environment)
    out = []
    for table in _tables(registry):
        fqn = f"{project}.{registry.domain}.{table}"
        try:
            t = client.get_table(fqn)
            out.append({"table": fqn, "rows": t.num_rows, "bytes": t.num_bytes})
            log(f"  {fqn:<60} {t.num_rows} rows, {t.num_bytes} bytes")
        except Exception:  # noqa: BLE001 - a table not created yet is reported, not an error
            out.append({"table": fqn, "rows": None, "bytes": None})
            log(f"  {fqn:<60} not created")
    return {"tables": out}


def erasure(client, project: str, sys_yaml: str, *, subject_column: str, subject_ids: List[str],
            environment: str = "dev", strategy: str = "nullify", dry_run: bool = True,
            confirm: str = "", case_ref: str = "", log=print) -> Dict[str, Any]:
    """Find a data subject's rows in every table with ``subject_column``. With ``dry_run=False``
    AND ``confirm == "ERASE"`` AND a ``case_ref``, set the contract's other PII columns to NULL in
    those rows. Only ``nullify`` is implemented here; another strategy is refused, not guessed."""
    from google.cloud import bigquery

    if not subject_column or not subject_ids:
        raise ValueError("erasure needs subject_column and at least one subject id")
    execute = (not dry_run) and confirm == "ERASE" and bool(case_ref.strip())
    if not dry_run and not execute:
        raise ValueError("erasing needs dry_run=false AND confirm=ERASE AND a case_ref")
    if execute and strategy != "nullify":
        raise ValueError(f"strategy {strategy!r} is not implemented on BigQuery; use nullify")
    registry = _registry(sys_yaml, environment)
    params = bigquery.QueryJobConfig(query_parameters=[bigquery.ArrayQueryParameter("ids", "STRING", subject_ids)])
    out = []
    for c in registry.get_active_contracts():
        info = (c.contract_dict or {}).get("info") or {}
        table = str(info.get("table_name") or "").strip()
        fields = ((c.contract_dict or {}).get("model") or {}).get("fields") or []
        if not table or subject_column.lower() not in {str(f.get("name", "")).lower() for f in fields}:
            continue
        fqn = f"`{project}.{registry.domain}.{table}`"
        try:
            n = list(client.query(
                f"SELECT COUNT(*) AS n FROM {fqn} WHERE CAST(`{subject_column}` AS STRING) IN UNNEST(@ids)",
                job_config=params).result())[0]["n"]
        except Exception:  # noqa: BLE001 - a table not created yet holds nobody
            continue
        pii = [str(f["name"]) for f in fields
               if f.get("pii") and str(f.get("name")).lower() != subject_column.lower()]
        if execute and n and pii:
            sets = ", ".join(f"`{p}` = NULL" for p in pii)
            client.query(
                f"UPDATE {fqn} SET {sets} WHERE CAST(`{subject_column}` AS STRING) IN UNNEST(@ids)",
                job_config=params).result()
        out.append({"table": fqn.strip("`"), "rows": n, "pii_columns": pii,
                    "status": "erased" if execute and n and pii else ("would_erase" if n else "no_match")})
        log(f"  {fqn.strip('`'):<60} rows={n} {'ERASED' if execute and n and pii else 'dry run'}")
    return {"tables": out, "executed": execute, "case_ref": case_ref or None,
            "at": datetime.datetime.now(datetime.timezone.utc).isoformat()}


def slo_checks(*_a, **_k) -> Dict[str, Any]:
    raise RuntimeError(NOT_YET.format(job="The service-level check"))


def retention_check(*_a, **_k) -> Dict[str, Any]:
    raise RuntimeError(NOT_YET.format(job="The retention check"))
