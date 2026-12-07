"""Shared LakeLogic-on-BigQuery lakehouse runtime.

Every job in this project runs a system through here, so each layer is processed one way:

* **Bronze** reads its landing files from Cloud Storage. They are copied into the container and
  read with LakeLogic's ``polars`` engine (CSV, JSON, Parquet and documents alike), then written
  to BigQuery. Bronze is a load: it casts to text and checks rows, which needs no warehouse.
* **Silver and Gold** read BigQuery tables and run as BigQuery SQL through the ``bigquery``
  engine (casts, rules, joins, aggregates, SCD2).

The engine computes but does not write BigQuery tables, so this module writes them: good rows to
``<project>.<domain>.<table>`` and rejected rows beside them as ``quarantine_<table>``. Each
contract's run is recorded in the domain's ``lakelogic_run_log`` by LakeLogic's own run-log
writer, so a row means the same thing as on Databricks, Fabric or Snowflake.

Layers run in order (bronze -> silver -> gold): silver reads the tables bronze just wrote.
"""
from __future__ import annotations

import fnmatch
import os
import tempfile
from datetime import datetime, timezone


def bq_client(project: str, location: str):
    from google.cloud import bigquery

    return bigquery.Client(project=project, location=location or None)


# ── reading landing files from Cloud Storage ──────────────────────────────────────────────────
def _split_gcs(path: str):
    """``gs://bucket/a/b/**/*.csv`` -> (bucket, ``a/b``, ``**/*.csv``). The tail is the part from
    the first wildcard on; a plain folder has none."""
    rest = str(path)[len("gs://"):]
    bucket, _, key = rest.partition("/")
    if "*" in key:
        head, _, _ = key.partition("*")
        prefix = head.rsplit("/", 1)[0] if "/" in head else ""
        tail = key[len(prefix):].lstrip("/")
    else:
        prefix, tail = key.rstrip("/"), ""
    return bucket, prefix, tail


def landing_to_local(path: str) -> str:
    """Copy a landing folder from Cloud Storage into a temp dir; return the local path (with the
    same wildcard tail) for the polars engine to read."""
    from google.cloud import storage

    bucket_name, prefix, tail = _split_gcs(path)
    local = tempfile.mkdtemp(prefix="ll_landing_")
    client = storage.Client()
    copied = 0
    for blob in client.list_blobs(bucket_name, prefix=f"{prefix}/" if prefix else None):
        if blob.name.endswith("/"):
            continue
        rel = blob.name[len(prefix):].lstrip("/") if prefix else blob.name
        if tail and not fnmatch.fnmatch(rel, tail) and not fnmatch.fnmatch(rel, tail.replace("**/", "")):
            continue
        dest = os.path.join(local, *rel.split("/"))
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        blob.download_to_filename(dest)
        copied += 1
    if not copied:
        raise FileNotFoundError(f"no landing files under {path}")
    return os.path.join(local, tail).replace("\\", "/") if tail else local.replace("\\", "/")


# ── writing a frame to BigQuery ──────────────────────────────────────────────────────────────
#: Contract field types stored as their own BigQuery type (everything else follows the frame).
_DECLARED = {"date": "DATE", "timestamp": "TIMESTAMP", "datetime": "TIMESTAMP"}


def _typed_as_declared(df, cd):
    """Silver and gold columns stored as the type the contract declares.

    The engine hands dates back as text or nanosecond timestamps, so a `date` field landed as
    STRING ("2021-04-09 00:00:00.000000000") and the next layer's `CAST(... AS DATE)` read NULL:
    every gold row failed `date IS NOT NULL` (seen live on GCP). Returns the column -> type map
    the schema uses. Bronze is not passed here: it keeps its text on purpose.
    """
    import pandas as pd

    declared = {}
    for field in ((cd.get("model") or {}).get("fields") or []):
        name, kind = field.get("name"), str(field.get("type") or "").lower()
        if name in df.columns and kind in _DECLARED:
            if _DECLARED[kind] == "DATE":
                df[name] = pd.to_datetime(df[name], errors="coerce", format="mixed").dt.date
            else:
                df[name] = pd.to_datetime(df[name], errors="coerce", utc=True, format="mixed")
            declared[name] = _DECLARED[kind]
    return declared


def _bq_schema(df, declared=None):
    """An explicit schema from the frame's dtypes (and ``declared`` types). Bronze is all text,
    and a column can be entirely NULL, which BigQuery's schema autodetection cannot type."""
    import pandas as pd
    from google.cloud import bigquery

    fields = []
    for col in df.columns:
        dt = df[col].dtype
        if declared and col in declared:
            bq = declared[col]
        elif pd.api.types.is_bool_dtype(dt):
            bq = "BOOL"
        elif pd.api.types.is_integer_dtype(dt):
            bq = "INT64"
        elif pd.api.types.is_float_dtype(dt):
            bq = "FLOAT64"
        elif pd.api.types.is_datetime64_any_dtype(dt):
            bq = "TIMESTAMP"
        else:
            bq = "STRING"
        fields.append(bigquery.SchemaField(str(col), bq))
    return fields


def _text_columns_as_text(df, declared=None):
    """Every value of a text (object) column as a string. A column mixing types (``True`` beside
    ``"yes"``) made pyarrow refuse the whole load ("Error converting Pandas column with name:
    bounced", seen live on GCP); it lands as STRING anyway."""
    import pandas as pd

    for col in df.columns:
        if (declared and col in declared) or df[col].dtype != object:
            continue
        df[col] = df[col].map(lambda v: None if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v))
    return df


def _dedup_columns(df):
    """BigQuery column names are case-insensitive, so a declared ``_LAKELOGIC_PROCESSED_AT`` and
    the engine's ``_lakelogic_processed_at`` collide. Keep, per case-folded name, the column with
    the most values."""
    if df is None or not len(df.columns):
        return df
    best = {}
    for i in range(len(df.columns)):
        low = str(df.columns[i]).lower()
        nn = int(df.iloc[:, i].notna().sum())
        if low not in best or nn > best[low][1]:
            best[low] = (i, nn)
    keep = sorted(pos for pos, _ in best.values())
    return df.iloc[:, keep] if len(keep) != len(df.columns) else df


def _stringify_complex(df):
    """List and dict cells (the quarantine's ``_lakelogic_errors``) as JSON text: a BigQuery
    column cannot hold a Python list."""
    import json

    import pandas as pd

    def enc(v):
        if isinstance(v, (list, tuple)):
            return json.dumps(list(v), default=str)
        if isinstance(v, dict):
            return json.dumps(v, default=str)
        if hasattr(v, "tolist"):
            return json.dumps(v.tolist(), default=str)
        return v

    for col in df.columns:
        if df[col].dtype == object and df[col].map(
            lambda v: isinstance(v, (list, tuple, dict)) or hasattr(v, "tolist")
        ).any():
            df[col] = df[col].map(
                lambda v: None if v is None or (not isinstance(v, (list, tuple, dict)) and not hasattr(v, "tolist") and pd.isna(v)) else enc(v)
            )
    return df


def write_table(client, df, table_fqn: str, cd=None) -> None:
    """Replace ``table_fqn`` with ``df`` (a load job, WRITE_TRUNCATE). With ``cd`` (a silver or
    gold contract), declared date and timestamp fields keep their type."""
    from google.cloud import bigquery

    df = _stringify_complex(_dedup_columns(df))
    declared = _typed_as_declared(df, cd) if cd else None
    df = _text_columns_as_text(df, declared)
    job = client.load_table_from_dataframe(
        df, table_fqn,
        job_config=bigquery.LoadJobConfig(
            schema=_bq_schema(df, declared), write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        ),
    )
    job.result()


# ── the parts the engine's write path would do on Spark ──────────────────────────────────────
def _apply_scd2_first_load(df, cd):
    """SCD2 dating is applied by the engine's write path, which a BigQuery table target skips,
    so effective_from/to/is_current arrive empty. On a first load every row is current."""
    if df is None or not len(df):
        return df
    write = cd.get("materialization", cd.get("write", {})) or {}
    if str(write.get("strategy", "")).lower() != "scd2":
        return df
    import hashlib

    import pandas as pd

    s = write.get("scd2", {}) or {}
    ef = (s.get("effective_from_field") or "effective_from").upper()
    et = (s.get("effective_to_field") or "effective_to").upper()
    cf = (s.get("current_flag_field") or "is_current").upper()
    sk = (s.get("surrogate_key") or "").upper()
    cols = {c.upper(): c for c in df.columns}
    if ef in cols:
        df[cols[ef]] = pd.Timestamp.now()
    if et in cols:
        # Open end. Within pandas' datetime range, so it stays a TIMESTAMP.
        df[cols[et]] = pd.Timestamp("2260-01-01")
    if cf in cols:
        df[cols[cf]] = True
    if sk and sk in cols:
        biz = [c for c in df.columns if c.upper() not in {ef, et, cf, sk} and not str(c).startswith("_")]

        def _key(row):
            text = "|".join("" if pd.isna(v) else str(v) for v in row)
            return hashlib.md5(text.encode()).hexdigest()

        df[cols[sk]] = df[biz].apply(_key, axis=1)
    return df


def _stamp_load_time(df):
    """Every written row carries ``_lakelogic_processed_at``, as the Spark write path stamps it.
    Silver deduplicates on it, so a bronze table without it fails silver."""
    from lakelogic.core.constants import META_PROCESSED_AT

    if df is None or not len(df):
        return df
    if META_PROCESSED_AT.lower() not in {str(c).lower() for c in df.columns}:
        df[META_PROCESSED_AT] = datetime.now(timezone.utc)
    return df


def _log_run(proc, error, log=print, good=0, quarantined=0):
    """One run-log row per contract, through LakeLogic's own writer (backend ``bigquery``). A log
    that cannot be written never fails the run."""
    report = getattr(proc, "last_report", None) if proc is not None else None
    if not report:
        return
    try:
        from lakelogic.core.run_log import capture_failure, write_run_log

        if error is not None:
            report["status"] = "failed"
            report.update(capture_failure(error))
        else:
            from lakelogic.pipeline.runner import run_log_status

            all_q = not good and quarantined > 0
            report["status"] = run_log_status("all_rows_quarantined" if all_q else "success")
            if all_q:
                report["all_rows_quarantined"] = True
        write_run_log(report, proc.contract, engine_name=proc.engine_name,
                      run_log_mode=getattr(proc, "_run_log_mode", None))
    except Exception as exc:  # noqa: BLE001 - logging must not fail the pipeline
        log(f"    (run log not written: {str(exc)[:160]})")


def _topo(contracts):
    """Contracts in one layer, ordered by their depends_on (entity names)."""
    by_entity = {c.entity: c for c in contracts}
    ordered, seen = [], set()

    def visit(c):
        if c.entity in seen:
            return
        seen.add(c.entity)
        for dep in (c.depends_on or []):
            if dep in by_entity:
                visit(by_entity[dep])
        ordered.append(c)

    for c in contracts:
        visit(c)
    return ordered


def _dataset_of(root, fallback_project, domain):
    """``project.dataset`` from a registry root (``my-proj.marketplace``), or the domain's dataset
    in ``fallback_project``."""
    parts = [p.strip("`") for p in str(root or "").split(".") if p]
    if len(parts) >= 2:
        return f"{parts[0]}.{parts[1]}"
    return f"{fallback_project}.{domain}"


def run_layer(project, location, sys_yaml, layer, *, environment="dev", log=print):
    """Run and write one lakehouse layer for one system. Returns
    ``[(entity, status, good, quarantined)]``."""
    from lakelogic.core.processor import DataProcessor
    from lakelogic.core.registry import DomainRegistry, table_root

    os.environ.setdefault("GCP_PROJECT", project)
    os.environ["GOOGLE_CLOUD_PROJECT"] = project
    os.environ["BIGQUERY_PROJECT"] = project
    os.environ["BQ_LOCATION"] = location or ""

    client = bq_client(project, location)
    reg = DomainRegistry.from_yaml(str(sys_yaml), environment=environment, storage_mode="catalog")
    results = []
    for rc in _topo(reg.get_active_contracts(layer=layer)):
        cd = rc.contract_dict or {}
        info = cd.get("info", {}) or {}
        table = info.get("table_name") or rc.entity
        dataset = _dataset_of(table_root(reg.storage, layer), project, info.get("domain") or reg.domain)
        q_dataset = _dataset_of(getattr(reg.storage, "quarantine_root", None), project, info.get("domain") or reg.domain)
        src = cd.get("source", {}) or {}
        source_ref = src.get("path", "")
        engine = "bigquery"
        if cd.get("external_logic"):
            # Rows come from the contract's own generator (the date dimension), which replaces
            # the input: start from zero rows carrying the model's columns.
            import pandas as pd

            fields = (cd.get("model") or {}).get("fields") or []
            source_ref, engine = pd.DataFrame(columns=[f["name"] for f in fields]), "polars"
        proc = None
        try:
            proc = None
            if isinstance(source_ref, str) and source_ref.startswith("gs://"):
                # Landing files: copied locally, then READ by the engine (`run_source`). `run`
                # takes a frame; handed a path it turns the string itself into a one-column
                # table and quarantines every row.
                proc = DataProcessor(cd, engine="polars")
                engine = "polars"
                good, bad = proc.run_source(landing_to_local(source_ref))
            else:
                proc = DataProcessor(cd, engine=engine)
                good, bad = proc.run(source_ref)
            if engine == "polars":
                good = None if good is None else good.to_pandas()
                bad = None if bad is None else bad.to_pandas()
            good = _stamp_load_time(_apply_scd2_first_load(good, cd))
            ng = 0 if good is None else len(good)
            nb = 0 if bad is None else len(bad)
            # Written even with no good rows: the next layer reads this table, and an empty
            # table is a true answer where a missing one fails it with "not found".
            if good is not None and len(good.columns):
                write_table(client, good, f"{dataset}.{table}", cd=None if layer == "bronze" else cd)
            if nb:
                qname = str(getattr(reg.storage, "quarantine_table_name", None) or "quarantine_{table}")
                write_table(client, bad, f"{q_dataset}.{qname.format(table=table, domain=reg.domain)}")
            log(f"    {rc.entity:<42} {layer:<7} good={ng:<6} quarantined={nb}")
            results.append((rc.entity, "ok", ng, nb))
            _log_run(proc, None, log, good=ng, quarantined=nb)
        except Exception as e:  # noqa: BLE001 - reported per contract, the layer goes on
            log(f"    {rc.entity:<42} {layer:<7} FAILED: {str(e)[:180]}")
            # The whole message too: BigQuery puts the reason after the request URL, past
            # where the one-line summary is cut.
            log(f"      {type(e).__name__}: {str(e)[:4000]}")
            results.append((rc.entity, f"failed: {str(e)[:180]}", 0, 0))
            _log_run(proc, e, log)
    return results
