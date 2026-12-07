"""The one entry point of every Dataproc batch: each scheduled job runs a command here.

    run.py system --domain marketplace --system rideflow     # bronze -> silver -> gold
    run.py setup                                             # an Iceberg namespace per root
    run.py seed --systems marketplace/rideflow               # synthetic landing files
    run.py maintenance                                       # Iceberg: expire snapshots, compact
    run.py erasure --subject-column rider_id --subject-ids R1,R2 [--execute --confirm ERASE --case-ref C-1]
    run.py slo | retention

The batch runs inside this project's image (``platform/dataproc/Dockerfile``), so the
contracts and this runtime are at ``/opt/lakelogic``. Settings come from
``deploy/project.json`` (:mod:`runtime.project`) and ``LAKELOGIC_ENV``. A command that fails
exits non-zero, so the batch fails and the workflow that ran it says which system.
"""
from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # platform/dataproc, for `runtime`

from runtime import project  # noqa: E402

LAYERS = ("bronze", "silver", "gold")


def _system_yaml(domain: str, system: str) -> Path:
    path = project.CONTRACTS / domain / system / "_system.yaml"
    if not path.exists():
        raise SystemExit(f"no contracts for {domain}/{system} ({path})")
    return path


def _all_systems():
    return sorted((p.parent.parent.name, p.parent.name) for p in project.CONTRACTS.glob("*/*/_system.yaml"))


def _registry(domain: str, system: str, env: str):
    from lakelogic.core.registry import DomainRegistry

    return DomainRegistry.from_yaml(str(_system_yaml(domain, system)), environment=env, storage_mode="catalog")


def _table_of(registry, contract) -> str:
    """The table a contract writes: its own ``info.table_name`` under its layer's root."""
    info = (contract.contract_dict or {}).get("info") or {}
    name = str(info.get("table_name") or contract.entity)
    if "." in name:
        return name
    st = registry.storage
    root = getattr(st, f"{contract.layer}_root", None) or st.domain_catalog
    return f"{root}.{name}"


def cmd_system(args) -> int:
    from lakelogic.pipeline import LakehousePipeline

    cfg = project.settings()
    spark = project.spark_session(cfg)
    registry = _registry(args.domain, args.system, cfg["environment"])
    layers = list(LAYERS) if args.layer == "all" else [args.layer]
    print(f"── {args.domain}/{args.system} {','.join(layers)} ({cfg['environment']}) ──", flush=True)
    summary = LakehousePipeline(registry, engine="spark", spark=spark).run(
        target_layers=",".join(layers), environment=cfg["environment"],
        # Core takes these as comma-separated text; empty means none (None is not accepted).
        reset_layers=args.reset_layers or "", reload_layers=args.reload_layers or "",
    )
    for r in summary.results:
        print(f"{r.get('status', ''):>22}  {r.get('layer', ''):6} {r.get('contract', '')}: "
              f"{r.get('rows_good')} good, {r.get('rows_bad')} quarantined", flush=True)
    if summary.has_failures():
        print(f"FAILED {args.domain}/{args.system}\n{summary.failure_details()}")
        return 1
    print(f"OK {args.domain}/{args.system}")
    return 0


def cmd_setup(args) -> int:
    """An Iceberg namespace for every root a system writes under (layers, quarantine, run log)."""
    cfg = project.settings()
    spark = project.spark_session(cfg)
    made = set()
    for domain, system in _all_systems():
        st = _registry(domain, system, cfg["environment"]).storage
        for key in ("bronze_root", "silver_root", "gold_root", "domain_catalog", "quarantine_root"):
            root = getattr(st, key, None)
            if root and root not in made:
                spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {root}")
                made.add(root)
    print(f"{len(made)} namespace(s): " + ", ".join(sorted(made)))
    return 0


def cmd_seed(args) -> int:
    """Synthetic landing files for each system, written to its landing root in Cloud Storage."""
    from google.cloud import storage

    from runtime.synthetic_seed import seed_bronze_estate

    cfg = project.settings()
    env = cfg["environment"]
    targets = ([tuple(s.split("/", 1)) for s in args.systems.split(",") if s] if args.systems else _all_systems())
    client = storage.Client(project=cfg["project"])
    failed = []
    for domain, system in targets:
        sys_yaml = str(_system_yaml(domain, system))
        try:
            landing = str(_registry(domain, system, env).storage.landing_root or "")
            if not landing.startswith("gs://"):
                raise ValueError(f"landing_root must be a gs:// path, got {landing!r}")
            out = tempfile.mkdtemp(prefix="ll_seed_")
            report = seed_bronze_estate(sys_yaml, out, environment=env, rows=args.rows, seed=args.seed)
            bucket_name, _, prefix = landing[len("gs://"):].partition("/")
            bucket = client.bucket(bucket_name)
            n = 0
            for local in Path(out).rglob("*"):
                if local.is_file():
                    rel = local.relative_to(out).as_posix()
                    bucket.blob(f"{prefix.rstrip('/')}/{rel}" if prefix else rel).upload_from_filename(str(local))
                    n += 1
            print(f"{domain}/{system}: {len(report)} entity(ies), {n} file(s) -> {landing}")
        except Exception as exc:  # noqa: BLE001 - every system is attempted; the batch fails after
            failed.append(f"{domain}/{system}: {str(exc)[:300]}")
            print(f"FAILED {domain}/{system}: {exc}")
    if failed:
        print(f"{len(failed)} of {len(targets)} system(s) failed: " + " | ".join(failed))
        return 1
    return 0


def cmd_maintenance(args) -> int:
    """Iceberg housekeeping per table: expire old snapshots and compact small files."""
    cfg = project.settings()
    spark = project.spark_session(cfg)
    done = failed = 0
    for domain, system in _all_systems():
        registry = _registry(domain, system, cfg["environment"])
        for c in registry.get_active_contracts():
            table = _table_of(registry, c).replace("`", "")
            catalog, _, ident = table.partition(".")
            if not spark.catalog.tableExists(table):
                continue
            try:
                spark.sql(f"CALL {catalog}.system.expire_snapshots(table => '{ident}', retain_last => 10)")
                spark.sql(f"CALL {catalog}.system.rewrite_data_files(table => '{ident}')")
                done += 1
            except Exception as exc:  # noqa: BLE001 - one table's housekeeping never stops the rest
                failed += 1
                print(f"skipped {table}: {str(exc)[:200]}")
    print(f"maintenance: {done} table(s) done, {failed} skipped")
    return 0


def cmd_erasure(args) -> int:
    """Erase the named subjects' personal data in every table that has the subject column.

    A dry run (the default) counts the rows; ``--execute`` needs ``--confirm ERASE`` and a
    ``--case-ref``, and rewrites each table with the subjects' PII fields erased."""
    from lakelogic import DataProcessor
    from lakelogic.core.models import DataContract

    if args.execute and (args.confirm != "ERASE" or not args.case_ref):
        print("Refused: --execute needs --confirm ERASE and a --case-ref.")
        return 1
    cfg = project.settings()
    spark = project.spark_session(cfg)
    ids = [s for s in (args.subject_ids or "").split(",") if s]
    total = 0
    for domain, system in _all_systems():
        registry = _registry(domain, system, cfg["environment"])
        for c in registry.get_active_contracts():
            dc = DataContract(**(c.contract_dict or {}))
            fields = {f.name for f in (dc.model.fields if dc.model else [])}
            pii = [f.name for f in (dc.model.fields if dc.model else []) if getattr(f, "pii", False)]
            table = _table_of(registry, c)
            if args.subject_column not in fields or not pii or not spark.catalog.tableExists(table):
                continue
            df = spark.table(table)
            quoted = ", ".join("'" + i.replace("'", "''") + "'" for i in ids)
            n = df.where(f"`{args.subject_column}` IN ({quoted})").count() if ids else 0
            total += n
            print(f"{table}: {n} row(s) for {len(ids)} subject(s); PII fields {pii}")
            if args.execute and n:
                from pyspark.sql import functions as F

                erased = DataProcessor(engine="spark", contract=c.contract_dict).forget(df, args.subject_column, ids)
                # One new Iceberg snapshot replacing the table; the old one stays readable until
                # maintenance expires it (that window is the audit trail of the erasure).
                erased.writeTo(table).overwrite(F.lit(True))
    print(f"{'ERASED' if args.execute else 'DRY RUN'}: {total} row(s)" + (f" (case {args.case_ref})" if args.case_ref else ""))
    return 0


def _validator_runs(check: str) -> int:
    from lakelogic.core.slo import SLOValidator

    cfg = project.settings()
    spark = project.spark_session(cfg)
    bad = 0
    for domain, system in _all_systems():
        validator = SLOValidator(_registry(domain, system, cfg["environment"]), spark=spark)
        if check == "slo":
            report = validator.run_checks(environment=cfg["environment"])
            print(f"{domain}/{system}: {len(report.results)} check(s), {'PASSED' if report.passed else 'FAILED'}")
            bad += 0 if report.passed else 1
        else:
            results = validator.check_retention()
            print(f"{domain}/{system}: {len(results)} retention check(s)")
    return 0


def cmd_slo(args) -> int:
    return _validator_runs("slo")


def cmd_retention(args) -> int:
    return _validator_runs("retention")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="run.py")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("system", help="run one system bronze -> silver -> gold")
    s.add_argument("--domain", required=True)
    s.add_argument("--system", required=True)
    s.add_argument("--layer", default="all", choices=["all", *LAYERS])
    s.add_argument("--reset-layers", default="", help="drop and rebuild these layers (e.g. silver,gold)")
    s.add_argument("--reload-layers", default="", help="reprocess these layers from the start")
    s.set_defaults(fn=cmd_system)
    sub.add_parser("setup").set_defaults(fn=cmd_setup)
    sd = sub.add_parser("seed", help="synthetic landing files")
    sd.add_argument("--systems", default="", help="domain/system,... (default: every system)")
    sd.add_argument("--rows", type=int, default=200)
    sd.add_argument("--seed", type=int, default=7)
    sd.set_defaults(fn=cmd_seed)
    sub.add_parser("maintenance").set_defaults(fn=cmd_maintenance)
    e = sub.add_parser("erasure")
    e.add_argument("--subject-column", required=True)
    e.add_argument("--subject-ids", required=True)
    e.add_argument("--execute", action="store_true")
    e.add_argument("--confirm", default="")
    e.add_argument("--case-ref", default="")
    e.set_defaults(fn=cmd_erasure)
    sub.add_parser("slo").set_defaults(fn=cmd_slo)
    sub.add_parser("retention").set_defaults(fn=cmd_retention)
    args = ap.parse_args(argv)
    return int(args.fn(args) or 0)


if __name__ == "__main__":
    sys.exit(main())
