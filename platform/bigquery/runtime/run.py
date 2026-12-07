"""The one entry point of this project's Cloud Run Job: every scheduled job runs a command here.

    python -m runtime.run system --domain marketplace --system rideflow     # bronze -> silver -> gold
    python -m runtime.run setup                                             # datasets per domain
    python -m runtime.run seed --systems marketplace/rideflow               # synthetic landing files
    python -m runtime.run maintenance
    python -m runtime.run erasure --subject-column rider_id --subject-ids R1,R2 [--execute --confirm ERASE --case-ref C-1]
    python -m runtime.run slo | retention

Settings come from the environment the Cloud Run Job sets (``deploy/deploy.py``):
``GCP_PROJECT``, ``BQ_LOCATION`` and ``LAKELOGIC_ENV``. A command that fails exits non-zero, so
the workflow that ran it fails and says which system.
"""
from __future__ import annotations

import argparse
import os
import sys
import tempfile
from pathlib import Path

#: ``platform/bigquery/runtime/run.py`` -> the repository root (contracts/ beside platform/).
REPO = Path(__file__).resolve().parents[3]
CONTRACTS = REPO / "contracts"


def _settings():
    project = os.getenv("GCP_PROJECT", "")
    if not project:
        raise SystemExit("GCP_PROJECT is not set (the Cloud Run Job sets it from deploy/project.json).")
    return project, os.getenv("BQ_LOCATION", ""), os.getenv("LAKELOGIC_ENV", "dev")


def _system_yaml(domain: str, system: str) -> Path:
    path = CONTRACTS / domain / system / "_system.yaml"
    if not path.exists():
        raise SystemExit(f"no contracts for {domain}/{system} ({path})")
    return path


def _all_systems():
    return sorted((p.parent.parent.name, p.parent.name) for p in CONTRACTS.glob("*/*/_system.yaml"))


def cmd_system(args) -> int:
    from runtime import lakehouse

    project, location, env = _settings()
    sys_yaml = _system_yaml(args.domain, args.system)
    layers = ["bronze", "silver", "gold"] if args.layer == "all" else [args.layer]
    failed = []
    for layer in layers:
        print(f"── {args.domain}/{args.system} {layer} ──")
        for entity, status, _good, _bad in lakehouse.run_layer(project, location, sys_yaml, layer, environment=env):
            if status != "ok":
                failed.append(f"{layer}/{entity}")
    if failed:
        print(f"FAILED {args.domain}/{args.system}: {', '.join(failed)}")
        return 1
    print(f"OK {args.domain}/{args.system}")
    return 0


def cmd_setup(args) -> int:
    from runtime import lakehouse, operations

    project, location, _env = _settings()
    operations.setup(lakehouse.bq_client(project, location), project, location, CONTRACTS)
    return 0


def cmd_seed(args) -> int:
    """Synthetic landing files for each system, written to its landing root in Cloud Storage."""
    from google.cloud import storage
    from lakelogic.core.registry import DomainRegistry

    from runtime.synthetic_seed import seed_bronze_estate

    _project, _location, env = _settings()
    targets = ([tuple(s.split("/", 1)) for s in args.systems.split(",") if s] if args.systems
               else _all_systems())
    client = storage.Client()
    failed = []
    for domain, system in targets:
        sys_yaml = str(_system_yaml(domain, system))
        try:
            landing = str(DomainRegistry.from_yaml(path=sys_yaml, environment=env, storage_mode="catalog")
                          .storage.landing_root or "")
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
        except Exception as exc:  # noqa: BLE001 - every system is attempted; the job fails after
            failed.append(f"{domain}/{system}: {str(exc)[:300]}")
            print(f"FAILED {domain}/{system}: {exc}")
    if failed:
        print(f"{len(failed)} of {len(targets)} system(s) failed: " + " | ".join(failed))
        return 1
    return 0


def cmd_maintenance(args) -> int:
    from runtime import lakehouse, operations

    project, location, env = _settings()
    client = lakehouse.bq_client(project, location)
    for domain, system in _all_systems():
        operations.maintenance(client, project, str(_system_yaml(domain, system)), environment=env)
    return 0


def cmd_erasure(args) -> int:
    from runtime import lakehouse, operations

    project, location, env = _settings()
    client = lakehouse.bq_client(project, location)
    ids = [s for s in (args.subject_ids or "").split(",") if s]
    for domain, system in _all_systems():
        operations.erasure(client, project, str(_system_yaml(domain, system)),
                           subject_column=args.subject_column, subject_ids=ids, environment=env,
                           dry_run=not args.execute, confirm=args.confirm or "", case_ref=args.case_ref or "")
    return 0


def cmd_slo(args) -> int:
    from runtime import operations

    operations.slo_checks()
    return 0


def cmd_retention(args) -> int:
    from runtime import operations

    operations.retention_check()
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="runtime.run")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("system", help="run one system bronze -> silver -> gold")
    s.add_argument("--domain", required=True)
    s.add_argument("--system", required=True)
    s.add_argument("--layer", default="all", choices=["all", "bronze", "silver", "gold"])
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
