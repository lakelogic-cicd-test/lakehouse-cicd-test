"""The script every AWS Glue job run of this project runs (``deploy.py`` uploads it to S3).

Glue passes its arguments as ``--key value``. This script reads three of them:

* ``--ll_bundle``  s3://.../bundle.zip   the contracts and this runtime (deploy.py uploads it)
* ``--ll_args``    a JSON list, e.g. ["system", "--domain", "marketplace", "--system", "rideflow"]
* ``--ll_env``     the environment in deploy/project.json (dev, staging, prod)

It unpacks the bundle to ``/tmp/lakelogic`` and runs the command (``runtime/commands.py``):
system, setup, seed, maintenance, erasure, slo, retention. A command that fails raises, so the
job run fails and the Step Functions state machine that started it says which step.
"""
from __future__ import annotations

import json
import os
import sys
import zipfile
from pathlib import Path

ROOT = Path("/tmp/lakelogic")


def _arg(name: str, default: str = "") -> str:
    """``--name value`` from Glue's argv (Glue adds its own, like --JOB_ID; they are ignored)."""
    flag = f"--{name}"
    argv = sys.argv
    for i, a in enumerate(argv):
        if a == flag and i + 1 < len(argv):
            return argv[i + 1]
        if a.startswith(flag + "="):
            return a.split("=", 1)[1]
    return default


def _unpack(bundle: str) -> None:
    import boto3

    bucket, _, key = bundle[len("s3://"):].partition("/")
    ROOT.mkdir(parents=True, exist_ok=True)
    local = ROOT / "bundle.zip"
    boto3.client("s3").download_file(bucket, key, str(local))
    with zipfile.ZipFile(local) as z:
        z.extractall(ROOT)


def main() -> int:
    bundle = _arg("ll_bundle")
    if not bundle.startswith("s3://"):
        raise SystemExit("--ll_bundle must name the project's bundle in S3 (deploy.py sets it on the job).")
    _unpack(bundle)
    os.environ["LAKELOGIC_REPO"] = str(ROOT)
    os.environ["LAKELOGIC_ENV"] = _arg("ll_env") or os.getenv("LAKELOGIC_ENV", "")
    sys.path.insert(0, str(ROOT / "platform" / "glue"))
    from runtime.commands import main as run

    args = json.loads(_arg("ll_args", "[]"))
    print(f"run.py {' '.join(args)} ({os.environ['LAKELOGIC_ENV'] or 'default environment'})", flush=True)
    code = run(args)
    if code:
        # Raise rather than exit: Glue marks a run that raises as FAILED; sys.exit(1) inside a Glue
        # job can still end SUCCEEDED, and then the state machine would carry on past a failure.
        raise RuntimeError(f"run.py {' '.join(args)} failed (exit {code})")
    return 0


if __name__ == "__main__":
    main()
