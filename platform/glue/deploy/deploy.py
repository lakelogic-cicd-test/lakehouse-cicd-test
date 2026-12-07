#!/usr/bin/env python
"""Deploy this LakeLogic project to AWS (Glue Spark + Apache Iceberg + Step Functions), then optionally run it.

    python platform/glue/deploy/deploy.py                  # everything, the first environment in project.json
    python platform/glue/deploy/deploy.py --env prod
    python platform/glue/deploy/deploy.py --run            # then: setup, the mesh (+ test data outside prod)
    python platform/glue/deploy/deploy.py --step app --env prod   # what CI runs: no IAM, no bucket creation

Two steps. ``prerequisites`` (1-2) creates the bucket and the IAM roles: run it once by hand or let
DevOps own it (Terraform). ``app`` (3-6) deploys code, the job, state machines and schedules; it
checks the prerequisites and names anything missing, and never creates IAM. ``all`` (the default)
does both. Every deployed name carries the project and the environment, so two projects, or dev and
prod of one, share an account without overwriting each other. Test data is refused in production.

Idempotent: every step creates what is missing and updates what exists. Uses boto3 and your AWS
credentials (a profile, the environment, or the CI pipeline's federated role); it creates ONLY
resources named in project.json.

1. Creates the bucket the landing files, the Iceberg warehouse, the logs and the bundle live in.
2. Creates (or updates) three IAM roles, each named after the project: the Glue job role (S3 on
   this bucket, the Glue Data Catalog), the Step Functions role (start and watch the job) and the
   EventBridge Scheduler role (start a state machine). An existing role named in the target as
   the job role is used as it is.
3. Uploads the bundle (contracts + runtime) and the job script, ``runtime/run.py``.
4. Creates or updates ONE Glue job that runs every command, installing the LakeLogic named in
   project.json -- the ONE place the version is set.
5. Creates or updates a Step Functions state machine for every workflow under
   ``platform/glue/state_machines/``.
6. Creates an EventBridge Scheduler schedule for each scheduled workflow, DISABLED.
"""
from __future__ import annotations

import argparse
import io
import json
import time
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PLATFORM = HERE.parent                      # platform/glue
REPO = PLATFORM.parents[1]                  # the repository root


def load_config(env: str | None) -> dict:
    cfg = json.loads((HERE / "project.json").read_text(encoding="utf-8"))
    envs = cfg.get("environments") or {}
    env = env or cfg["environment"]
    if env not in envs:
        raise SystemExit(f"no environment {env!r} in project.json (have: {', '.join(envs)})")
    return {**cfg, **envs[env], "environment": env}


#: Environments that are production: no test data, ever.
PRODUCTION = {"prod", "production", "prd"}


def is_production(cfg: dict) -> bool:
    return bool(cfg.get("production")) or str(cfg["environment"]).lower() in PRODUCTION


def deployed(cfg: dict, name: str, limit: int) -> str:
    """THE deployed name: ``<project>-<env>-<name>``, cut to the service's limit. Every job, role,
    state machine and schedule goes through here, so none collides across projects or environments."""
    base = f"{cfg['project_name']}-{cfg['environment']}-"
    full = name if name.startswith(base) else base + name
    return full[:limit]


def bucket_of(cfg: dict) -> str:
    return cfg["landing_root"][len("s3://"):].split("/", 1)[0]


def bundle_bytes() -> bytes:
    """contracts/ and platform/glue/ (minus deploy-time files), zipped for the job to unpack."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for root in (REPO / "contracts", PLATFORM):
            for p in sorted(root.rglob("*")):
                if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc":
                    z.write(p, p.relative_to(REPO).as_posix())
    return buf.getvalue()


def python_modules(cfg: dict) -> str:
    """``--additional-python-modules``: LakeLogic (pinned, or the wheel) and the rest Glue lacks."""
    extras = ",".join(cfg.get("lakelogic_extras") or ["polars"])
    wheel = cfg.get("lakelogic_wheel")
    # A wheel cannot carry extras here, so the extras' packages are listed beside it.
    lakelogic = wheel if wheel else f"lakelogic[{extras}]=={cfg['lakelogic_version']}"
    # A wheel cannot carry extras here, so each named extra's packages are listed (as LakeLogic's
    # pyproject declares them). `documents` includes RapidOCR: without it every image source failed
    # ("Reading text in images needs RapidOCR", 2026-11-29).
    extra_sets = {
        "documents": ["pdfplumber", "rapidocr", "pillow", "onnxruntime", "python-docx", "python-pptx", "openpyxl"],
        "synthetic": ["reportlab", "faker"],
    }
    extra_pkgs = ["polars"] + [p for e in extras.split(",") for p in extra_sets.get(e, [])]
    # Core lists landing files through fsspec; s3:// needs s3fs (stated, not left to what Glue ships).
    storage = ["fsspec>=2023.10.0", "s3fs>=2023.10.0",
               # Glue 5.0 ships NumPy 1.26, but LakeLogic needs pyarrow>=23, which needs NumPy 2
               # ("pyarrow requires NumPy 2.0 or newer, found 1.26.4", 2026-11-29): NumPy 2 and a
               # pandas built for it, into the job's own environment. One version each, no comma:
               # Glue splits this list on commas.
               "numpy==2.2.6", "pandas==2.2.3"]
    return ",".join([lakelogic, *(extra_pkgs if wheel else []), *storage])


def spark_conf(cfg: dict) -> str:
    """Glue's one ``--conf`` value: the Iceberg extensions and the ``glue`` catalog, set at start."""
    wh = cfg["iceberg_warehouse"]
    pairs = [
        "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.glue=org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.glue.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.glue.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
        f"spark.sql.catalog.glue.warehouse={wh}",
    ]
    return " --conf ".join(pairs)


def ensure_role(iam, name: str, service: str, policy: dict, managed=()) -> str:
    trust = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Principal": {"Service": service}, "Action": "sts:AssumeRole"}]}
    try:
        arn = iam.get_role(RoleName=name)["Role"]["Arn"]
    except iam.exceptions.NoSuchEntityException:
        arn = iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust))["Role"]["Arn"]
        print(f"  created role {name}")
    for m in managed:
        iam.attach_role_policy(RoleName=name, PolicyArn=m)
    iam.put_role_policy(RoleName=name, PolicyName="lakelogic", PolicyDocument=json.dumps(policy))
    return arn


def main() -> None:
    import boto3

    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default=None, help="an environment in deploy/project.json")
    ap.add_argument("--profile", default=None, help="an AWS profile (default: the environment's credentials)")
    ap.add_argument("--step", choices=("prerequisites", "app", "all"), default="all",
                    help="prerequisites: bucket + IAM roles; app: code, job, workflows, schedules (what CI runs)")
    ap.add_argument("--run", action="store_true", help="after deploying: setup, then the mesh")
    ap.add_argument("--seed", action=argparse.BooleanOptionalAction, default=None,
                    help="load synthetic test data with --run (default: on outside production; refused in production)")
    args = ap.parse_args()

    cfg = load_config(args.env)
    if args.seed and is_production(cfg):
        raise SystemExit(f"--seed is refused in production ({cfg['environment']}): test data never goes there.")
    region, env = cfg["region"], cfg["environment"]
    s = boto3.Session(profile_name=args.profile, region_name=region)
    account = s.client("sts").get_caller_identity()["Account"]
    s3, iam, glue = s.client("s3"), s.client("iam"), s.client("glue")
    sfn, sched = s.client("stepfunctions"), s.client("scheduler")
    bucket, project = bucket_of(cfg), cfg["project_name"]
    code_prefix = f"lakelogic/{project}/{env}"
    job_name = deployed(cfg, cfg["job"], 255)
    sfn_role_name = deployed(cfg, "sfn", 64)
    sched_role_name = deployed(cfg, "scheduler", 64)
    job_role = cfg["job_role"] if cfg["job_role"].startswith("arn:") or cfg.get("job_role_explicit") \
        else deployed(cfg, "glue", 64)

    if args.step in ("prerequisites", "all"):
        prerequisites(s3, iam, cfg, region, account, bucket, job_role, job_name, sfn_role_name, sched_role_name)
        if args.step == "prerequisites":
            print(f"Prerequisites ready for {project} ({env}).")
            return

    print("-- Checking prerequisites")
    missing = []
    try:
        s3.head_bucket(Bucket=bucket)
    except Exception:  # noqa: BLE001
        missing.append(f"bucket s3://{bucket}")
    roles = {}
    for name in (job_role, sfn_role_name, sched_role_name):
        if name.startswith("arn:"):
            roles[name] = name
            continue
        try:
            roles[name] = iam.get_role(RoleName=name)["Role"]["Arn"]
        except Exception:  # noqa: BLE001 - absent, or this identity may not read IAM
            missing.append(f"IAM role {name}")
    if missing:
        raise SystemExit("Missing prerequisites (run --step prerequisites, or ask DevOps): " + "; ".join(missing))
    job_role, sfn_role, sched_role = roles[job_role], roles[sfn_role_name], roles[sched_role_name]
    machines_arn = f"arn:aws:states:{region}:{account}:stateMachine:"
    app(s3, glue, sfn, sched, cfg, bucket, code_prefix, job_name, job_role, sfn_role, sched_role, machines_arn, args)


def prerequisites(s3, iam, cfg, region, account, bucket, job_role, job_name, sfn_role_name, sched_role_name) -> None:
    print("-- Bucket")
    try:
        s3.head_bucket(Bucket=bucket)
    except Exception:  # noqa: BLE001 - absent (or not ours: create then says so)
        kw = {} if region == "us-east-1" else {"CreateBucketConfiguration": {"LocationConstraint": region}}
        s3.create_bucket(Bucket=bucket, **kw)
        print(f"  created s3://{bucket}")

    print("-- IAM roles")
    data = [f"arn:aws:s3:::{bucket}", f"arn:aws:s3:::{bucket}/*"]
    if not job_role.startswith("arn:"):
        job_role = ensure_role(iam, job_role, "glue.amazonaws.com", {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket",
                                           "s3:GetBucketLocation"], "Resource": data},
            {"Effect": "Allow", "Action": ["glue:*Database*", "glue:*Table*", "glue:*Partition*", "glue:GetCatalog*"],
             "Resource": "*"},
        ]}, managed=("arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole",))
    job_arn = f"arn:aws:glue:{region}:{account}:job/{job_name}"
    ensure_role(iam, sfn_role_name, "states.amazonaws.com", {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"],
         "Resource": job_arn},
    ]})
    machines = f"arn:aws:states:{region}:{account}:stateMachine:{cfg['project_name']}-{cfg['environment']}-*"
    ensure_role(iam, sched_role_name, "scheduler.amazonaws.com", {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "states:StartExecution", "Resource": machines},
    ]})
    time.sleep(10)  # a new role is not assumable for a few seconds


def app(s3, glue, sfn, sched, cfg, bucket, code_prefix, job_name, job_role, sfn_role, sched_role, machines_arn, args) -> None:
    env, project = cfg["environment"], cfg["project_name"]
    print("-- Bundle and script")
    s3.put_object(Bucket=bucket, Key=f"{code_prefix}/bundle.zip", Body=bundle_bytes())
    s3.upload_file(str(PLATFORM / "runtime" / "run.py"), bucket, f"{code_prefix}/run.py")
    bundle = f"s3://{bucket}/{code_prefix}/bundle.zip"

    print(f"-- Glue job {job_name}: {python_modules(cfg)}")
    job = {
        "Role": job_role,
        "Command": {"Name": "glueetl", "ScriptLocation": f"s3://{bucket}/{code_prefix}/run.py", "PythonVersion": "3"},
        "GlueVersion": cfg["glue_version"], "WorkerType": cfg.get("worker_type", "G.2X"),
        "NumberOfWorkers": int(cfg.get("workers", 2)), "Timeout": int(cfg.get("timeout_minutes", 60)),
        "ExecutionProperty": {"MaxConcurrentRuns": int(cfg.get("max_concurrent_runs", 10))},
        "DefaultArguments": {
            "--datalake-formats": "iceberg", "--conf": spark_conf(cfg),
            "--additional-python-modules": python_modules(cfg),
            "--ll_bundle": bundle, "--ll_env": env, "--ll_args": "[]",
            "--enable-continuous-cloudwatch-log": "true",
        },
    }
    try:
        glue.get_job(JobName=job_name)
        glue.update_job(JobName=job_name, JobUpdate=job)
    except glue.exceptions.EntityNotFoundException:
        glue.create_job(Name=job_name, **job)

    print("-- State machines")
    arns = {}
    for wf in cfg["workflows"]:
        definition = (PLATFORM / wf["file"]).read_text(encoding="utf-8").replace("${GLUE_JOB}", job_name)
        name = deployed(cfg, wf["name"], 80)
        arn = machines_arn + name
        try:
            sfn.describe_state_machine(stateMachineArn=arn)
            sfn.update_state_machine(stateMachineArn=arn, definition=definition, roleArn=sfn_role)
        except sfn.exceptions.StateMachineDoesNotExist:
            sfn.create_state_machine(name=name, definition=definition, roleArn=sfn_role, type="STANDARD")
        arns[wf["name"]] = arn

    print("-- Schedules (created disabled)")
    for wf in (w for w in cfg["workflows"] if w.get("schedule")):
        name = deployed(cfg, f"{wf['name']}-schedule", 64)
        spec = dict(Name=name, ScheduleExpression=f"cron({wf['schedule']})", FlexibleTimeWindow={"Mode": "OFF"},
                    Target={"Arn": arns[wf["name"]], "RoleArn": sched_role, "Input": "{}"})
        try:
            current = sched.get_schedule(Name=name)
            sched.update_schedule(**spec, State=current["State"])  # keep whatever someone switched on
        except sched.exceptions.ResourceNotFoundException:
            sched.create_schedule(**spec, State="DISABLED")

    print(f"Deployed {project} ({env}).")
    if args.run:
        seed = (not is_production(cfg)) if args.seed is None else args.seed
        for step in cfg["run_order"]:
            data = dict(step.get("data") or {})
            if "seed" in data:
                data["seed"] = bool(data["seed"]) and seed
            out = sfn.start_execution(stateMachineArn=arns[step["name"]], input=json.dumps(data))
            print(f"-- Started {step['name']}: {out['executionArn']}")


if __name__ == "__main__":
    main()
