#!/usr/bin/env python
"""Deploy this LakeLogic project to Google Cloud (Dataproc Serverless + Iceberg), then optionally run it.

    python platform/dataproc/deploy/deploy.py                  # the first environment in project.json
    python platform/dataproc/deploy/deploy.py --env staging
    python platform/dataproc/deploy/deploy.py --run            # then: setup, synthetic seed, the mesh
    python platform/dataproc/deploy/deploy.py --step app --env prod   # what CI runs: no APIs, network or IAM

Two steps. ``prerequisites`` (1-3) enables the APIs, the subnet's Private Google Access, the bucket,
the image repository and its IAM grants: run it once by hand or let DevOps own it (Terraform).
``app`` (4-6) builds the image and deploys the workflows and schedules; it checks the prerequisites
and names anything missing, and never changes APIs, the network or IAM. ``all`` (the default) does
both. Every workflow and schedule is named ``<project>-<env>-<name>``, so two projects, or dev and
prod of one, share a Google Cloud project without overwriting each other.

Idempotent: every step creates what is missing and updates what exists.

1. Enables the APIs it uses (Dataproc, Workflows, Cloud Scheduler, Artifact Registry, Cloud
   Build, Cloud Storage, Compute for the network).
2. Switches on Private Google Access on the subnet the batches run in: Dataproc Serverless
   refuses to start without it.
3. Creates the landing bucket (the Iceberg warehouse lives in it too) and an Artifact Registry
   repository.
4. Builds the image with Cloud Build (``platform/dataproc/cloudbuild.yaml``), installing the
   LakeLogic named in ``project.json`` -- the ONE place the version is set.
5. Deploys every workflow under ``platform/dataproc/workflows/``. Each step starts a Dataproc
   Serverless batch in the image and waits for it.
6. Creates a Cloud Scheduler job for each scheduled workflow, PAUSED. Resume one when you want
   it to run on its own: ``gcloud scheduler jobs resume <name> --location <region>``.

Needs the Google Cloud SDK (``gcloud``), signed in with rights to do the above in the project.
The runtime service account (``compute`` in the deployment target) needs Dataproc Worker and Editor
(the workflows create the batches as it), Storage Object Admin, Workflows Invoker, Logs Writer and Service Account User. The build runs as it too;
this script gives it Artifact Registry Writer (and Reader) on the project's image repository only.
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
PLATFORM = HERE.parent                      # platform/dataproc
REPO = PLATFORM.parents[1]                  # the repository root

APIS = (
    "dataproc.googleapis.com", "workflows.googleapis.com", "workflowexecutions.googleapis.com",
    "cloudscheduler.googleapis.com", "artifactregistry.googleapis.com", "cloudbuild.googleapis.com",
    "storage.googleapis.com", "compute.googleapis.com",
)


def _exe(name: str) -> str:
    """The CLI's full path (``gcloud.cmd`` on Windows)."""
    return shutil.which(name) or name


def sh(cmd, check: bool = True, capture: bool = False):
    cmd = [_exe(cmd[0]), *cmd[1:]]
    print("  ->", " ".join(cmd))
    return subprocess.run(cmd, check=check, text=True, capture_output=capture)


def exists(cmd) -> bool:
    return subprocess.run([_exe(cmd[0]), *cmd[1:]], capture_output=True, text=True).returncode == 0


def ensure_service_agent(project: str, service: str) -> None:
    """Create ``service``'s service agent in ``project`` (a no-op when it exists).

    Calls the Service Usage API directly: ``gcloud beta services identity create`` needs the
    beta component, which a fresh SDK does not have and cannot install without a prompt.
    """
    import time
    import urllib.request

    token = sh(["gcloud", "auth", "print-access-token"], capture=True).stdout.strip()
    url = (f"https://serviceusage.googleapis.com/v1beta1/projects/{project}/services/{service}"
           ":generateServiceIdentity")
    req = urllib.request.Request(url, data=b"{}", method="POST", headers={
        "Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req) as resp:
        op = json.loads(resp.read() or b"{}")
    for _ in range(30):
        if op.get("done", True):
            return
        time.sleep(2)
        poll = urllib.request.Request(f"https://serviceusage.googleapis.com/v1beta1/{op['name']}",
                                      headers={"Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(poll) as resp:
            op = json.loads(resp.read())


def deployed(cfg: dict, name: str) -> str:
    """THE deployed name: ``<project>-<env>-<name>``. Every workflow and schedule goes through
    here, so none collides across projects or environments (Workflows allows 64 characters)."""
    base = f"{cfg['project_name']}-{cfg['environment']}-"
    full = name if name.startswith(base) else base + name
    return full[:64]


def load_config(env: str | None) -> dict:
    cfg = json.loads((HERE / "project.json").read_text(encoding="utf-8"))
    envs = cfg.get("environments") or {}
    env = env or cfg["environment"]
    if env not in envs:
        raise SystemExit(f"no environment {env!r} in project.json (have: {', '.join(envs)})")
    return {**cfg, **envs[env], "environment": env}


def lakelogic_spec(cfg: dict) -> str:
    """What the image pip-installs: the wheel when one is set, else the pinned release.

    A ``gs://`` wheel is private: ``stage_wheel`` copies it into ``platform/dataproc/wheels/``
    and the image installs it from there (the Dockerfile copies that folder to /tmp/wheels)."""
    extras = ",".join(cfg.get("lakelogic_extras") or ["polars"])
    wheel = cfg.get("lakelogic_wheel")
    if not wheel:
        return f"lakelogic[{extras}]=={cfg['lakelogic_version']}"
    if wheel.startswith("gs://"):
        return f"lakelogic[{extras}] @ file:///tmp/wheels/{wheel.rsplit('/', 1)[-1]}"
    return f"lakelogic[{extras}] @ {wheel}"


def stage_wheel(cfg: dict, gp: list) -> None:
    """Copy a ``gs://`` wheel into the build context, replacing any wheel staged before."""
    wheel = cfg.get("lakelogic_wheel") or ""
    if not wheel.startswith("gs://"):
        return
    folder = PLATFORM / "wheels"
    for old in folder.glob("*.whl"):
        old.unlink()
    sh(["gcloud", "storage", "cp", wheel, str(folder), *gp])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default=None, help="an environment in deploy/project.json")
    ap.add_argument("--run", action="store_true", help="after deploying: setup, synthetic seed, the mesh")
    ap.add_argument("--skip-build", action="store_true", help="reuse the image already pushed")
    ap.add_argument("--step", choices=("prerequisites", "app", "all"), default="all",
                    help="prerequisites: APIs, network, bucket, image repository and IAM (once, by hand); "
                         "app: the image, workflows and schedules (what CI runs)")
    args = ap.parse_args()

    cfg = load_config(args.env)
    project, region = cfg["project"], cfg["region"]
    sa, env = cfg["service_account"], cfg["environment"]
    image = f"{region}-docker.pkg.dev/{project}/{cfg['repository']}/{cfg['image']}:{env}"
    subnet = cfg.get("subnet") or "default"
    gp = ["--project", project]
    bucket = "gs://" + cfg["landing_root"][len("gs://"):].split("/", 1)[0]

    if args.step in ("prerequisites", "all"):
        prerequisites(cfg, project, region, sa, subnet, bucket, gp)
        if args.step == "prerequisites":
            print(f"Prerequisites ready for {cfg.get('project_name')} ({env}).")
            return
    print("-- Checking prerequisites")
    missing = []
    if not exists(["gcloud", "storage", "buckets", "describe", bucket, *gp]):
        missing.append(f"bucket {bucket}")
    if not exists(["gcloud", "artifacts", "repositories", "describe", cfg["repository"], "--location", region, *gp]):
        missing.append(f"Artifact Registry repository {cfg['repository']}")
    if missing:
        raise SystemExit("Missing prerequisites (run --step prerequisites, or ask DevOps): " + "; ".join(missing))
    app(cfg, args, project, region, sa, subnet, image, env, gp)


def prerequisites(cfg, project, region, sa, subnet, bucket, gp) -> None:
    print("-- APIs")
    sh(["gcloud", "services", "enable", *APIS, *gp])
    # A new project has no Workflows or Scheduler service agent until one is asked for, and
    # deploying a workflow fails with "Workflows service agent does not exist" until then.
    for service in ("workflows.googleapis.com", "cloudscheduler.googleapis.com"):
        ensure_service_agent(project, service)

    print("-- Network (Private Google Access)")
    pga = sh(["gcloud", "compute", "networks", "subnets", "describe", subnet, "--region", region,
              "--format", "value(privateIpGoogleAccess)", *gp], capture=True).stdout.strip()
    if pga != "True":
        sh(["gcloud", "compute", "networks", "subnets", "update", subnet, "--region", region,
            "--enable-private-ip-google-access", *gp])

    print("-- Landing bucket")
    if not exists(["gcloud", "storage", "buckets", "describe", bucket, *gp]):
        sh(["gcloud", "storage", "buckets", "create", bucket, "--location", region, *gp])

    print("-- Artifact Registry")
    if not exists(["gcloud", "artifacts", "repositories", "describe", cfg["repository"], "--location", region, *gp]):
        sh(["gcloud", "artifacts", "repositories", "create", cfg["repository"], "--repository-format", "docker",
            "--location", region, *gp])
    # The build runs as the runtime account (cloudbuild.yaml) and the batches pull as it.
    for role in ("roles/artifactregistry.writer", "roles/artifactregistry.reader"):
        sh(["gcloud", "artifacts", "repositories", "add-iam-policy-binding", cfg["repository"], "--location", region,
            "--member", f"serviceAccount:{sa}", "--role", role, "--quiet", *gp], capture=True)


def app(cfg, args, project, region, sa, subnet, image, env, gp) -> None:
    if not args.skip_build:
        stage_wheel(cfg, gp)
        print(f"-- Build the image (Cloud Build): {lakelogic_spec(cfg)}")
        sh(["gcloud", "builds", "submit", str(REPO), "--config", str(PLATFORM / "cloudbuild.yaml"),
            "--region", region,
            # `^~^` makes `~` the separator: the LakeLogic spec holds commas (`lakelogic[polars,documents]`).
            "--substitutions", f"^~^_IMAGE={image}~_SA={sa}~_LAKELOGIC={lakelogic_spec(cfg)}", *gp])

    print("-- Workflows")
    wf_env = ",".join([f"LL_REGION={region}", f"LL_IMAGE={image}", f"LL_SA={sa}", f"LL_SUBNET={subnet}",
                       f"LL_ENV={env}", f"LL_RUNTIME={cfg['dataproc_runtime']}", f"LL_BATCH_PREFIX={cfg['batch_prefix']}"])
    for wf in cfg["workflows"]:
        sh(["gcloud", "workflows", "deploy", deployed(cfg, wf["name"]), "--source", str(PLATFORM / wf["file"]),
            "--location", region, "--service-account", sa, "--set-env-vars", wf_env, *gp])

    print("-- Schedules (created paused)")
    for wf in (w for w in cfg["workflows"] if w.get("schedule")):
        name = f"{deployed(cfg, wf['name'])}-schedule"
        uri = (f"https://workflowexecutions.googleapis.com/v1/projects/{project}/locations/{region}"
               f"/workflows/{deployed(cfg, wf['name'])}/executions")
        verb = "update" if exists(["gcloud", "scheduler", "jobs", "describe", name, "--location", region, *gp]) else "create"
        sh(["gcloud", "scheduler", "jobs", verb, "http", name, "--location", region, "--schedule", wf["schedule"],
            "--time-zone", "UTC", "--uri", uri, "--http-method", "POST",
            "--oauth-service-account-email", sa, *gp])
        if verb == "create":
            sh(["gcloud", "scheduler", "jobs", "pause", name, "--location", region, *gp])

    print(f"Deployed {cfg.get('project_name')} to {project} ({region}), environment {env}.")

    if args.run:
        for step in cfg["run_order"]:
            print(f"-- Run {deployed(cfg, step['name'])}")
            sh(["gcloud", "workflows", "run", deployed(cfg, step["name"]), "--location", region,
                "--data", json.dumps(step.get("data") or {}), *gp])


if __name__ == "__main__":
    main()
