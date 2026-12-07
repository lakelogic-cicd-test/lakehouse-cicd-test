#!/usr/bin/env python
"""Deploy this LakeLogic project to Google Cloud (BigQuery + Cloud Run), then optionally run it.

    python platform/bigquery/deploy/deploy.py                  # the first environment in project.json
    python platform/bigquery/deploy/deploy.py --env staging
    python platform/bigquery/deploy/deploy.py --run            # then: setup, synthetic seed, the mesh
    python platform/bigquery/deploy/deploy.py --step app --env prod   # what CI runs: no APIs or IAM

Two steps. ``prerequisites`` (1-2) enables the APIs and creates the bucket, the image repository and
its IAM grant: run it once by hand or let DevOps own it (Terraform). ``app`` (3-6) builds the image
and deploys the job, workflows and schedules; it checks the prerequisites and names anything
missing, and never changes APIs or IAM. ``all`` (the default) does both. The Cloud Run job, its
image tag, every workflow and schedule are named ``<project>-<env>-<name>``, so two projects, or dev
and prod of one, share a Google Cloud project without overwriting each other.

Idempotent: every step creates what is missing and updates what exists.

1. Enables the APIs it uses (Cloud Run, Workflows, Cloud Scheduler, Artifact Registry, Cloud
   Build, BigQuery, Cloud Storage).
2. Creates the landing bucket and an Artifact Registry repository.
3. Builds the image with Cloud Build (``platform/bigquery/cloudbuild.yaml``).
4. Creates or updates ONE Cloud Run Job that runs every command (``runtime/run.py``).
5. Deploys every workflow under ``platform/bigquery/workflows/``.
6. Creates a Cloud Scheduler job for each scheduled workflow, PAUSED. Resume one when you want
   it to run on its own: ``gcloud scheduler jobs resume <name> --location <region>``.

Needs the Google Cloud SDK (``gcloud``), signed in with rights to do the above in the project.
The runtime service account (``compute`` in the deployment target) needs BigQuery Data Editor and
Job User, Storage Object Admin, Run Developer, Workflows Invoker and Logs Writer. The build runs as
it too; this script gives it Artifact Registry Writer on the project's image repository only.
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PLATFORM = HERE.parent                      # platform/bigquery
REPO = PLATFORM.parents[1]                  # the repository root

APIS = (
    "run.googleapis.com", "workflows.googleapis.com", "workflowexecutions.googleapis.com",
    "cloudscheduler.googleapis.com", "artifactregistry.googleapis.com", "cloudbuild.googleapis.com",
    "bigquery.googleapis.com", "storage.googleapis.com",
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
    # The call returns a long-running operation; the agent exists once it is done.
    for _ in range(30):
        if op.get("done", True):
            return
        time.sleep(2)
        poll = urllib.request.Request(f"https://serviceusage.googleapis.com/v1beta1/{op['name']}",
                                      headers={"Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(poll) as resp:
            op = json.loads(resp.read())


def deployed(cfg: dict, name: str, limit: int = 63) -> str:
    """THE deployed name: ``<project>-<env>-<name>``. The job, every workflow and schedule go
    through here, so none collides across projects or environments. Cloud Run job names allow 63
    lowercase letters, digits and hyphens, so ``job=True`` callers get that form."""
    base = f"{cfg['project_name']}-{cfg['environment']}-"
    full = name if name.startswith(base) else base + name
    return full[:limit]


def job_id(cfg: dict) -> str:
    return deployed(cfg, cfg["job"]).lower().replace("_", "-").strip("-")


def load_config(env: str | None) -> dict:
    cfg = json.loads((HERE / "project.json").read_text(encoding="utf-8"))
    envs = cfg.get("environments") or {}
    if env:
        if env not in envs:
            raise SystemExit(f"no environment {env!r} in project.json (have: {', '.join(envs)})")
        cfg = {**cfg, **envs[env], "environment": env}
    return cfg


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default=None, help="an environment in deploy/project.json")
    ap.add_argument("--run", action="store_true", help="after deploying: setup, synthetic seed, the mesh")
    ap.add_argument("--skip-build", action="store_true", help="reuse the image already pushed")
    ap.add_argument("--step", choices=("prerequisites", "app", "all"), default="all",
                    help="prerequisites: APIs, bucket, image repository and IAM (once, by hand); "
                         "app: the image, job, workflows and schedules (what CI runs)")
    args = ap.parse_args()

    cfg = load_config(args.env)
    project, region = cfg["project"], cfg["region"]
    sa, env = cfg["service_account"], cfg["environment"]
    job = job_id(cfg)
    image = f"{region}-docker.pkg.dev/{project}/{cfg['repository']}/{cfg['job']}:{env}"
    gp = ["--project", project]
    bucket = "gs://" + cfg["landing_root"][len("gs://"):].split("/", 1)[0]

    if args.step in ("prerequisites", "all"):
        prerequisites(cfg, project, region, sa, bucket, gp)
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
    app(cfg, args, project, region, sa, job, image, env, gp)


def prerequisites(cfg, project, region, sa, bucket, gp) -> None:
    print("-- APIs")
    sh(["gcloud", "services", "enable", *APIS, *gp])
    # A new project has no Workflows or Scheduler service agent until one is asked for, and
    # deploying a workflow fails with "Workflows service agent does not exist" until then.
    for service in ("workflows.googleapis.com", "cloudscheduler.googleapis.com"):
        ensure_service_agent(project, service)

    print("-- Landing bucket")
    if not exists(["gcloud", "storage", "buckets", "describe", bucket, *gp]):
        sh(["gcloud", "storage", "buckets", "create", bucket, "--location", region, *gp])

    print("-- Artifact Registry")
    if not exists(["gcloud", "artifacts", "repositories", "describe", cfg["repository"], "--location", region, *gp]):
        sh(["gcloud", "artifacts", "repositories", "create", cfg["repository"], "--repository-format", "docker",
            "--location", region, *gp])
    # The build runs as the runtime account (cloudbuild.yaml), so it pushes to this repository.
    sh(["gcloud", "artifacts", "repositories", "add-iam-policy-binding", cfg["repository"], "--location", region,
        "--member", f"serviceAccount:{sa}", "--role", "roles/artifactregistry.writer", "--quiet", *gp], capture=True)


def app(cfg, args, project, region, sa, job, image, env, gp) -> None:
    if not args.skip_build:
        print("-- Build the image (Cloud Build)")
        sh(["gcloud", "builds", "submit", str(REPO), "--config", str(PLATFORM / "cloudbuild.yaml"),
            "--substitutions", f"_IMAGE={image},_SA={sa}", *gp])

    print("-- Cloud Run Job")
    env_vars = f"GCP_PROJECT={project},BQ_LOCATION={cfg['location']},LAKELOGIC_ENV={env}"
    sh(["gcloud", "run", "jobs", "deploy", job, "--image", image, "--region", region,
        "--service-account", sa, "--set-env-vars", env_vars, "--task-timeout", "3600",
        "--max-retries", "0", "--memory", "4Gi", "--cpu", "2", *gp])

    print("-- Workflows")
    wf_env = f"LL_JOB={job},LL_REGION={region}"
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

    print(f"Deployed {cfg.get('project_name', job)} to {project} ({region}), environment {env}.")

    if args.run:
        for step in cfg["run_order"]:
            print(f"-- Run {deployed(cfg, step['name'])}")
            sh(["gcloud", "workflows", "run", deployed(cfg, step["name"]), "--location", region,
                "--data", json.dumps(step.get("data") or {}), *gp])


if __name__ == "__main__":
    main()
