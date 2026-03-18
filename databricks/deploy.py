"""
Databricks deployment orchestrator.

Responsibilities:
  1. Ensure the workspace directory exists.
  2. Upload notebooks (base64-encoded SOURCE format).
  3. Create the 'sfcc-b2c' secret scope and push SFCC credentials.
  4. Optionally create a scheduled Databricks Job for daily incremental loads.

Run locally:
    python -m databricks.deploy [--jobs]
"""
import argparse
import base64
import json
import logging
import os
import sys
from pathlib import Path

import requests
from dotenv import load_dotenv

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("databricks.deploy")

PROJECT_ROOT = Path(__file__).parent.parent
NOTEBOOKS_DIR = PROJECT_ROOT / "notebooks"

# Workspace destination
WORKSPACE_BASE = (
    "/Workspace/Users/emil.karlsson@husqvarnagroup.com"
    "/salesmanagement/salesforce"
)

NOTEBOOKS_TO_DEPLOY = [
    "bronze_b2c_orders_ingest.py",
    "silver_b2c_orders_transform.py",
    "ref_fx_rates.py",
    "gold_b2c_daily_sales.py",
]

SECRET_SCOPE = "sfcc-b2c"

SFCC_SECRETS = {
    "client-id":     "SFCC_CLIENT_ID",
    "client-secret": "SFCC_CLIENT_SECRET",
    "shortcode":     "SFCC_SHORTCODE",
    "org-id":        "SFCC_ORG_ID",
    "token-url":     "SFCC_TOKEN_URL",
    "scope":         "SFCC_SCOPE",
}


class DatabricksDeployer:
    def __init__(self, host: str, token: str):
        host = host.rstrip("/")
        self.base = host if host.startswith("https://") else f"https://{host}"
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        })

    # ------------------------------------------------------------------
    # Generic helpers
    # ------------------------------------------------------------------

    def _post(self, path: str, payload: dict) -> dict:
        url = f"{self.base}{path}"
        resp = self.session.post(url, json=payload, timeout=30)
        if not resp.ok:
            raise RuntimeError(
                f"POST {path} failed [{resp.status_code}]: {resp.text[:500]}"
            )
        return resp.json() if resp.text else {}

    def _get(self, path: str, params: dict | None = None) -> dict:
        url = f"{self.base}{path}"
        resp = self.session.get(url, params=params or {}, timeout=30)
        if not resp.ok:
            raise RuntimeError(
                f"GET {path} failed [{resp.status_code}]: {resp.text[:500]}"
            )
        return resp.json() if resp.text else {}

    # ------------------------------------------------------------------
    # Workspace
    # ------------------------------------------------------------------

    def ensure_directory(self, path: str) -> None:
        """Create workspace directory (and parents) if it doesn't exist."""
        logger.info("Ensuring workspace directory: %s", path)
        self._post("/api/2.0/workspace/mkdirs", {"path": path})
        logger.info("Directory ready: %s", path)

    def upload_notebook(self, local_path: Path, remote_path: str) -> None:
        """
        Upload a Python notebook in SOURCE format (overwrite if exists).

        The Databricks workspace import API expects base64-encoded content.
        """
        logger.info("Uploading %s → %s", local_path.name, remote_path)
        content = local_path.read_text(encoding="utf-8")
        content_b64 = base64.b64encode(content.encode("utf-8")).decode("utf-8")

        self._post(
            "/api/2.0/workspace/import",
            {
                "path": remote_path,
                "format": "SOURCE",
                "language": "PYTHON",
                "content": content_b64,
                "overwrite": True,
            },
        )
        logger.info("Notebook uploaded: %s", remote_path)

    # ------------------------------------------------------------------
    # Secrets
    # ------------------------------------------------------------------

    def _create_scope_if_missing(self, scope: str) -> None:
        try:
            self._post(
                "/api/2.0/secrets/scopes/create",
                {"scope": scope, "initial_manage_principal": "users"},
            )
            logger.info("Secret scope created: %s", scope)
        except RuntimeError as exc:
            if "RESOURCE_ALREADY_EXISTS" in str(exc):
                logger.info("Secret scope '%s' already exists — skipping.", scope)
            else:
                raise

    def put_secret(self, scope: str, key: str, value: str) -> None:
        self._post(
            "/api/2.0/secrets/put",
            {"scope": scope, "key": key, "string_value": value},
        )
        logger.info("Secret stored: %s/%s", scope, key)

    def provision_secrets(self) -> None:
        """Push all SFCC credentials into the Databricks secret scope."""
        self._create_scope_if_missing(SECRET_SCOPE)
        for secret_key, env_var in SFCC_SECRETS.items():
            value = os.environ.get(env_var, "")
            if not value:
                logger.warning(
                    "Env var %s is empty — skipping secret %s/%s",
                    env_var, SECRET_SCOPE, secret_key,
                )
                continue
            self.put_secret(SECRET_SCOPE, secret_key, value)

    # ------------------------------------------------------------------
    # Jobs API
    # ------------------------------------------------------------------

    def create_daily_job(self, notebook_remote_path: str, cluster_id: str | None = None) -> dict:
        """
        Create (or describe) a Databricks job for daily incremental ingestion.

        If cluster_id is provided, uses an existing cluster; otherwise provisions
        a new ephemeral cluster per run (cheaper for scheduled jobs).

        Schedule: 06:00 UTC daily.
        """
        new_cluster_config = {
            "spark_version": "14.3.x-scala2.12",
            "node_type_id": "Standard_DS3_v2",
            "num_workers": 2,
            "azure_attributes": {
                "first_on_demand": 1,
                "availability": "ON_DEMAND_AZURE",
                "spot_bid_max_price": -1,
            },
            "spark_conf": {
                "spark.databricks.delta.preview.enabled": "true",
                "spark.sql.adaptive.enabled": "true",
            },
        }

        task: dict = {
            "task_key": "bronze_b2c_orders_ingest",
            "notebook_task": {
                "notebook_path": notebook_remote_path,
                "source": "WORKSPACE",
                "base_parameters": {
                    "load_type": "auto",
                    "sites": "all_active",
                },
            },
            "timeout_seconds": 7200,
            "retry_on_timeout": False,
            "max_retries": 1,
            "min_retry_interval_millis": 300000,
        }

        if cluster_id:
            task["existing_cluster_id"] = cluster_id
        else:
            task["new_cluster"] = new_cluster_config

        payload = {
            "name": "SFCC Bronze B2C Orders — Daily Incremental",
            "tasks": [task],
            "schedule": {
                "quartz_cron_expression": "0 0 6 * * ?",
                "timezone_id": "UTC",
                "pause_status": "UNPAUSED",
            },
            "email_notifications": {
                "on_failure": ["emil.karlsson@husqvarnagroup.com"],
                "no_alert_for_skipped_runs": False,
            },
            "tags": {
                "team": "data-engineering",
                "layer": "bronze",
                "source": "sfcc",
            },
            "format": "MULTI_TASK",
        }

        result = self._post("/api/2.1/jobs/create", payload)
        job_id = result.get("job_id")
        logger.info("Databricks Job created: id=%s", job_id)
        return result

    # ------------------------------------------------------------------
    # Full deploy
    # ------------------------------------------------------------------

    def deploy(self, create_job: bool = False, cluster_id: str | None = None) -> None:
        """
        Full deployment sequence:
          1. Create workspace directory
          2. Upload all notebooks
          3. Provision secrets
          4. (Optionally) create scheduled job
        """
        # Step 1 — workspace directory
        self.ensure_directory(WORKSPACE_BASE)

        # Step 2 — notebooks
        deployed_paths = []
        for notebook_file in NOTEBOOKS_TO_DEPLOY:
            local_path = NOTEBOOKS_DIR / notebook_file
            if not local_path.exists():
                logger.error("Notebook not found locally: %s", local_path)
                sys.exit(1)
            notebook_name = notebook_file.replace(".py", "")
            remote_path = f"{WORKSPACE_BASE}/{notebook_name}"
            self.upload_notebook(local_path, remote_path)
            deployed_paths.append(remote_path)

        # Step 3 — secrets
        self.provision_secrets()

        # Step 4 — job (optional)
        if create_job:
            for remote_path in deployed_paths:
                self.create_daily_job(remote_path, cluster_id=cluster_id)

        logger.info("Deployment complete.")
        for p in deployed_paths:
            logger.info("  Notebook: %s", p)


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Deploy SFCC ingestion notebooks to Databricks."
    )
    parser.add_argument(
        "--jobs",
        action="store_true",
        help="Also create a scheduled Databricks Job for daily incremental runs.",
    )
    parser.add_argument(
        "--cluster-id",
        default=None,
        help="Use an existing cluster for the job (optional; new cluster used by default).",
    )
    args = parser.parse_args()

    load_dotenv(PROJECT_ROOT / ".env")

    host = os.environ.get("DATABRICKS_HOST", "")
    token = os.environ.get("DATABRICKS_TOKEN", "")
    if not host or not token:
        logger.error("DATABRICKS_HOST and DATABRICKS_TOKEN must be set in .env")
        sys.exit(1)

    # Ensure SFCC env vars that become secrets are populated
    required_sfcc = ["SFCC_CLIENT_ID", "SFCC_CLIENT_SECRET"]
    missing = [v for v in required_sfcc if not os.environ.get(v)]
    if missing:
        logger.error("Missing required env vars: %s", missing)
        sys.exit(1)

    deployer = DatabricksDeployer(host=host, token=token)
    deployer.deploy(create_job=args.jobs, cluster_id=args.cluster_id)


if __name__ == "__main__":
    main()
