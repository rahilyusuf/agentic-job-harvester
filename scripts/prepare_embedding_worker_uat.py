"""Prepare review artifacts offline. This module cannot provision or deploy."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path
from typing import Any

import sqlglot
import yaml
from sqlglot import exp

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "agentic-job-harvester-v2"
PROJECT_NUMBER = "697483422223"
REGION = "us-central1"
DATASET = "job_intelligence_uat"
SERVICE = "embedding-worker-uat"
RUNTIME = f"{SERVICE}@{PROJECT}.iam.gserviceaccount.com"
DEPLOYER = f"github-uat-deployer@{PROJECT}.iam.gserviceaccount.com"
IMAGE_REPOSITORY = f"{REGION}-docker.pkg.dev/{PROJECT}/job-harvester-uat/embedding-worker"
TABLES = ("raw_job_postings", "job_embeddings")
ENVIRONMENT = {
    "GCP_PROJECT_ID": PROJECT,
    "GCP_REGION": REGION,
    "BQ_DATASET": DATASET,
    "BQ_LOCATION": "US",
    "ENVIRONMENT": "production",
    "ENABLE_DEV_ENDPOINTS": "false",
    "PUBLICATION_LEDGER_ENABLED": "false",
    "PUBSUB_EMBEDDING_TOPIC": "job-embedding-queue-uat",
}

# Exact reviewed environment on the existing UAT revision. Accepted only when
# checking the service immediately before its first cleanup deployment.
LEGACY_ENVIRONMENT = {
    **ENVIRONMENT,
    "LANGFUSE_TRACING_ENABLED": "false",
    "LITELLM_LOCAL_MODEL_COST_MAP": "True",
    "LITELLM_PROXY_BASE_URL": "http://127.0.0.1:9",
    "LITELLM_PROXY_API_KEY": "unused-in-embedding-uat",
    "TELEGRAM_BOT_TOKEN": "unused-in-embedding-uat",
    "E2B_API_KEY": "unused-in-embedding-uat",
    "APIFY_API_TOKEN": "unused-in-embedding-uat",
}

# Safety snapshot of the two approved DDL contracts, not a second schema owner.
# A canonical schema change requires explicit review of this allowlist as well.
EMBEDDING_DESCRIPTION = (
    "Pre-computed 768-dim embeddings for all EMBEDDING_DONE jobs. Used by Tier 1 VECTOR_SEARCH."
)
EXPECTED_DDL = f"""
CREATE TABLE IF NOT EXISTS `{PROJECT}.{DATASET}.raw_job_postings` (
 job_id STRING NOT NULL, source STRING NOT NULL, scraped_at TIMESTAMP NOT NULL,
 job_url STRING NOT NULL, title STRING NOT NULL, company STRING NOT NULL,
 location STRING, description STRING NOT NULL, salary_raw STRING,
 employment_type_raw STRING, posted_at TIMESTAMP, status STRING NOT NULL,
 ats_platform STRING
)
PARTITION BY DATE(scraped_at) CLUSTER BY status, company
OPTIONS (
 description = "Raw job postings as ingested from Apify/n8n scrapers. One row per unique job_id.",
 require_partition_filter = FALSE, partition_expiration_days = 365
);
CREATE TABLE IF NOT EXISTS `{PROJECT}.{DATASET}.job_embeddings` (
 job_id STRING NOT NULL, embedding ARRAY<FLOAT64>, embedded_at TIMESTAMP NOT NULL
)
CLUSTER BY job_id
OPTIONS (
 description = "{EMBEDDING_DESCRIPTION}"
);
"""


class SafetyError(ValueError):
    """The artifact does not match the reviewed UAT boundary."""


def validate_ddl(sql: str) -> None:
    """Require exactly the reviewed CREATE statements, including types/options."""
    if "${" in sql or "__IMAGE_DIGEST__" in sql:
        raise SafetyError("Unresolved substitution in DDL")
    try:
        statements = [
            node
            for node in sqlglot.parse(sql, read="bigquery")
            if node is not None and node.sql(dialect="bigquery", comments=False).strip()
        ]
        expected = [
            node for node in sqlglot.parse(EXPECTED_DDL, read="bigquery") if node is not None
        ]
    except sqlglot.errors.ParseError as error:
        raise SafetyError("DDL cannot be parsed as BigQuery SQL") from error
    if len(statements) != 2:
        raise SafetyError("Exactly two CREATE TABLE statements are required")
    targets = []
    for statement in statements:
        if not isinstance(statement, exp.Create) or statement.args.get("kind") != "TABLE":
            raise SafetyError("Only approved CREATE TABLE statements are allowed")
        for table in statement.find_all(exp.Table):
            target = (table.catalog, table.db, table.name)
            if target not in [(PROJECT, DATASET, name) for name in TABLES]:
                raise SafetyError("Historical or unexpected resource in DDL")
            targets.append(target)
    if targets != [(PROJECT, DATASET, name) for name in TABLES]:
        raise SafetyError("Unexpected table references or order in DDL")
    actual_sql = [node.sql(dialect="bigquery", comments=False) for node in statements]
    expected_sql = [node.sql(dialect="bigquery", comments=False) for node in expected]
    if actual_sql != expected_sql:
        raise SafetyError("DDL schema, statements or options require review")


def render_ddl(root: Path = ROOT) -> str:
    parts = [(root / "sql" / f"{table}.sql").read_text(encoding="utf-8-sig") for table in TABLES]
    sql = "\n".join(parts).replace("${GCP_PROJECT_ID}", PROJECT).replace("${BQ_DATASET}", DATASET)
    validate_ddl(sql)
    return sql


def validate_manifest(manifest: dict[str, Any], *, require_image: bool = False) -> None:
    """Validate the full service contract; no alternative target or env overrides."""
    try:
        metadata = manifest["metadata"]
        annotations = metadata["annotations"]
        template = manifest["spec"]["template"]
        spec = template["spec"]
        containers = spec["containers"]
        container = containers[0]
        env = {entry["name"]: entry["value"] for entry in container["env"]}
        image = container["image"]
        valid_image = re.fullmatch(re.escape(IMAGE_REPOSITORY) + r"@sha256:[0-9a-f]{64}", image)
        valid = (
            manifest["apiVersion"] == "serving.knative.dev/v1"
            and manifest["kind"] == "Service"
            and metadata["name"] == SERVICE
            and str(metadata["namespace"]) == PROJECT_NUMBER
            and set(manifest) == {"apiVersion", "kind", "metadata", "spec"}
            and set(metadata) == {"name", "namespace", "labels", "annotations"}
            and metadata["labels"] == {"environment": "uat", "component": "embedding-worker"}
            and set(manifest["spec"]) == {"template", "traffic"}
            and set(template) == {"metadata", "spec"}
            and set(template["metadata"]) == {"annotations"}
            and annotations
            == {
                "run.googleapis.com/ingress": "internal",
                "run.googleapis.com/minScale": "0",
                "run.googleapis.com/maxScale": "1",
            }
            and template["metadata"]["annotations"]
            == {
                "autoscaling.knative.dev/minScale": "0",
                "autoscaling.knative.dev/maxScale": "1",
                "run.googleapis.com/cpu-throttling": "true",
                "run.googleapis.com/startup-cpu-boost": "false",
            }
            and spec["serviceAccountName"] == RUNTIME
            and spec["containerConcurrency"] == 1
            and spec["timeoutSeconds"] == 300
            and set(spec)
            == {"serviceAccountName", "containerConcurrency", "timeoutSeconds", "containers"}
            and len(containers) == 1
            and set(container) == {"image", "ports", "resources", "startupProbe", "env"}
            and env == ENVIRONMENT
            and len(container["env"]) == len(ENVIRONMENT)
            and all(set(entry) == {"name", "value"} for entry in container["env"])
            and container["resources"]["limits"] == {"cpu": "1", "memory": "1Gi"}
            and container["ports"] == [{"containerPort": 8080}]
            and container["startupProbe"]
            == {
                "httpGet": {"path": "/health", "port": 8080},
                "periodSeconds": 10,
                "timeoutSeconds": 2,
                "failureThreshold": 24,
            }
            and manifest["spec"]["traffic"] == [{"latestRevision": True, "percent": 100}]
            and (valid_image or (not require_image and image == "__IMAGE_DIGEST__"))
        )
    except (KeyError, TypeError, IndexError) as error:
        raise SafetyError("Incomplete or unexpected service manifest") from error
    if not valid:
        raise SafetyError("Service manifest violates the reviewed UAT boundary")


def _valid_exported_ports(ports: Any) -> bool:
    """Allow only the documented Cloud Run defaults on the single UAT port."""
    if not isinstance(ports, list) or len(ports) != 1 or not isinstance(ports[0], dict):
        return False
    port = ports[0]
    return (
        set(port) <= {"containerPort", "name", "protocol"}
        and type(port.get("containerPort")) is int
        and port["containerPort"] == 8080
        and port.get("name", "http1") == "http1"
        and port.get("protocol", "TCP") == "TCP"
    )


def validate_live_service(
    service: dict[str, Any], policy: dict[str, Any], expected_image: str | None = None,
    *, pre_deployment: bool = False,
) -> None:
    """Inspect exported metadata only; this is not an invocation or IAM proof."""
    try:
        metadata = service["metadata"]
        annotations = metadata["annotations"]
        template = service["spec"]["template"]
        spec = template["spec"]
        container = spec["containers"][0]
        status = service["status"]
        probe = container.get("startupProbe", {})
        if any(
            member in ("allUsers", "allAuthenticatedUsers")
            for binding in policy.get("bindings", [])
            for member in binding.get("members", [])
        ):
            raise SafetyError("Public IAM binding detected")
        ready = any(
            item.get("type") == "Ready" and item.get("status") == "True"
            for item in status.get("conditions", [])
        )
        traffic = status.get("traffic", [])
        valid = (
            metadata["name"] == SERVICE
            and str(metadata["namespace"]) == PROJECT_NUMBER
            and annotations.get("run.googleapis.com/ingress") == "internal"
            and annotations.get("run.googleapis.com/invoker-iam-disabled", "false") == "false"
            and annotations.get("run.googleapis.com/scalingMode", "automatic") == "automatic"
            and annotations.get("run.googleapis.com/manualInstanceCount") is None
            and int(annotations.get("run.googleapis.com/minScale", 0)) == 0
            and int(annotations["run.googleapis.com/maxScale"]) == 1
            and int(template["metadata"]["annotations"].get("autoscaling.knative.dev/minScale", 0))
            == 0
            and int(template["metadata"]["annotations"]["autoscaling.knative.dev/maxScale"]) == 1
            and template["metadata"]["annotations"].get("run.googleapis.com/cpu-throttling")
            == "true"
            and template["metadata"]["annotations"].get("run.googleapis.com/startup-cpu-boost")
            == "false"
            and spec["serviceAccountName"] == RUNTIME
            and spec["containerConcurrency"] == 1
            and spec["timeoutSeconds"] == 300
            and len(spec["containers"]) == 1
            and "volumes" not in spec
            and "command" not in container
            and "args" not in container
            and "volumeMounts" not in container
            and len({e["name"] for e in container["env"]}) == len(container["env"])
            and any(
                {e["name"]: e["value"] for e in container["env"]} == allowed
                and len(container["env"]) == len(allowed)
                for allowed in (
                    (ENVIRONMENT, LEGACY_ENVIRONMENT) if pre_deployment else (ENVIRONMENT,)
                )
            )
            and all(set(e) == {"name", "value"} for e in container["env"])
            and container["resources"]["limits"]["cpu"] in ("1", "1000m")
            and container["resources"]["limits"]["memory"] in ("1Gi", "1024Mi")
            and _valid_exported_ports(container["ports"])
            and probe.get("httpGet", {}).get("path") == "/health"
            and probe.get("httpGet", {}).get("port") == 8080
            and probe.get("periodSeconds") == 10
            and probe.get("timeoutSeconds") == 2
            and probe.get("failureThreshold") == 24
            and re.fullmatch(
                re.escape(IMAGE_REPOSITORY) + r"@sha256:[0-9a-f]{64}", container["image"]
            )
            and (expected_image is None or container["image"] == expected_image)
            and ready
            and status["latestReadyRevisionName"] == status["latestCreatedRevisionName"]
            and len(traffic) == 1
            and traffic[0]["percent"] == 100
            and traffic[0]["revisionName"] == status["latestReadyRevisionName"]
            and not traffic[0].get("tag")
        )
    except (KeyError, TypeError, IndexError, ValueError) as error:
        raise SafetyError("Service metadata is incomplete or unsafe") from error
    if not valid:
        raise SafetyError("Live service metadata differs from the approved UAT boundary")


def iam_plan() -> dict[str, Any]:
    """Proposed bindings only. No SDK clients, policy writes or live checks."""
    return {
        "status": "proposal-only; effective IAM requires administrator review",
        "runtime": RUNTIME,
        "runtime_bindings": [
            {"resource": f"projects/{PROJECT}", "role": "roles/bigquery.jobUser"},
            *[
                {
                    "resource": f"projects/{PROJECT}/datasets/{DATASET}/tables/{table}",
                    "role": "roles/bigquery.dataEditor",
                }
                for table in TABLES
            ],
            {
                "resource": f"projects/{PROJECT}",
                "role": f"projects/{PROJECT}/roles/uatEmbeddingPredictor",
            },
        ],
        "vertex_role": {
            "id": "uatEmbeddingPredictor",
            "permissions": ["aiplatform.endpoints.predict", "serviceusage.services.use"],
        },
        "prediction_contract": {
            "client": "google.cloud.aiplatform_v1beta1.PredictionServiceClient",
            "method": "predict",
            "api_endpoint": "us-central1-aiplatform.googleapis.com",
            "model_resource": (
                f"projects/{PROJECT}/locations/{REGION}/publishers/google/models/text-embedding-004"
            ),
            "dimensions": 768,
            "live_inference_verified": False,
        },
        "operation_permissions": {
            "raw SELECT / embedding SELECT": ["bigquery.jobs.create", "bigquery.tables.getData"],
            "raw status UPDATE, including failure reset": [
                "bigquery.jobs.create",
                "bigquery.tables.getData",
                "bigquery.tables.updateData",
            ],
            "embedding MERGE, UPDATE and INSERT branches": [
                "bigquery.jobs.create",
                "bigquery.tables.getData",
                "bigquery.tables.updateData",
            ],
            "shared raw adapter insert_rows_json (not invoked by worker)": [
                "bigquery.tables.updateData"
            ],
            "table metadata": ["bigquery.tables.get"],
        },
        "deployer": DEPLOYER,
        "deployer_bindings": [
            {
                "resource": f"projects/{PROJECT}/locations/{REGION}/repositories/job-harvester-uat",
                "role": "roles/artifactregistry.writer",
            },
            {"resource": RUNTIME, "role": "roles/iam.serviceAccountUser"},
            {
                "resource": f"projects/{PROJECT}/locations/{REGION}/services/{SERVICE}",
                "role": "roles/run.developer",
                "requires": "separately approved operator bootstrap",
            },
        ],
        "excluded": [
            "Pub/Sub provisioning or access",
            "Secret Manager access",
            "Firestore access",
            "historical dataset grants",
            "publication ledger",
            "service-account keys",
        ],
    }


def prepare(output: Path, image: str | None = None, root: Path = ROOT) -> None:
    sql = render_ddl(root)
    manifest_path = root / "infra/uat/embedding-worker.yaml"
    manifest = yaml.safe_load(manifest_path.read_text())
    if image is not None:
        manifest["spec"]["template"]["spec"]["containers"][0]["image"] = image
    validate_manifest(manifest, require_image=image is not None)
    if output.exists():
        raise SafetyError(
            "Output already exists; preserve reviewed artifacts and use a new directory"
        )
    sources = [
        "sql/raw_job_postings.sql",
        "sql/job_embeddings.sql",
        "infra/uat/embedding-worker.yaml",
        "requirements-runtime.txt",
        "infra/embedding_worker.Dockerfile",
        "scripts/prepare_embedding_worker_uat.py",
        ".github/workflows/uat.yml",
        ".dockerignore",
        "requirements.txt",
        "requirements-ci.in",
        "requirements-ci.txt",
        "services/embedding_worker.py",
        "config/settings.py",
        "gateway/client.py",
        "repositories/raw_jobs_repo.py",
        "repositories/embeddings_repo.py",
        "schemas/job_models.py",
    ]
    source_hashes = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest() for name in sources
    }
    files = {
        "bigquery.sql": sql,
        "embedding-worker.yaml": yaml.safe_dump(manifest, sort_keys=False),
        "iam-plan.json": json.dumps(iam_plan(), indent=2) + "\n",
        "worker.env": "".join(f"{key}={value}\n" for key, value in ENVIRONMENT.items()),
    }
    hashes = {name: hashlib.sha256(value.encode()).hexdigest() for name, value in files.items()}
    files["review.json"] = (
        json.dumps(
            {
                "project": PROJECT,
                "dataset": DATASET,
                "service": SERVICE,
                "provisioned": False,
                "deployed": False,
                "source_sha256": source_hashes,
                "artifact_sha256": hashes,
            },
            indent=2,
        )
        + "\n"
    )
    output.mkdir(parents=True)
    for name, value in files.items():
        with (output / name).open("x", encoding="utf-8", newline="\n") as handle:
            handle.write(value)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--output-dir", type=Path)
    mode.add_argument("--check-service", type=Path, help="Read exported service JSON offline")
    parser.add_argument("--check-policy", type=Path, help="Read exported IAM policy JSON offline")
    parser.add_argument(
        "--image", help="Full immutable UAT registry reference, optional for review"
    )
    parser.add_argument(
        "--pre-deployment", action="store_true",
        help="Allow only the exact reviewed legacy or new env before services replace",
    )
    args = parser.parse_args()
    try:
        if args.pre_deployment and (not args.check_service or args.image is not None):
            raise SafetyError("Legacy compatibility is only for pre-deployment metadata checks")
        if args.check_service:
            if not args.check_policy:
                raise SafetyError("Service verification requires an exported IAM policy")
            validate_live_service(
                json.loads(args.check_service.read_text()),
                json.loads(args.check_policy.read_text()),
                args.image,
                pre_deployment=args.pre_deployment,
            )
            print("UAT service metadata verified; embedding processing remains unverified.")
            return 0
        prepare(args.output_dir, args.image)
    except (SafetyError, OSError) as error:
        parser.exit(1, f"Artifact preparation stopped: {error}\n")
    print(f"Offline review artifacts: {args.output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
