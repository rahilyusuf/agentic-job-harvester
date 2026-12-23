"""Exercise UAT resource and credential boundaries without live dependencies."""

from __future__ import annotations

import copy
import json
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, NoReturn
from unittest.mock import AsyncMock

import pytest
import yaml

from scripts import prepare_embedding_worker_uat as uat

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

    from config.settings import Settings


def manifest() -> dict[str, Any]:
    return yaml.safe_load((uat.ROOT / "infra/uat/embedding-worker.yaml").read_text())


def test_ddl_accepts_only_the_two_reviewed_contracts() -> None:
    sql = uat.render_ddl()
    uat.validate_ddl(sql)
    assert "ARRAY<FLOAT64> NOT NULL" not in sql
    assert "${" not in sql


@pytest.mark.parametrize(
    "change",
    [
        lambda sql: sql.replace("job_intelligence_uat", "job_intelligence"),
        lambda sql: sql.replace(uat.PROJECT, "different-project"),
        lambda sql: sql + "\nDROP TABLE `project.dataset.table`;",
        lambda sql: sql.replace("job_embeddings`", "unexpected`"),
        lambda sql: sql.replace("ARRAY<FLOAT64>", "ARRAY<FLOAT64> NOT NULL"),
        lambda sql: sql.replace("partition_expiration_days = 365", "partition_expiration_days = 1"),
        lambda sql: sql.replace("CLUSTER BY job_id", "AS SELECT * FROM `job_intelligence.jobs`"),
    ],
)
def test_ddl_rejects_resource_or_contract_drift(change: Callable[[str], str]) -> None:
    with pytest.raises(uat.SafetyError):
        uat.validate_ddl(change(uat.render_ddl()))


@pytest.mark.parametrize(
    "change",
    [
        lambda m: m["metadata"].update(name="embedding-worker"),
        lambda m: m["metadata"]["annotations"].update({"run.googleapis.com/ingress": "all"}),
        lambda m: m["metadata"]["annotations"].update(
            {"run.googleapis.com/invoker-iam-disabled": "true"}
        ),
        lambda m: m["spec"]["template"]["spec"].update(serviceAccountName=uat.DEPLOYER),
        lambda m: m["spec"]["template"]["spec"].update(containerConcurrency=80),
        lambda m: m["spec"]["template"]["spec"]["containers"][0].update(command=["sh"]),
        lambda m: m["spec"]["template"]["spec"]["containers"][0]["env"][2].update(
            value="job_intelligence"
        ),
        lambda m: m["spec"]["template"]["spec"]["containers"][0]["env"][0].update(valueFrom={}),
    ],
)
def test_manifest_rejects_authentication_and_environment_drift(
    change: Callable[[dict[str, Any]], None],
) -> None:
    value = manifest()
    change(value)
    with pytest.raises(uat.SafetyError):
        uat.validate_manifest(value)


@pytest.mark.parametrize(
    "image",
    [
        uat.IMAGE_REPOSITORY + ":latest",
        "us-central1-docker.pkg.dev/other/registry/worker@sha256:" + "a" * 64,
        uat.IMAGE_REPOSITORY + "@sha256:bad",
    ],
)
def test_manifest_rejects_unreviewed_image_references(image: str) -> None:
    value = manifest()
    value["spec"]["template"]["spec"]["containers"][0]["image"] = image
    with pytest.raises(uat.SafetyError):
        uat.validate_manifest(value, require_image=True)


def test_preparation_is_offline_and_preserves_existing_review(tmp_path: Path) -> None:
    output = tmp_path / "review"
    image = uat.IMAGE_REPOSITORY + "@sha256:" + "a" * 64
    uat.prepare(output, image)
    review = json.loads((output / "review.json").read_text())
    assert not review["provisioned"] and not review["deployed"]
    before = (output / "bigquery.sql").read_bytes()
    with pytest.raises(uat.SafetyError, match="already exists"):
        uat.prepare(output, image)
    assert (output / "bigquery.sql").read_bytes() == before


def test_iam_plan_scopes_data_and_prediction_permissions() -> None:
    plan = uat.iam_plan()
    data = [b for b in plan["runtime_bindings"] if b["role"] == "roles/bigquery.dataEditor"]
    assert {b["resource"] for b in data} == {
        f"projects/{uat.PROJECT}/datasets/{uat.DATASET}/tables/{table}" for table in uat.TABLES
    }
    assert set(plan["vertex_role"]["permissions"]) == {
        "aiplatform.endpoints.predict",
        "serviceusage.services.use",
    }
    assert plan["prediction_contract"]["model_resource"].endswith(
        "/locations/us-central1/publishers/google/models/text-embedding-004"
    )
    assert not plan["prediction_contract"]["live_inference_verified"]
    assert "roles/owner" not in json.dumps(plan) and "roles/editor" not in json.dumps(plan)


def test_prediction_contract_matches_existing_sdk_request(monkeypatch: pytest.MonkeyPatch) -> None:
    from google.cloud import aiplatform_v1beta1

    from gateway import client as gateway
    from tests.services.test_embedding_offline import VECTOR, response_with

    captured: dict[str, Any] = {}

    def predict(*, request: Any) -> Any:
        captured["request"] = request
        return response_with({"embeddings": {"values": VECTOR}})

    def client(**kwargs: Any) -> SimpleNamespace:
        captured["options"] = kwargs
        return SimpleNamespace(predict=predict)

    monkeypatch.setattr(aiplatform_v1beta1, "PredictionServiceClient", client)
    assert gateway._blocking_embed("synthetic UAT input", uat.PROJECT) == VECTOR
    contract = uat.iam_plan()["prediction_contract"]
    assert captured["request"].endpoint == contract["model_resource"]
    assert captured["options"]["client_options"]["api_endpoint"] == contract["api_endpoint"]
    assert len(captured["request"].instances) == 1


@pytest.fixture
def worker_settings(monkeypatch: pytest.MonkeyPatch) -> Iterator[Settings]:
    from config import settings

    def forbidden(*args: Any, **kwargs: Any) -> NoReturn:
        pytest.fail("Unrelated integration or secret access attempted")

    for name, value in uat.ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(settings, "_fetch_secret", forbidden)
    settings.get_settings.cache_clear()
    result = settings.get_settings()
    assert result.is_production and result.bq_dataset == uat.DATASET
    assert not result.publication_ledger_enabled
    yield result
    settings.get_settings.cache_clear()


async def test_placeholder_startup_does_not_construct_clients_or_other_routes(
    worker_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from google.cloud import aiplatform_v1beta1, bigquery, secretmanager

    from observability import setup
    from services import embedding_worker as worker

    def forbidden(*args: Any, **kwargs: Any) -> NoReturn:
        pytest.fail("Cloud/telemetry client constructed during startup")

    monkeypatch.setattr(bigquery, "Client", forbidden)
    monkeypatch.setattr(aiplatform_v1beta1, "PredictionServiceClient", forbidden)
    monkeypatch.setattr(secretmanager, "SecretManagerServiceClient", forbidden)
    monkeypatch.setattr(setup, "get_client", forbidden)
    async with worker.lifespan(worker.app):
        assert await worker.health() == {"status": "ok"}
    business_routes = {
        (route.path, method)
        for route in worker.app.routes
        for method in getattr(route, "methods", set())
        if route.path not in ("/openapi.json", "/docs", "/docs/oauth2-redirect", "/redoc")
    }
    assert business_routes == {("/health", "GET"), ("/", "POST")}
    assert setup.get_langfuse() is None


def test_placeholders_do_not_bypass_production_webhook_auth(worker_settings: Settings) -> None:
    from fastapi import HTTPException
    from starlette.requests import Request

    from services.apify_receiver import _authenticate_webhook

    # Placeholders are not an authentication mechanism. The worker relies on
    # Cloud Run IAM; the unrelated receiver still fails closed without its secret.
    with pytest.raises(HTTPException) as result:
        _authenticate_webhook(Request({"type": "http", "headers": []}), b"{}", worker_settings)
    assert result.value.status_code == 500


@pytest.mark.parametrize("provider_failure", [False, True])
async def test_actual_worker_queries_never_reference_historical_tables(
    worker_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    provider_failure: bool,
) -> None:
    from google.cloud import bigquery

    from repositories.raw_jobs_repo import RawJobRepository
    from services import embedding_worker as worker
    from tests.services.test_embedding_worker import _make_dummy_job

    calls = []
    inserts = []
    job = _make_dummy_job("synthetic-uat")

    def query(sql: str, *, job_config: bigquery.QueryJobConfig) -> list[Any]:
        calls.append((sql, job_config))
        if "SELECT *" in sql:
            return [job.model_dump()]
        if "SELECT COUNT" in sql:
            return [SimpleNamespace(cnt=0)]
        return []

    def insert(table: str, rows: list[dict[str, Any]]) -> list[Any]:
        inserts.append(table)
        return []

    fake = SimpleNamespace(query_and_wait=query, insert_rows_json=insert)
    monkeypatch.setattr(bigquery, "Client", lambda **kwargs: fake)
    prediction = (
        AsyncMock(side_effect=RuntimeError("synthetic failure"))
        if provider_failure
        else AsyncMock(return_value=[0.125] * 768)
    )
    monkeypatch.setattr(worker, "generate_embedding", prediction)
    if provider_failure:
        with pytest.raises(RuntimeError, match="synthetic failure"):
            await worker._process_job(job.job_id)
    else:
        await worker._process_job(job.job_id)
        merge = next(sql for sql, _ in calls if "MERGE" in sql)
        assert "WHEN MATCHED" in merge and "WHEN NOT MATCHED" in merge
        assert "INSERT" in merge and "UPDATE SET" in merge
    statuses = [
        p.value for _, config in calls for p in config.query_parameters if p.name == "status"
    ]
    assert statuses == ["EMBEDDING_QUEUED", "NEW_RAW" if provider_failure else "EMBEDDING_DONE"]
    await RawJobRepository().insert_job(job)
    assert inserts == [f"{uat.PROJECT}.{uat.DATASET}.raw_job_postings"]
    for sql, _ in calls:
        for table in uat.sqlglot.parse_one(sql, read="bigquery").find_all(uat.exp.Table):
            assert (table.catalog, table.db, table.name) in [
                (uat.PROJECT, uat.DATASET, name) for name in uat.TABLES
            ]


def test_live_metadata_rejects_public_policy_even_when_ready() -> None:
    value = manifest()
    value["spec"]["template"]["spec"]["containers"][0]["image"] = (
        uat.IMAGE_REPOSITORY + "@sha256:" + "a" * 64
    )
    value["status"] = {
        "conditions": [{"type": "Ready", "status": "True"}],
        "latestReadyRevisionName": "uat-001",
        "latestCreatedRevisionName": "uat-001",
        "traffic": [{"revisionName": "uat-001", "percent": 100}],
    }
    uat.validate_live_service(value, {})
    for member in ("allUsers", "allAuthenticatedUsers"):
        with pytest.raises(uat.SafetyError):
            uat.validate_live_service(
                copy.deepcopy(value),
                {"bindings": [{"role": "roles/run.invoker", "members": [member]}]},
            )


@pytest.mark.parametrize(
    "port",
    [
        {"containerPort": 8080},
        {"containerPort": 8080, "name": "http1"},
        {"containerPort": 8080, "protocol": "TCP"},
        {"containerPort": 8080, "name": "http1", "protocol": "TCP"},
    ],
)
def test_live_metadata_accepts_documented_port_defaults(port: dict[str, Any]) -> None:
    value = manifest()
    value["spec"]["template"]["spec"]["containers"][0]["image"] = (
        uat.IMAGE_REPOSITORY + "@sha256:" + "a" * 64
    )
    value["spec"]["template"]["spec"]["containers"][0]["ports"] = [port]
    value["status"] = {
        "conditions": [{"type": "Ready", "status": "True"}],
        "latestReadyRevisionName": "uat-001",
        "latestCreatedRevisionName": "uat-001",
        "traffic": [{"revisionName": "uat-001", "percent": 100}],
    }
    uat.validate_live_service(value, {})


@pytest.mark.parametrize(
    "ports",
    [
        [],
        [{"containerPort": 8081}],
        [{"containerPort": "8080"}],
        [{"containerPort": 8080, "name": "h2c"}],
        [{"containerPort": 8080, "protocol": "UDP"}],
        [{"containerPort": 8080, "name": None}],
        [{"containerPort": 8080, "protocol": None}],
        [{"containerPort": 8080, "extra": "value"}],
        [{"containerPort": 8080}, {"containerPort": 8080}],
    ],
)
def test_live_metadata_rejects_unreviewed_ports(ports: list[dict[str, Any]]) -> None:
    value = manifest()
    value["spec"]["template"]["spec"]["containers"][0]["image"] = (
        uat.IMAGE_REPOSITORY + "@sha256:" + "a" * 64
    )
    value["spec"]["template"]["spec"]["containers"][0]["ports"] = ports
    value["status"] = {
        "conditions": [{"type": "Ready", "status": "True"}],
        "latestReadyRevisionName": "uat-001",
        "latestCreatedRevisionName": "uat-001",
        "traffic": [{"revisionName": "uat-001", "percent": 100}],
    }
    with pytest.raises(uat.SafetyError):
        uat.validate_live_service(value, {})
