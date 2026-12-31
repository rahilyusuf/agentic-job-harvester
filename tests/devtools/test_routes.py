import os
import subprocess
import sys

import httpx
import pytest
from fastapi import FastAPI



@pytest.mark.parametrize("environment", [None, "", "production", "prod", "staging", "unknown"])
def test_routes_absent_outside_explicit_development(configured, monkeypatch, environment):
    from devtools.app import create_app

    if environment is None:
        monkeypatch.delenv("ENVIRONMENT")
    else:
        monkeypatch.setenv("ENVIRONMENT", environment)
    app = create_app(FastAPI())
    assert not any(path.startswith("/dev") for path in app.openapi()["paths"])


@pytest.mark.parametrize("flag", [None, "", "false", "1", "TRUE"])
def test_routes_absent_unless_flag_is_true(configured, monkeypatch, flag):
    from devtools.app import create_app

    if flag is None:
        monkeypatch.delenv("ENABLE_DEV_ENDPOINTS")
    else:
        monkeypatch.setenv("ENABLE_DEV_ENDPOINTS", flag)
    assert not any(path.startswith("/dev") for path in create_app(FastAPI()).openapi()["paths"])


def test_cloud_run_cannot_enable_local_tools(configured, monkeypatch):
    from devtools.app import create_app

    monkeypatch.setenv("K_SERVICE", "production-receiver")
    assert "/dev/health" not in create_app(FastAPI()).openapi()["paths"]


def test_enabled_without_secret_fails_startup(configured, monkeypatch):
    from devtools.app import create_app

    monkeypatch.delenv("DEV_AUTH_SECRET")
    with pytest.raises(ValueError):
        create_app(FastAPI())


@pytest.mark.asyncio
async def test_openapi_and_preview_are_local_only(app, configured, fake_cloud):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        schema = (await client.get("/openapi.json")).json()
        assert {path for path in schema["paths"] if path.startswith("/dev")} == {
            "/dev/health",
            "/dev/gcp/status",
            "/dev/ingestion/preview",
            "/dev/pubsub/status",
        }
        assert (await client.get("/health")).json() == {"status": "ok"}
        assert (await client.get("/dev/health", headers=configured)).status_code == 200
        result = await client.post("/dev/ingestion/preview", headers=configured, json={})
        second = await client.post("/dev/ingestion/preview", headers=configured, json={})
        assert result.status_code == 200
        body = result.json()
        assert body == second.json()
        assert (
            body["received"],
            body["normalized"],
            body["unique"],
            body["in_batch_duplicates"],
        ) == (215, 215, 113, 102)
        assert body["rejected"] == 0
        assert len(body["selected"]) == 3
        assert len({job["job_id"] for job in body["selected"]}) == 3
    fake_cloud.constructor.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("path,method", [
    ("/dev/gcp/status", "get"),
    ("/dev/pubsub/status", "get"),
    ("/dev/ingestion/preview", "post"),
])
async def test_read_only_routes_require_dev_token(app, fake_cloud, path, method):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        result = (
            await client.post(path, json={}) if method == "post" else await client.get(path)
        )
    assert result.status_code == 401
    fake_cloud.constructor.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [0, 4, 100, -1, True, "3"])
async def test_preview_limits_rejected_before_cloud_use(app, configured, fake_cloud, limit):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        result = await client.post("/dev/ingestion/preview", headers=configured, json={"limit": limit})
    assert result.status_code == 422
    fake_cloud.constructor.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("key", [
    "GCP_PROJECT_ID", "BQ_DATASET", "BQ_LOCATION",
    "PUBSUB_EMBEDDING_TOPIC", "DEV_PUBSUB_SUBSCRIPTION",
])
async def test_wrong_status_configuration_rejected(app, configured, fake_cloud, monkeypatch, key):
    monkeypatch.setenv(key, "not-allowed")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        result = await client.get("/dev/gcp/status", headers=configured)
    assert result.status_code == 409
    fake_cloud.constructor.assert_not_called()


@pytest.mark.asyncio
async def test_removed_execute_route_is_not_registered(app, configured, fake_cloud):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        result = await client.post("/dev/ingestion/execute", headers=configured, json={})
    assert result.status_code == 404
    fake_cloud.constructor.assert_not_called()


@pytest.mark.asyncio
async def test_runtime_disable_blocks_existing_registered_routes(app, configured, monkeypatch):
    monkeypatch.setenv("ENVIRONMENT", "production")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        assert (await client.get("/dev/health", headers=configured)).status_code == 404


@pytest.mark.asyncio
async def test_disabled_routes_are_not_accessible(configured, monkeypatch):
    from devtools.app import create_app

    monkeypatch.delenv("ENABLE_DEV_ENDPOINTS")
    app = create_app(FastAPI())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        assert (await client.get("/dev/health", headers=configured)).status_code == 404
        assert (
            await client.post(
                "/dev/ingestion/execute", headers=configured, json={}
            )
        ).status_code == 404


@pytest.mark.asyncio
async def test_remote_client_is_denied(app, configured, fake_cloud):
    transport = httpx.ASGITransport(app=app, client=("203.0.113.10", 12345))
    async with httpx.AsyncClient(transport=transport, base_url="http://local") as client:
        assert (await client.get("/dev/gcp/status", headers=configured)).status_code == 403
    fake_cloud.constructor.assert_not_called()


@pytest.mark.asyncio
async def test_status_endpoints_are_metadata_only(app, configured, fake_cloud):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        assert (await client.get("/dev/gcp/status", headers=configured)).status_code == 200
        assert (await client.get("/dev/pubsub/status", headers=configured)).status_code == 200
    fake_cloud.gcp_status.assert_awaited_once()
    fake_cloud.pubsub_status.assert_awaited_once()


@pytest.mark.asyncio
async def test_body_cannot_override_resources(app, configured, fake_cloud):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        result = await client.post(
            "/dev/ingestion/preview",
            headers=configured,
            json={"project": "arbitrary"},
        )
    assert result.status_code == 422


def test_local_app_reuses_actual_production_handlers(configured):
    from devtools.app import create_app
    from services.apify_receiver import apify_webhook

    app = create_app()
    assert "/webhook/apify" in app.openapi()["paths"]
    assert any(getattr(route, "endpoint", None) is apify_webhook for route in app.routes)


def test_production_import_never_imports_devtools():
    script = """
import os, sys, importlib.abc, socket
class NoDevTools(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'devtools' or fullname.startswith('devtools.'):
            raise AssertionError('Production imported development tooling')
sys.meta_path.insert(0, NoDevTools())
def no_network(*args, **kwargs):
    raise AssertionError('Network forbidden during production import check')
socket.socket.connect = no_network
socket.socket.connect_ex = no_network
from services.apify_receiver import app
assert not any(p.startswith('/dev') for p in app.openapi()['paths'])
assert '/webhook/apify' in app.openapi()['paths']
"""
    environment = {
        key: value
        for key, value in os.environ.items()
        if key in ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP")
    }
    environment.update(ENVIRONMENT="production", ENABLE_DEV_ENDPOINTS="true")
    result = subprocess.run(
        [sys.executable, "-X", "utf8", "-B", "-c", script],
        env=environment,
        capture_output=True,
        timeout=90,
    )
    assert result.returncode == 0, result.stderr.decode("utf-8", errors="replace")
