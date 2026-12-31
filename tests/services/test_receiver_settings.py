"""Receiver-only Apify token resolution without live Secret Manager access."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from config import settings


@pytest.fixture(autouse=True)
def isolated_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setitem(settings.Settings.model_config, "env_file", None)
    monkeypatch.setenv("GCP_PROJECT_ID", "test-project")
    monkeypatch.setenv("APIFY_API_TOKEN", "")
    settings.get_receiver_settings.cache_clear()
    settings.get_settings.cache_clear()
    yield
    settings.get_receiver_settings.cache_clear()
    settings.get_settings.cache_clear()


def test_existing_environment_token_needs_no_secret_lookup(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APIFY_API_TOKEN", "environment-token")
    forbidden = Mock(side_effect=AssertionError("Secret Manager must not be used"))
    monkeypatch.setattr(settings, "_fetch_secret", forbidden)

    assert settings.get_settings().apify_api_token == "environment-token"
    assert settings.get_receiver_settings().apify_api_token == "environment-token"
    forbidden.assert_not_called()


def test_missing_token_remains_unavailable_after_receiver_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lookup = Mock(return_value="")
    monkeypatch.setattr(settings, "_fetch_secret", lookup)

    shared = settings.get_settings()
    assert shared.apify_api_token == ""
    lookup.assert_not_called()
    receiver = settings.get_receiver_settings()
    assert receiver.apify_api_token == ""
    assert shared.apify_api_token == ""
    assert settings.get_receiver_settings() is receiver
    lookup.assert_called_once_with("test-project", "apify-api-token")


def test_successful_secret_manager_lookup_is_receiver_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = Mock()
    client.access_secret_version.return_value = SimpleNamespace(
        payload=SimpleNamespace(data=b"resolved-token \n")
    )
    construct = Mock(return_value=client)
    monkeypatch.setattr(
        settings, "_fetch_secret",
        lambda project, name: settings._fetch_secret_with_factory(project, name, construct),
    )

    shared = settings.get_settings()
    construct.assert_not_called()
    receiver = settings.get_receiver_settings()
    assert receiver.apify_api_token == "resolved-token"
    assert shared.apify_api_token == ""
    construct.assert_called_once_with()
    client.access_secret_version.assert_called_once_with(
        request={"name": "projects/test-project/secrets/apify-api-token/versions/latest"}
    )


@pytest.mark.parametrize("failure_point", ["constructor", "access"])
def test_failed_secret_manager_lookup_does_not_supply_token(
    monkeypatch: pytest.MonkeyPatch, failure_point: str,
) -> None:
    client = Mock()
    construct = Mock(return_value=client)
    if failure_point == "constructor":
        construct.side_effect = RuntimeError("unavailable")
    else:
        client.access_secret_version.side_effect = RuntimeError("unavailable")
    monkeypatch.setattr(
        settings, "_fetch_secret",
        lambda project, name: settings._fetch_secret_with_factory(project, name, construct),
    )

    shared = settings.get_settings()
    assert settings.get_receiver_settings().apify_api_token == ""
    assert shared.apify_api_token == ""
    construct.assert_called_once_with()
    if failure_point == "access":
        client.access_secret_version.assert_called_once()
