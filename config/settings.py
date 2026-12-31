"""Ingestion settings and receiver-only Apify token resolution."""

from __future__ import annotations

import json
from collections.abc import Callable
from functools import lru_cache
from typing import Any, Literal

from google.cloud import secretmanager
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Shared ingestion and embedding configuration from environment or local .env."""

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", case_sensitive=False, extra="ignore"
    )

    gcp_project_id: str = Field(..., description="GCP project ID")
    gcp_region: str = Field(default="us-central1", description="Cloud Run / Vertex region")
    bq_dataset: str = Field(default="job_intelligence", description="BigQuery dataset ID")
    bq_location: str = Field(default="US", description="BigQuery dataset location")

    publication_ledger_enabled: bool = Field(
        default=False, description="Enable reviewed BigQuery publication and processing claims"
    )
    publication_lease_seconds: int = Field(default=1800, ge=1200, le=7200)
    publication_worker_timeout_seconds: int = Field(default=300, ge=5, le=600)
    reconciliation_secret: str = Field(default="", exclude=True)
    pubsub_embedding_topic: str = Field(default="job-embedding-queue")

    environment: str = Field(default="development")
    ingestion_log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO"
    )
    apify_ingest_aborted_runs: bool = Field(default=False)
    apify_webhook_secret: str = Field(default="", exclude=True)
    apify_api_token_secret: str = Field(default="apify-api-token")
    apify_api_token: str = Field(default="", exclude=True)
    apify_allowed_actor_ids: list[str] = Field(default_factory=list)

    dedup_window_days: int = Field(default=90, ge=1, le=365)

    @field_validator("bq_location")
    @classmethod
    def bq_location_upper(cls, value: str) -> str:
        return value.upper()

    @field_validator("ingestion_log_level", mode="before")
    @classmethod
    def ingestion_log_level_upper(cls, value: object) -> object:
        return value.upper() if isinstance(value, str) else value

    @field_validator("apify_allowed_actor_ids", mode="before")
    @classmethod
    def parse_allowed_actor_ids(cls, value: object) -> list[str]:
        if isinstance(value, str):
            value = value.strip()
            if not value:
                return []
            if value.startswith("[") and value.endswith("]"):
                try:
                    parsed = json.loads(value)
                    if isinstance(parsed, list):
                        return [str(item).strip() for item in parsed if str(item).strip()]
                except Exception:
                    pass
            return [item.strip() for item in value.split(",") if item.strip()]
        if isinstance(value, (list, tuple, set)):
            return [str(item).strip() for item in value if str(item).strip()]
        return []

    @property
    def is_production(self) -> bool:
        return self.environment.lower() in ("production", "prod")


def _fetch_secret(project_id: str, secret_name: str) -> str:
    """Fetch a token; failures leave protected receiver work unavailable."""
    return _fetch_secret_with_factory(
        project_id, secret_name, secretmanager.SecretManagerServiceClient
    )


def _fetch_secret_with_factory(
    project_id: str, secret_name: str, client_factory: Callable[[], Any]
) -> str:
    """Resolve the approved token with an injectable Secret Manager client."""
    try:
        client = client_factory()
        name = f"projects/{project_id}/secrets/{secret_name}/versions/latest"
        response = client.access_secret_version(request={"name": name})
        return response.payload.data.decode("utf-8").strip()
    except Exception:  # noqa: BLE001
        return ""


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return shared settings without accessing Secret Manager."""
    return Settings()


@lru_cache(maxsize=1)
def get_receiver_settings() -> Settings:
    """Resolve only the Apify token for receiver requests."""
    settings = get_settings()
    if settings.apify_api_token:
        return settings
    return settings.model_copy(
        update={
            "apify_api_token": _fetch_secret(
                settings.gcp_project_id, settings.apify_api_token_secret
            )
        }
    )
