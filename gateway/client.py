"""Direct Vertex AI embedding adapter for the ingestion worker."""

from __future__ import annotations

import asyncio
from typing import Any

from google.cloud import aiplatform

from config.settings import get_settings
from schemas.job_models import validate_embedding_vector

_EMBEDDING_MODEL = "text-embedding-004"


async def generate_embedding(text: str) -> list[float]:
    """Generate one 768-dimensional job vector without blocking the event loop."""
    settings = get_settings()
    aiplatform.init(project=settings.gcp_project_id, location=settings.gcp_region)
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, _blocking_embed, text, settings.gcp_project_id)


def _blocking_embed(text: str, project_id: str) -> list[float]:
    """Keep the reviewed Vertex prediction request and region contract unchanged."""
    from google.cloud.aiplatform_v1beta1 import PredictionServiceClient
    from google.cloud.aiplatform_v1beta1.types import PredictRequest
    from google.protobuf import struct_pb2

    client = PredictionServiceClient(
        client_options={"api_endpoint": "us-central1-aiplatform.googleapis.com"}
    )
    endpoint = (
        f"projects/{project_id}/locations/us-central1"
        f"/publishers/google/models/{_EMBEDDING_MODEL}"
    )
    instance = struct_pb2.Value()
    instance.struct_value.fields["content"].string_value = text[:10000]
    request_pb = PredictRequest.pb()()
    request_pb.endpoint = endpoint
    request_pb.instances.add().CopyFrom(instance)
    response = client.predict(request=PredictRequest.wrap(request_pb))
    return _parse_embedding_response(response)


def _parse_embedding_response(response: Any) -> list[float]:
    try:
        values = response.predictions[0]["embeddings"]["values"]
    except (AttributeError, IndexError, KeyError, TypeError):
        raise ValueError("Invalid embedding prediction structure") from None
    return validate_embedding_vector(values)
