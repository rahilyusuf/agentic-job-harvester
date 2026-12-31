"""Protocol compliance for retained ingestion adapters."""

from __future__ import annotations

import inspect
from unittest.mock import MagicMock

import pytest

from repositories.embeddings_repo import EmbeddingRepository
from repositories.interfaces import IEmbeddingRepository, IRawJobRepository, IPublicationRepository
from repositories.publications_repo import PublicationRepository
from repositories.raw_jobs_repo import RawJobRepository


@pytest.fixture
def mock_bq() -> MagicMock:
    client = MagicMock()
    client.query_and_wait.return_value = []
    client.insert_rows_json.return_value = []
    return client


@pytest.mark.unit
def test_raw_jobs_repo_satisfies_protocol(mock_bq: MagicMock) -> None:
    repo = RawJobRepository(bq_client=mock_bq, dataset="test_dataset")
    assert isinstance(repo, IRawJobRepository)


@pytest.mark.unit
def test_embedding_repo_satisfies_protocol(mock_bq: MagicMock) -> None:
    repo = EmbeddingRepository(bq_client=mock_bq, dataset="test_dataset")
    assert isinstance(repo, IEmbeddingRepository)


@pytest.mark.unit
def test_publication_adapter_matches_claim_and_checkpoint_protocol_signatures() -> None:
    for name in ("claim_pending", "check_ownership", "record_outcomes"):
        protocol = inspect.signature(getattr(IPublicationRepository, name))
        adapter = inspect.signature(getattr(PublicationRepository, name))
        assert list(protocol.parameters) == list(adapter.parameters)
        assert adapter.parameters["deadline"].kind is inspect.Parameter.KEYWORD_ONLY
