"""BigQuery adapters and ingestion repository protocols."""

from repositories.interfaces import IEmbeddingRepository, IPublicationRepository, IRawJobRepository

__all__ = ["IRawJobRepository", "IPublicationRepository", "IEmbeddingRepository"]
