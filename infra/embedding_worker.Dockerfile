# infra/embedding_worker.Dockerfile
# Cloud Run service: embedding-worker
# Pub/Sub consumer for generating text-embedding-004 vectors.

FROM python:3.11-slim-bookworm@sha256:0f6686ddd2ccdb042d2b5b15f1cc6f015b2fdf5dc159fcccd9d4ad9d70904898

WORKDIR /app

COPY requirements-runtime.txt .
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r requirements-runtime.txt \
    && pip check \
    && adduser --disabled-password --gecos "" appuser

# Copy only importable worker packages, never the checkout or deployment tooling.
COPY --chown=appuser:appuser config/ config/
COPY --chown=appuser:appuser gateway/ gateway/
COPY --chown=appuser:appuser observability/ observability/
COPY --chown=appuser:appuser repositories/ repositories/
COPY --chown=appuser:appuser schemas/ schemas/
COPY --chown=appuser:appuser utils/ utils/
COPY --chown=appuser:appuser services/__init__.py services/embedding_worker.py services/
USER appuser

ENV PORT=8080 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

# Settings failures must stop startup; the shared observability setup catches them.
# Cloud Run owns the HTTP startup probe. The exec preserves termination signals.
CMD ["sh", "-c", "python -c 'from config.settings import get_settings; get_settings()' && exec uvicorn services.embedding_worker:app --host 0.0.0.0 --port \"${PORT:-8080}\" --workers 1 --log-level info"]
