# Cloud Run Apify receiver image. This phase builds only; it does not deploy.
FROM python:3.11-slim-bookworm@sha256:0f6686ddd2ccdb042d2b5b15f1cc6f015b2fdf5dc159fcccd9d4ad9d70904898

WORKDIR /app
COPY requirements-runtime.txt .
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r requirements-runtime.txt \
    && pip check \
    && adduser --disabled-password --gecos "" appuser

COPY --chown=appuser:appuser config/ config/
COPY --chown=appuser:appuser observability/ observability/
COPY --chown=appuser:appuser repositories/ repositories/
COPY --chown=appuser:appuser schemas/ schemas/
COPY --chown=appuser:appuser utils/ utils/
COPY --chown=appuser:appuser services/__init__.py services/apify_receiver.py services/ingestion_publications.py services/publication_dispatcher.py services/
COPY --chown=appuser:appuser services/normalizers/ services/normalizers/

USER appuser
ENV PORT=8080 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
CMD ["sh", "-c", "exec uvicorn services.apify_receiver:app --host 0.0.0.0 --port \"${PORT:-8080}\" --workers 1 --log-level info"]
