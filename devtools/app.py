"""Local composition with production handlers and protected diagnostic routes."""

from fastapi import FastAPI
from fastapi.routing import APIRoute

from devtools.config import endpoints_enabled


def create_app(base: FastAPI | None = None) -> FastAPI:
    if base is None:
        from services.apify_receiver import app as base
    app = FastAPI(
        title="Job Harvester local development",
        middleware=list(base.user_middleware),
    )
    # Reuse production handlers unchanged. Their webhook and reconciliation routes
    # retain authentication, BigQuery writes, publication and recovery side effects.
    # Local startup does not run the receiver's Secret Manager lookup.
    app.router.routes.extend(route for route in base.router.routes if isinstance(route, APIRoute))
    if endpoints_enabled():
        from devtools.config import DevConfig
        from devtools.router import router

        DevConfig.from_environment()  # Enabled but missing credentials fails startup.
        app.include_router(router)
    return app
