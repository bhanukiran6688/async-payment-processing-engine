import logging

import aiosqlite
from fastapi import FastAPI

from app.api.routes import router
from app.core.lifecycle import lifespan
from app.utils.config import Settings, get_settings
from app.utils.database import initialize_database
from app.utils.logging import configure_logging

logger = logging.getLogger(__name__)


def create_app() -> FastAPI:
    settings = get_settings()
    configure_logging(settings.log_level)

    app = FastAPI(
        title="Async Payment Processing Engine",
        lifespan=lifespan,
    )
    app.state.settings = settings

    @app.on_event("startup")
    # FEATURE: Async persistence
    async def startup_database() -> None:
        db = await aiosqlite.connect(settings.database_url)
        db.row_factory = aiosqlite.Row
        await initialize_database(db)
        app.state.db = db
        logger.info("database initialized")

    @app.on_event("shutdown")
    # FEATURE: Async persistence
    async def shutdown_database() -> None:
        db = app.state.db
        await db.close()
        logger.info("database connection closed")

    app.include_router(router)
    return app


app = create_app()