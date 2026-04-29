"""Database access for the API.

Uses SQLAlchemy 2.0 async style + asyncpg for non-blocking I/O.
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine


DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql+asyncpg://trading:trading@postgres:5432/trading",
)


_engine = create_async_engine(DATABASE_URL, pool_pre_ping=True, echo=False)
_session_factory = async_sessionmaker(_engine, expire_on_commit=False, class_=AsyncSession)


@asynccontextmanager
async def session() -> AsyncIterator[AsyncSession]:
    async with _session_factory() as s:
        yield s


async def ping() -> bool:
    """Return True if Postgres is reachable."""
    from sqlalchemy import text
    try:
        async with _engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
    except Exception:  # noqa: BLE001
        return False


async def shutdown() -> None:
    await _engine.dispose()
