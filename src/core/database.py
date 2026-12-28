from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.core.config import get_settings

_settings = get_settings()

engine = create_async_engine(
    _settings.database_url,
    pool_size=_settings.db_pool_size,
    max_overflow=_settings.db_max_overflow,
    isolation_level=_settings.db_isolation_level,
    pool_pre_ping=True,
)

SessionFactory = async_sessionmaker(engine, expire_on_commit=False)

if _settings.read_database_url:
    read_engine = create_async_engine(
        _settings.read_database_url,
        pool_size=_settings.db_pool_size,
        max_overflow=_settings.db_max_overflow,
        isolation_level=_settings.db_isolation_level,
        pool_pre_ping=True,
    )
    ReadSessionFactory = async_sessionmaker(read_engine, expire_on_commit=False)
else:
    read_engine = engine
    ReadSessionFactory = SessionFactory


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionFactory() as session:
        yield session


async def get_read_session() -> AsyncIterator[AsyncSession]:
    async with ReadSessionFactory() as session:
        yield session
