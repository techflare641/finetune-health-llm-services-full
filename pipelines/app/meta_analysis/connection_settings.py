from helpers.settings import settings
from redis import from_url
from redis.backoff import ExponentialBackoff
from redis.exceptions import BusyLoadingError, ConnectionError, TimeoutError
from redis.retry import Retry
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker

# Create redis connection
retry = Retry(ExponentialBackoff(), 3)
redis_connection = from_url(
    settings.REDIS_URL,
    retry=retry,
    retry_on_timeout=True,
    retry_on_error=[BusyLoadingError, ConnectionError, TimeoutError],
)
UPDATES_CHANNEL = settings.META_ANALYSIS_UPDATES_CHANNEL

# DB configuration and setups
DB_USERNAME = settings.DB_USERNAME
DB_PASSWORD = settings.DB_PASSWORD
DB_HOSTNAME = settings.DB_HOSTNAME
DB_NAME = settings.DB_NAME
Base = declarative_base()


def get_engine_and_db():
    db_url = f"postgresql://{DB_USERNAME}:{DB_PASSWORD}@{DB_HOSTNAME}/{DB_NAME}"
    engine = create_engine(db_url)
    SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    db = SessionLocal()
    return engine, db


async def get_async_engine_and_session():
    async_db_url = (
        f"postgresql+asyncpg://{DB_USERNAME}:{DB_PASSWORD}@{DB_HOSTNAME}/{DB_NAME}"
    )
    async_engine = create_async_engine(async_db_url)
    async_session = sessionmaker(
        async_engine, expire_on_commit=False, class_=AsyncSession
    )
    return async_engine, async_session


async def get_db():
    _, async_session = await get_async_engine_and_session()
    async with async_session() as session:
        yield session


engine, db = get_engine_and_db()


def close_connections():
    redis_connection.close()
