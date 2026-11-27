"""
Database session and connection management.
Optimized for high-concurrency SQLite (WAL mode + 60s busy timeout) and resilient cloud PostgreSQL.
"""
from contextlib import contextmanager
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker, Session
from src.config import settings
from src.db.models import Base

# Engine configuration
raw_db_url = settings.db_url
# Ensure relative sqlite URLs resolve to project root
if raw_db_url.startswith("sqlite:///"):
    from pathlib import Path
    path_str = raw_db_url[len("sqlite:///"):]
    p = Path(path_str)
    if not p.is_absolute():
        root_dir = Path(__file__).resolve().parent.parent.parent
        raw_db_url = f"sqlite:///{(root_dir / p).resolve()}"
# Normalize URL prefix for psycopg2 driver (SQLAlchemy 2.x uses psycopg3 by default for postgresql://)
elif raw_db_url.startswith("postgres://"):
    raw_db_url = raw_db_url.replace("postgres://", "postgresql+psycopg2://", 1)
elif raw_db_url.startswith("postgresql://"):
    raw_db_url = raw_db_url.replace("postgresql://", "postgresql+psycopg2://", 1)

engine_kwargs = {
    "echo": False,
    "pool_pre_ping": True,  # Auto-recovers dropped cloud PostgreSQL/Supabase TCP sockets
}
if raw_db_url.startswith("sqlite"):
    engine_kwargs["connect_args"] = {"check_same_thread": False, "timeout": 60.0}
else:
    engine_kwargs["pool_recycle"] = 300
    engine_kwargs["pool_size"] = 5
    engine_kwargs["max_overflow"] = 10

engine = create_engine(raw_db_url, **engine_kwargs)

# Enable SQLite Write-Ahead Logging (WAL), busy_timeout, and foreign keys for multi-process safety
if raw_db_url.startswith("sqlite"):
    @event.listens_for(engine, "connect")
    def set_sqlite_pragma(dbapi_connection, connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=60000")
        cursor.execute("PRAGMA synchronous=NORMAL")
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def init_db():
    """Initializes schema and tables."""
    Base.metadata.create_all(bind=engine)


@contextmanager
def get_db_session():
    """Context manager for database sessions with automatic commit/rollback."""
    session: Session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
