from alembic import context
import os
import sys

current_dir = os.path.dirname(os.path.abspath(__file__))
app_path = os.path.abspath(os.path.join(current_dir, "../../../app"))
if app_path not in sys.path:
    sys.path.insert(0, app_path)

from meta_analysis.connection_settings import Base, get_engine_and_db
from meta_analysis.db_models import MetaAnalysisJob, MetaAnalysisReport

target_metadata = Base.metadata

engine, db = get_engine_and_db()

def run_migrations_offline():
    url = engine.url
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online():
    with engine.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)

        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
