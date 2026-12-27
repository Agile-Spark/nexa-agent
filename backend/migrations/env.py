import os

from alembic import context
from sqlalchemy import create_engine, pool
from sqlalchemy.engine import make_url


def run_migrations() -> None:
    config = context.config
    database_url = (
        config.attributes.get("database_url")
        or os.getenv("DATABASE_URL")
        or config.get_main_option("sqlalchemy.url")
    )
    if not database_url:
        raise RuntimeError("Set DATABASE_URL to a PostgreSQL database.")
    engine = create_engine(
        make_url(database_url).set(drivername="postgresql+psycopg"),
        poolclass=pool.NullPool,
    )
    try:
        with engine.connect() as connection:
            vector_schema = connection.exec_driver_sql(
                """
                SELECT n.nspname FROM pg_extension e
                JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'vector'
                """
            ).scalar_one_or_none()
            if vector_schema is None:
                raise RuntimeError("Install the vector extension before running Alembic.")
            quote = connection.dialect.identifier_preparer.quote_identifier
            connection.exec_driver_sql(
                f"SET search_path TO pg_catalog, {quote(vector_schema)}",
                execution_options={"no_parameters": True},
            )
            version_schema = config.get_main_option("version_table_schema")
            connection.commit()
            context.configure(
                connection=connection,
                version_table_schema=version_schema,
                transaction_per_migration=True,
            )
            # Alembic marks read-only commands such as current as dont_mutate.
            if not context.get_context().opts.get("dont_mutate"):
                connection.exec_driver_sql("SELECT pg_advisory_lock(562949953421385)")
                if not connection.exec_driver_sql(
                    "SELECT 1 FROM pg_namespace WHERE nspname = %(schema)s",
                    {"schema": version_schema},
                ).scalar():
                    connection.exec_driver_sql(
                        f"CREATE SCHEMA {quote(version_schema)}",
                        execution_options={"no_parameters": True},
                    )
                connection.commit()
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


if context.is_offline_mode():
    raise RuntimeError("Nexa database migrations require an online PostgreSQL connection.")
run_migrations()
