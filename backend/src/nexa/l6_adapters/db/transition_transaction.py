from contextvars import ContextVar

from psycopg import AsyncConnection
from psycopg.rows import DictRow

transition_transaction: ContextVar[tuple[str, AsyncConnection[DictRow]] | None] = ContextVar(
    "transition_transaction", default=None
)


def transition_connection(database_url: str) -> AsyncConnection[DictRow] | None:
    transaction = transition_transaction.get()
    if transaction is None:
        return None
    url, conn = transaction
    if database_url != url:
        raise ValueError("transition participants must use the same database")
    return conn
