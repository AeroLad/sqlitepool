from __future__ import annotations

import asyncio
import sqlite3
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, Sequence
import aiosqlite

from tortoise.backends.base.client import (
    NestedTransactionContext,
    TransactionalDBClient,
    TransactionContext,
)
from tortoise.backends.sqlite.client import SqliteClient
from tortoise.connection import get_connections
from tortoise.exceptions import TransactionManagementError

# Register with:
# DB_LOOKUP["sqlitepool"] = {
#     "engine": "sqlitepool",  # Module path where Client is located (without '.client')
#     "vmap": {
#         "path": "file_path",
#     },
#     "defaults": {
#         "max_size": 100,
#     },
#     "cast": {
#         "max_size": int,
#         "busy_timeout": float,
#     },
# }

class PooledConnectionWrapper:
    """
    Proxy wrapper that presents a pooled aiosqlite.Connection
    as the connection object expected by Tortoise ORM executors.
    """
    def __init__(self, conn: aiosqlite.Connection) -> None:
        self._conn = conn

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    async def execute_fetchall(self, query: str, values: list | None = None) -> Sequence[dict]:
        async with self._conn.execute(query, values or []) as cursor:
            rows = await cursor.fetchall()
            return rows

    async def execute_insert(self, query: str, values: list | None = None) -> tuple[int]:
        async with self._conn.execute(query, values or []) as cursor:
            return (cursor.lastrowid,)


class PooledSqliteClient(SqliteClient):
    """
    A multi-threaded, pooled SQLite client for Tortoise ORM.
    Spins up multiple aiosqlite connections, each with its own worker thread.
    """
    def __init__(self, file_path: str, max_size: int = 5, **kwargs: Any) -> None:
        super().__init__(file_path, **kwargs)
        self.max_size = int(kwargs.pop("max_size", max_size))
        self._pool: asyncio.LifoQueue[aiosqlite.Connection] | None = None
        self._all_connections: list[aiosqlite.Connection] = []

    async def create_connection(self, with_db: bool) -> None:
        if self._pool is not None:
            return

        self._pool = asyncio.LifoQueue(maxsize=self.max_size)

        for _ in range(self.max_size):
            conn = await aiosqlite.connect(self.filename, isolation_level=None)
            conn._conn.row_factory = sqlite3.Row

            # Apply PRAGMAs to each pool connection
            for pragma, val in self.pragmas.items():
                cursor = await conn.execute(f"PRAGMA {pragma}={val}")
                await cursor.close()

            self._all_connections.append(conn)
            await self._pool.put(conn)

        await self._post_connect()
        self.log.debug(
            "Created SQLite connection pool (size=%d) for filename=%s",
            self.max_size,
            self.filename,
        )

    async def close(self) -> None:
        if self._pool:
            while not self._pool.empty():
                conn = await self._pool.get()
                await conn.close()
            self._all_connections.clear()
            self._pool = None
            self.log.debug("Closed SQLite connection pool for %s", self.filename)

    @asynccontextmanager
    async def acquire_connection(self) -> AsyncGenerator[PooledConnectionWrapper, None]:
        """
        Leases a connection from the pool.
        Concurrently running tasks acquire separate worker threads.
        """
        if self._pool is None:
            await self.create_connection(with_db=True)

        assert self._pool is not None
        conn = await self._pool.get()
        self.log.debug("Leased connection %s (Pool remaining: %d)", id(conn), self._pool.qsize())
        try:
            yield PooledConnectionWrapper(conn)
        finally:
            await self._pool.put(conn)
            self.log.debug("Returned connection %s to pool", id(conn))

    def _in_transaction(self) -> TransactionContext:
        return PooledSqliteTransactionContext(self)


class PooledSqliteTransactionContext(TransactionContext):
    """
    Transaction context that borrows ONE pooled connection for the lifetime
    of a transaction block, ensuring statement isolation while allowing
    other pool connections to service concurrent tasks.
    """
    def __init__(self, client: PooledSqliteClient) -> None:
        self.client = client
        self.connection_name = client.connection_name
        self.token = None
        self._leased_conn: aiosqlite.Connection | None = None
        self._trx_wrapper: PooledSqliteTransactionWrapper | None = None

    async def __aenter__(self) -> TransactionalDBClient:
        if self.client._pool is None:
            await self.client.create_connection(with_db=True)

        # 1. Borrow a dedicated connection from the pool for this transaction
        assert self.client._pool is not None
        self._leased_conn = await self.client._pool.get()

        # 2. Wrap connection in TransactionWrapper
        self._trx_wrapper = PooledSqliteTransactionWrapper(
            parent=self.client,
            connection=self._leased_conn
        )

        # 3. Bind to Tortoise's connection context variable
        self.token = get_connections().set(self.connection_name, self._trx_wrapper)

        # 4. Begin IMMEDIATE transaction to acquire write locks early and prevent deadlocks
        await self._trx_wrapper.begin()
        return self._trx_wrapper

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        try:
            if self._trx_wrapper and not self._trx_wrapper._finalized:
                if exc_type:
                    if exc_type is not TransactionManagementError:
                        await self._trx_wrapper.rollback()
                else:
                    await self._trx_wrapper.commit()
        finally:
            if self.token:
                get_connections().reset(self.token)
            # Return the connection back to the pool
            if self._leased_conn and self.client._pool:
                await self.client._pool.put(self._leased_conn)


class PooledSqliteTransactionWrapper(SqliteClient, TransactionalDBClient):
    """
    Executes transaction statements specifically on the leased connection.
    """
    def __init__(self, parent: PooledSqliteClient, connection: aiosqlite.Connection) -> None:
        self.capabilities = parent.capabilities
        self.connection_name = parent.connection_name
        self._connection = connection
        self.log = parent.log
        self._finalized = False
        self.fetch_inserted = parent.fetch_inserted
        self._parent = parent

    @asynccontextmanager
    async def acquire_connection(self) -> AsyncGenerator[PooledConnectionWrapper, None]:
        # Always yield the same connection during a transaction
        yield PooledConnectionWrapper(self._connection)

    def _in_transaction(self) -> TransactionContext:
        return NestedTransactionContext(self)

    async def begin(self) -> None:
        try:
            # IMMEDIATE mode blocks write-starvation deadlocks under WAL
            await self._connection.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            raise TransactionManagementError(exc)

    async def rollback(self) -> None:
        if self._finalized:
            raise TransactionManagementError("Transaction already finalised")
        await self._connection.rollback()
        self._finalized = True

    async def commit(self) -> None:
        if self._finalized:
            raise TransactionManagementError("Transaction already finalised")
        await self._connection.commit()
        self._finalized = True
