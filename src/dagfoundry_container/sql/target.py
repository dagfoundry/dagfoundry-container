"""Transactional SQLAlchemy Target with atomic commit receipts and append/replace modes."""

from collections.abc import Iterable
from dataclasses import dataclass, field

from sqlalchemy import Column as SqlColumn
from sqlalchemy import Integer, MetaData, String, Table, delete, insert, select
from sqlalchemy.exc import SQLAlchemyError

from ..errors import RuntimeFailure
from ..extractors.secrets import EnvSecretResolver, SecretResolver
from ..ports import Commit, Receipt, Row, WriteMode
from .contracts import SqlTargetConfig
from .engine import DefaultSqlEngineFactory, SqlEngineFactory


def _receipts_table(metadata: MetaData, name: str) -> Table:
    return Table(
        name,
        metadata,
        SqlColumn("commit_key", String(64), primary_key=True),
        SqlColumn("fingerprint", String(64), nullable=False),
        SqlColumn("row_count", Integer, nullable=False),
    )


@dataclass(frozen=True)
class SqlTarget:
    config: SqlTargetConfig
    secrets: SecretResolver = field(default_factory=EnvSecretResolver)
    engines: SqlEngineFactory = field(default_factory=DefaultSqlEngineFactory)

    def write(
        self,
        table: str,
        commit: Commit,
        rows: Iterable[Row],
        *,
        mode: WriteMode = "append",
        database: str | None = None,
    ) -> Receipt:
        if database is not None and database not in self.config.databases:
            raise RuntimeFailure("forbidden_database")
        if table not in self.config.tables:
            raise RuntimeFailure("forbidden_table")
        try:
            engine = self.engines.create(
                self.config.resolved_auth(),
                self.secrets,
                database=database,
            )
            try:
                with engine.begin() as conn:
                    receipts_meta = MetaData()
                    receipts = _receipts_table(receipts_meta, self.config.receipts_table)
                    receipts_meta.create_all(conn, checkfirst=True)

                    existing = conn.execute(
                        select(receipts.c.fingerprint, receipts.c.row_count).where(
                            receipts.c.commit_key == commit.key
                        )
                    ).first()
                    if existing is not None:
                        fingerprint, count = existing
                        if fingerprint != commit.fingerprint:
                            raise RuntimeFailure("commit_conflict")
                        return Receipt(key=commit.key, rows=int(count), reused=True)

                    target_meta = MetaData()
                    destination = Table(table, target_meta, autoload_with=conn)
                    if mode == "replace":
                        conn.execute(delete(destination))

                    total = 0
                    batch: list[Row] = []
                    for row in rows:
                        batch.append(row)
                        if len(batch) >= self.config.batch_size:
                            conn.execute(insert(destination), batch)
                            total += len(batch)
                            batch.clear()
                    if batch:
                        conn.execute(insert(destination), batch)
                        total += len(batch)

                    conn.execute(
                        insert(receipts).values(
                            commit_key=commit.key,
                            fingerprint=commit.fingerprint,
                            row_count=total,
                        )
                    )
                    return Receipt(key=commit.key, rows=total)
            finally:
                engine.dispose()
        except RuntimeFailure:
            raise
        except SQLAlchemyError as exc:
            raise RuntimeFailure("target_unavailable") from exc
