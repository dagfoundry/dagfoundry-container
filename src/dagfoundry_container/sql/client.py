"""Read-only parameterized SQL query client backed by SQLAlchemy."""

import re
from collections.abc import Generator, Mapping
from dataclasses import dataclass, field

from sqlalchemy import String, literal_column, select, table, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql import quoted_name

from ..errors import RuntimeFailure
from ..extractors.secrets import EnvSecretResolver, SecretResolver
from ..ports import Row
from .contracts import DatabaseAuthConfig
from .engine import DefaultSqlEngineFactory, SqlEngineFactory

_LINE_COMMENT = re.compile(r"--[^\n]*")
_BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)
_STRING_LITERAL = re.compile(r"'(?:''|[^'])*'")
_FORBIDDEN_DML = re.compile(
    r"\b(?:INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|ATTACH|DETACH|PRAGMA|GRANT|REVOKE|MERGE|CALL|EXEC)\b",
    re.IGNORECASE,
)


def validate_read_only_sql(sql: str) -> str:
    """Allow only a single read-only SELECT or WITH query."""
    stripped = sql.strip()
    if not stripped:
        raise RuntimeFailure("invalid_source_config")
    # Remove string literals and comments before inspecting statement structure.
    sanitized = _STRING_LITERAL.sub("''", stripped)
    sanitized = _BLOCK_COMMENT.sub(" ", sanitized)
    sanitized = _LINE_COMMENT.sub(" ", sanitized).strip()
    if sanitized.endswith(";"):
        sanitized = sanitized[:-1].strip()
    if not sanitized or ";" in sanitized:
        raise RuntimeFailure("invalid_source_config")
    first_word = sanitized.split(None, 1)[0].upper()
    if first_word not in ("SELECT", "WITH"):
        raise RuntimeFailure("invalid_source_config")
    if _FORBIDDEN_DML.search(sanitized):
        raise RuntimeFailure("invalid_source_config")
    return stripped.rstrip(";").strip()


@dataclass(frozen=True)
class SqlAlchemyClient:
    auth: DatabaseAuthConfig
    secrets: SecretResolver = field(default_factory=EnvSecretResolver)
    engines: SqlEngineFactory = field(default_factory=DefaultSqlEngineFactory)
    database: str | None = None

    def query(
        self,
        sql: str,
        params: Mapping[str, object] | None = None,
        *,
        batch_size: int = 1000,
    ) -> Generator[Row, None, None]:
        cleaned = validate_read_only_sql(sql)
        statement = text(cleaned)
        bound = dict(params) if params else {}
        try:
            engine = self.engines.create(self.auth, self.secrets, database=self.database)
            try:
                with engine.connect() as connection:
                    stream = connection.execution_options(yield_per=batch_size)
                    with stream.execute(statement, bound) as result:
                        for row in result.mappings():
                            yield dict(row)
            finally:
                engine.dispose()
        except SQLAlchemyError as exc:
            raise RuntimeFailure("source_request_failed") from exc

    def query_table(
        self,
        table_name: str,
        *,
        batch_size: int = 1000,
    ) -> Generator[Row, None, None]:
        relation = table(quoted_name(table_name, True))
        statement = select(literal_column("*", type_=String())).select_from(relation)
        try:
            engine = self.engines.create(self.auth, self.secrets, database=self.database)
            try:
                with engine.connect() as connection:
                    stream = connection.execution_options(yield_per=batch_size)
                    with stream.execute(statement) as result:
                        for row in result.mappings():
                            yield dict(row)
            finally:
                engine.dispose()
        except SQLAlchemyError as exc:
            raise RuntimeFailure("source_request_failed") from exc
