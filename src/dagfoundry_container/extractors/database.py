"""Stream parameterized named SQL queries or allowlisted tables via the shared sql package."""

from collections.abc import Generator
from dataclasses import dataclass, field

from ..contracts import DatabaseExtractArgs
from ..errors import RuntimeFailure
from ..ports import Row
from ..sql.client import SqlAlchemyClient
from ..sql.engine import DefaultSqlEngineFactory, SqlEngineFactory
from .contracts import DatabaseSettings
from .secrets import EnvSecretResolver, SecretResolver


@dataclass(frozen=True)
class DatabaseExtractor:
    settings: DatabaseSettings
    arguments: DatabaseExtractArgs
    secrets: SecretResolver = field(default_factory=EnvSecretResolver)
    engines: SqlEngineFactory = field(default_factory=DefaultSqlEngineFactory)

    def extract(self) -> Generator[Row, None, None]:
        cfg = self.settings
        db_name = self.arguments.database
        if db_name is not None and db_name not in cfg.databases:
            raise RuntimeFailure("forbidden_database")
        client = SqlAlchemyClient(cfg.resolved_auth(), self.secrets, self.engines, database=db_name)
        if self.arguments.query is not None:
            sql = cfg.queries.get(self.arguments.query)
            if sql is None:
                raise RuntimeFailure("forbidden_query")
            yield from client.query(sql, self.arguments.params, batch_size=cfg.batch_size)
            return

        name = self.arguments.table
        if name is None or name not in cfg.tables:
            raise RuntimeFailure("forbidden_table")
        yield from client.query_table(name, batch_size=cfg.batch_size)
