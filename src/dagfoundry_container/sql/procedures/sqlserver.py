"""Run an allowlisted SQL Server procedure and read every result that it returns."""

from collections.abc import Generator, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import Engine, text
from sqlalchemy.exc import SQLAlchemyError

from ...errors import RuntimeFailure
from ...extractors.secrets import EnvSecretResolver, SecretResolver
from ...ports import Row
from ..engine import DefaultSqlEngineFactory, SqlEngineFactory
from .contracts import Procedure, ProcedureArgs, ProcedureSettings
from .results import header_row, value_row


@dataclass(frozen=True)
class ProcedureExtractor:
    settings: ProcedureSettings
    arguments: ProcedureArgs
    secrets: SecretResolver = field(default_factory=EnvSecretResolver)
    engines: SqlEngineFactory = field(default_factory=DefaultSqlEngineFactory)

    def extract(self) -> Generator[Row, None, None]:
        cfg = self.settings
        database = self.arguments.database
        if database is not None and database not in cfg.databases:
            raise RuntimeFailure("forbidden_database")
        procedure = cfg.procedures.get(self.arguments.procedure)
        if procedure is None:
            raise RuntimeFailure("forbidden_procedure")
        try:
            engine = self.engines.create(cfg.resolved_auth(), self.secrets, database=database)
        except ImportError as exc:
            raise RuntimeFailure("component_unavailable") from exc
        except SQLAlchemyError as exc:
            raise RuntimeFailure("invalid_source_config") from exc
        try:
            if engine.dialect.name != "mssql" or engine.dialect.driver != "pymssql":
                raise RuntimeFailure("invalid_source_config")
            yield from self._run(engine, procedure)
        finally:
            engine.dispose()

    def _run(self, engine: Engine, procedure: Procedure) -> Generator[Row, None, None]:
        statement, params = _bind(engine, procedure.call, self.arguments.params)
        driver: Any = engine.dialect.dbapi
        try:
            with closing(engine.raw_connection()) as connection:
                with closing(connection.cursor()) as cursor:
                    if params:
                        cursor.execute(statement, params)
                    else:
                        cursor.execute(statement)
                    yield from self._results(cursor, procedure.results)
                # The dataset is published after the last row, so a failed commit
                # publishes nothing. Closing without a commit rolls back.
                connection.commit()
        except (driver.Error, SQLAlchemyError) as exc:
            raise RuntimeFailure("source_request_failed") from exc

    def _results(self, cursor: Any, names: list[str]) -> Generator[Row, None, None]:
        remaining = iter(names)
        while True:
            if cursor.description:
                name = next(remaining, None)
                if name is None:
                    raise RuntimeFailure("unexpected_result_count")
                columns = _column_names(cursor.description)
                yield header_row(name, columns)
                for values in _rows(cursor, self.settings.batch_size):
                    yield value_row(name, self._row(columns, values))
            # Read to the end even after the last expected result. SQL Server reports
            # an error that comes after a result only when the client reads on.
            if not cursor.nextset():
                break
        if next(remaining, None) is not None:
            raise RuntimeFailure("unexpected_result_count")

    def _row(self, columns: list[str], values: Sequence[object]) -> Row:
        return {
            column: _json_value(value, self.settings.decimals)
            for column, value in zip(columns, values, strict=True)
        }


def _rows(cursor: Any, size: int) -> Generator[Sequence[object], None, None]:
    """Read one result. Never fetch after a short batch: pymssql then returns rows of
    the next result as if they belonged to this one."""
    while True:
        batch = cursor.fetchmany(size)
        yield from batch
        if len(batch) < size:
            return


def _bind(engine: Engine, call: str, params: Mapping[str, object]) -> tuple[str, dict[str, object]]:
    compiled = text(call).compile(dialect=engine.dialect)
    if set(compiled.params) != set(params):
        raise RuntimeFailure("invalid_request")
    return str(compiled), dict(params)


def _column_names(description: Sequence[Sequence[Any]]) -> list[str]:
    """Name a column without a name after its position, such as `column_2`."""
    names = [str(column[0] or f"column_{n}") for n, column in enumerate(description, start=1)]
    if len(set(names)) != len(names):
        raise RuntimeFailure("duplicate_columns")
    return names


def _json_value(value: object, decimals: str) -> object:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Decimal):
        return str(value) if decimals == "text" else _number(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, bytes):
        return "0x" + value.hex()
    raise RuntimeFailure("unsupported_value")


def _number(value: Decimal) -> int | float:
    """Convert only when nothing is lost. Use `decimals: text` for longer numbers."""
    if value == value.to_integral_value():
        return int(value)
    number = float(value)
    if Decimal(repr(number)) != value:
        raise RuntimeFailure("inexact_decimal")
    return number
