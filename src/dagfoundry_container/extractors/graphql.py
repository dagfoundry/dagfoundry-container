"""Extract a query result or follow a GraphQL connection using endCursor."""

from collections.abc import Generator
from dataclasses import dataclass, field

import httpx
from graphql import GraphQLError, OperationDefinitionNode, OperationType, parse

from ..contracts import Empty
from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import GraphQLSettings
from .http import HttpSessionFactory, HttpxSessionFactory, records, select
from .secrets import EnvSecretResolver, SecretResolver


def _check_query(query: str) -> None:
    try:
        document = parse(query)
    except GraphQLError as exc:
        raise RuntimeFailure("invalid_source_config") from exc
    operations = [
        node for node in document.definitions if isinstance(node, OperationDefinitionNode)
    ]
    if len(operations) != 1 or operations[0].operation != OperationType.QUERY:
        raise RuntimeFailure("invalid_source_config")


@dataclass(frozen=True)
class GQLExtractor:
    settings: GraphQLSettings
    arguments: Empty
    secrets: SecretResolver = field(default_factory=EnvSecretResolver)
    sessions: HttpSessionFactory = field(default_factory=HttpxSessionFactory)

    def extract(self) -> Generator[Row, None, None]:
        cfg = self.settings
        _check_query(cfg.query)
        variables = cfg.variables.copy()
        url = httpx.URL(str(cfg.url))
        seen: set[str] = set()
        with self.sessions.open(cfg, self.secrets) as session:
            for _ in range(cfg.max_pages):
                result = session.fetch(url, {"query": cfg.query, "variables": variables})
                if not isinstance(result, dict) or result.get("errors"):
                    raise RuntimeFailure("graphql_query_failed")
                data = select(result, ["data", *cfg.records_path])
                if not cfg.cursor_variable:
                    yield from records(data)
                    return
                yield from records(select(data, ["nodes"]))
                info = select(data, ["pageInfo"])
                more = select(info, ["hasNextPage"])
                if more is False:
                    return
                cursor = select(info, ["endCursor"])
                if more is not True or not isinstance(cursor, str) or not cursor or cursor in seen:
                    raise RuntimeFailure("invalid_source_data")
                seen.add(cursor)
                variables[cfg.cursor_variable] = cursor
        raise RuntimeFailure("source_page_limit")
