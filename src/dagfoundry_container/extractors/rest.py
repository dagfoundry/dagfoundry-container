"""Extract a JSON array from one GET or a numbered sequence of pages."""

from collections.abc import Generator
from dataclasses import dataclass, field

import httpx

from ..contracts import Empty
from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import RestSettings
from .http import HttpSessionFactory, HttpxSessionFactory, records, select
from .secrets import EnvSecretResolver, SecretResolver


@dataclass(frozen=True)
class RestApiExtractor:
    settings: RestSettings
    arguments: Empty
    secrets: SecretResolver = field(default_factory=EnvSecretResolver)
    sessions: HttpSessionFactory = field(default_factory=HttpxSessionFactory)

    def extract(self) -> Generator[Row, None, None]:
        cfg = self.settings
        url = httpx.URL(str(cfg.url))
        with self.sessions.open(cfg, self.secrets) as session:
            for page in range(1, cfg.max_pages + 1):
                if cfg.page_param:
                    url = url.copy_set_param(cfg.page_param, str(page))
                data = select(session.fetch(url), cfg.records_path)
                yield from records(data)
                if not cfg.page_param or not data:
                    return
        raise RuntimeFailure("source_page_limit")
