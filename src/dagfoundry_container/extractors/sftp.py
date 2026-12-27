"""Extract and normalize files over SFTP using pluggable record decoders."""

from collections.abc import Callable, Generator
from dataclasses import dataclass, field

from ..contracts import Empty
from ..formats.decoders import MAX_LINE_BYTES
from ..formats.registry import DecoderFactory, DefaultDecoderFactory
from ..ports import Row
from ..sftp.client import create as create_sftp_client
from ..sftp.contracts import SftpConnectionConfig, SftpSettings
from ..sftp.ports import SftpClient
from .secrets import EnvSecretResolver, SecretResolver

SftpClientFactory = Callable[[SftpConnectionConfig, SecretResolver], SftpClient]


@dataclass(frozen=True)
class SftpExtractor:
    settings: SftpSettings
    arguments: Empty
    secrets: SecretResolver = field(default_factory=EnvSecretResolver)
    clients: SftpClientFactory = create_sftp_client
    decoders: DecoderFactory = field(default_factory=DefaultDecoderFactory)
    max_line_bytes: int = MAX_LINE_BYTES

    def extract(self) -> Generator[Row, None, None]:
        client = self.clients(self.settings, self.secrets)
        decoder = self.decoders.create(self.settings.file, max_line_bytes=self.max_line_bytes)
        with client.open(self.settings.remote_path) as chunks:
            yield from decoder.decode(chunks)
