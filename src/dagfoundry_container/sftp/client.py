"""Paramiko-backed SFTP client (optional paramiko dependency, loaded lazily)."""

import errno
import importlib
import io
import posixpath
from collections.abc import Callable, Generator, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Any

from ..errors import RuntimeFailure
from ..extractors.secrets import SecretResolver
from .contracts import SftpConnectionConfig, SftpPasswordAuth, SftpPrivateKeyAuth

ParamikoLoader = Callable[[], Any]


def _load_paramiko() -> Any:
    try:
        return importlib.import_module("paramiko")
    except ImportError as exc:
        raise RuntimeFailure("component_unavailable") from exc


def _resolve_remote_path(base_path: str, remote_path: str) -> str:
    base = posixpath.normpath(base_path)
    if not base.startswith("/"):
        raise RuntimeFailure("invalid_source_config")
    cleaned = remote_path.lstrip("/")
    joined = posixpath.normpath(posixpath.join(base, cleaned))
    if base != "/" and joined != base and not joined.startswith(base + "/"):
        raise RuntimeFailure("invalid_source_config")
    return joined


def _load_private_key(paramiko: Any, pem: str, passphrase: str | None) -> Any:
    ssh_error: type[Exception] = getattr(paramiko, "SSHException", OSError)
    last_error: Exception | None = None
    for cls_name in ("Ed25519Key", "RSAKey", "ECDSAKey"):
        key_cls = getattr(paramiko, cls_name, None)
        if key_cls is None:
            continue
        try:
            return key_cls.from_private_key(io.StringIO(pem), password=passphrase)
        except (OSError, ValueError, ssh_error) as exc:
            last_error = exc
    raise RuntimeFailure("invalid_source_config") from last_error


def _iter_file(handle: Any, chunk_size: int) -> Iterator[bytes]:
    while True:
        chunk = handle.read(chunk_size)
        if not chunk:
            return
        yield chunk


def _is_not_found(exc: OSError) -> bool:
    return getattr(exc, "errno", None) == errno.ENOENT or isinstance(exc, FileNotFoundError)


@dataclass(frozen=True)
class ParamikoSftpClient:
    config: SftpConnectionConfig
    secrets: SecretResolver
    loader: ParamikoLoader = _load_paramiko

    @contextmanager
    def _session(self) -> Generator[Any, None, None]:
        paramiko = self.loader()
        ssh = paramiko.SSHClient()
        try:
            if self.config.host_key_policy == "strict":
                assert self.config.known_hosts_path is not None
                ssh.load_host_keys(self.config.known_hosts_path)
                ssh.set_missing_host_key_policy(paramiko.RejectPolicy())
            else:
                ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

            connect_kwargs: dict[str, Any] = {
                "hostname": self.config.host,
                "port": self.config.port,
                "timeout": self.config.timeout_seconds,
                "allow_agent": False,
                "look_for_keys": False,
            }
            auth = self.config.auth
            if isinstance(auth, SftpPasswordAuth):
                connect_kwargs["username"] = self.secrets.get(auth.username_env)
                connect_kwargs["password"] = self.secrets.get(auth.password_env)
            elif isinstance(auth, SftpPrivateKeyAuth):
                connect_kwargs["username"] = self.secrets.get(auth.username_env)
                pem = self.secrets.get(auth.private_key_env)
                passphrase = (
                    self.secrets.get(auth.passphrase_env)
                    if auth.passphrase_env is not None
                    else None
                )
                connect_kwargs["pkey"] = _load_private_key(paramiko, pem, passphrase)
            else:
                raise RuntimeFailure("invalid_source_config")

            ssh.connect(**connect_kwargs)
            with closing(ssh.open_sftp()) as sftp:
                yield sftp
        except RuntimeFailure:
            raise
        except Exception as exc:
            raise RuntimeFailure("source_request_failed") from exc
        finally:
            ssh.close()

    @contextmanager
    def open(
        self,
        remote_path: str,
        *,
        chunk_size: int = 65536,
    ) -> Generator[Iterator[bytes], None, None]:
        target = _resolve_remote_path(self.config.base_path, remote_path)
        with self._session() as sftp:
            try:
                with sftp.open(target, "rb") as handle:
                    yield _iter_file(handle, chunk_size)
            except RuntimeFailure:
                raise
            except Exception as exc:
                raise RuntimeFailure("source_request_failed") from exc

    def get(self, remote_path: str) -> bytes:
        with self.open(remote_path) as chunks:
            return b"".join(chunks)

    def save(
        self,
        remote_path: str,
        data: bytes,
        *,
        overwrite: bool = True,
    ) -> bool:
        target = _resolve_remote_path(self.config.base_path, remote_path)
        with self._session() as sftp:
            try:
                if not overwrite:
                    try:
                        sftp.stat(target)
                        return False
                    except OSError as exc:
                        if not _is_not_found(exc):
                            raise
                with sftp.open(target, "wb") as handle:
                    handle.write(data)
                return True
            except RuntimeFailure:
                raise
            except Exception as exc:
                raise RuntimeFailure("source_request_failed") from exc

    def list_dir(self, remote_path: str = ".") -> list[str]:
        target = _resolve_remote_path(self.config.base_path, remote_path)
        with self._session() as sftp:
            try:
                entries: list[str] = list(sftp.listdir(target))
                return sorted(entries)
            except RuntimeFailure:
                raise
            except Exception as exc:
                raise RuntimeFailure("source_request_failed") from exc


def create(config: SftpConnectionConfig, secrets: SecretResolver) -> ParamikoSftpClient:
    return ParamikoSftpClient(config=config, secrets=secrets)
