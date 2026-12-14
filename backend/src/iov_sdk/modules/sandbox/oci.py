"""OCI 镜像引用解析、Registry 拉取与 digest 校验（《05》§1.3 / FR-20/21/23）。

平台核心只负责解析、拉取与校验；镜像内部可包含 Python/Java/.NET/原生运行时，
不会把厂商二进制链接进平台进程。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

import httpx

from iov_sdk.kernel.errors import AppError, ErrorCode

_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_TAG_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$")
_COMPONENT_RE = re.compile(r"^[a-z0-9]+(?:[._-][a-z0-9]+)*$")

MANIFEST_MEDIA_TYPES = (
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
)
INDEX_MEDIA_TYPES = (
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
)


def _platform_strings() -> tuple[str, str]:
    machine = os.uname().machine.lower() if hasattr(os, "uname") else ""
    arch = {
        "x86_64": "amd64",
        "amd64": "amd64",
        "aarch64": "arm64",
        "arm64": "arm64",
        "armv7l": "arm",
    }.get(machine, machine or "amd64")
    return sys.platform, arch


@dataclass(frozen=True)
class OciReference:
    registry: str
    repository: str
    tag: str | None = None
    digest: str | None = None

    @property
    def identifier(self) -> str:
        return self.digest or self.tag or "latest"

    @property
    def image_name(self) -> str:
        return f"{self.registry}/{self.repository}"

    @property
    def pull_name(self) -> str:
        if self.digest:
            return f"{self.image_name}@{self.digest}"
        return f"{self.image_name}:{self.tag or 'latest'}"

    def canonical(self) -> str:
        return self.pull_name


@dataclass(frozen=True)
class OciLayer:
    media_type: str
    digest: str
    size: int


@dataclass(frozen=True)
class OciManifest:
    reference: OciReference
    digest: str
    media_type: str
    size: int
    config_digest: str
    config_size: int
    layers: tuple[OciLayer, ...] = field(default_factory=tuple)
    raw: dict[str, Any] = field(default_factory=dict)


def parse_oci_reference(value: str) -> OciReference:
    """解析 ``oci://registry/repository:tag[@sha256:...]``。"""
    if not isinstance(value, str) or not value.startswith("oci://"):
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "runtime 必须为 oci:// 镜像",
            details={"runtime": value},
        )
    body = value[len("oci://") :].strip()
    if not body or "://" in body:
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "非法 OCI 镜像引用", details={"runtime": value})

    digest: str | None = None
    if "@" in body:
        body, digest = body.rsplit("@", 1)
        if not _DIGEST_RE.match(digest):
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "OCI digest 必须为 sha256:<64 hex>",
                details={"runtime": value, "digest": digest},
            )

    tag: str | None = None
    slash = body.rfind("/")
    colon = body.rfind(":")
    if colon > slash:
        body, tag = body[:colon], body[colon + 1 :]
        if not _TAG_RE.match(tag):
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "非法 OCI tag",
                details={"runtime": value, "tag": tag},
            )

    parts = body.split("/")
    if len(parts) < 2:
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "OCI 镜像必须包含 registry 与 repository",
            details={"runtime": value},
        )
    registry, repository = parts[0], "/".join(parts[1:])
    if not registry or not repository or not all(_COMPONENT_RE.match(p) for p in parts[1:]):
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "非法 OCI repository", details={"runtime": value})
    if ":" in registry and not registry.rsplit(":", 1)[1].isdigit():
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "非法 OCI registry 端口", details={"runtime": value})
    return OciReference(registry=registry, repository=repository, tag=tag, digest=digest)


def sha256_digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def verify_digest(data: bytes, expected: str, *, subject: str) -> None:
    actual = sha256_digest(data)
    if actual != expected:
        raise AppError(
            ErrorCode.DRV_SIGNATURE_INVALID,
            f"{subject} digest 校验失败",
            details={"expected": expected, "actual": actual},
        )


def verify_manifest_digest(manifest: OciManifest, expected: str | None) -> None:
    if expected and manifest.digest != expected:
        raise AppError(
            ErrorCode.DRV_SIGNATURE_INVALID,
            "OCI manifest digest 与期望不一致",
            details={"expected": expected, "actual": manifest.digest},
        )


class OciRegistryClient:
    """最小 OCI Distribution 客户端：manifest 解析、Bearer 鉴权与 blob 校验。

    不依赖 Docker daemon；Docker 后端也会先通过本客户端解析出不可变 digest，
    再让 daemon 按 digest 拉取，避免 tag 漂移。
    """

    def __init__(
        self,
        *,
        insecure_registries: Iterable[str] = (),
        username: str = "",
        password: str = "",
        timeout_s: float = 60.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._insecure = {item.strip() for item in insecure_registries if item.strip()}
        self._username = username
        self._password = password
        self._timeout = timeout_s
        self._client = client
        self._owns_client = client is None
        self._tokens: dict[tuple[str, str], str] = {}

    async def __aenter__(self) -> OciRegistryClient:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    async def close(self) -> None:
        if self._client is not None and self._owns_client:
            await self._client.aclose()
            self._client = None

    # ------------------------------------------------------------------ http
    def _base_url(self, reference: OciReference) -> str:
        scheme = "http" if reference.registry in self._insecure else "https"
        return f"{scheme}://{reference.registry}"

    def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self._timeout, follow_redirects=True)
        return self._client

    async def _request(
        self,
        reference: OciReference,
        method: str,
        path: str,
        *,
        headers: dict[str, str] | None = None,
        stream: bool = False,
    ) -> httpx.Response:
        url = self._base_url(reference) + path
        request_headers = dict(headers or {})
        token = self._tokens.get((reference.registry, reference.repository))
        if token:
            request_headers["Authorization"] = f"Bearer {token}"
        client = self._http()
        response = await client.request(
            method, url, headers=request_headers, follow_redirects=True
        )
        if response.status_code == 401:
            await self._authorize(reference, response)
            token = self._tokens.get((reference.registry, reference.repository))
            if token:
                request_headers["Authorization"] = f"Bearer {token}"
            response = await client.request(
                method, url, headers=request_headers, follow_redirects=True
            )
        return response

    async def _authorize(self, reference: OciReference, response: httpx.Response) -> None:
        challenge = response.headers.get("www-authenticate", "")
        if not challenge.lower().startswith("bearer "):
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "OCI registry 鉴权失败",
                details={"registry": reference.registry, "status": response.status_code},
            )
        params: dict[str, str] = {}
        for item in challenge[7:].split(","):
            key, _, value = item.strip().partition("=")
            if key and value:
                params[key.lower()] = value.strip().strip('"')
        realm = params.get("realm")
        if not realm:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "OCI registry 未提供 token realm",
                details={"registry": reference.registry},
            )
        query = {
            key: params[key] for key in ("service", "scope") if params.get(key)
        }
        auth = None
        if self._username:
            auth = (self._username, self._password)
        client = self._http()
        token_response = await client.get(realm, params=query, auth=auth, timeout=self._timeout)
        if token_response.status_code != 200:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "OCI registry token 获取失败",
                details={
                    "registry": reference.registry,
                    "status": token_response.status_code,
                },
            )
        body = token_response.json()
        token = body.get("token") or body.get("access_token")
        if not token:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "OCI registry token 响应缺少 token",
                details={"registry": reference.registry},
            )
        self._tokens[(reference.registry, reference.repository)] = str(token)

    # -------------------------------------------------------------- manifest
    async def resolve(self, reference: OciReference) -> OciManifest:
        """解析 manifest/index，返回带平台选择与 digest 校验后的镜像 manifest。

        引用固定到 index digest 时，index 自身按引用 digest 校验；选中平台子
        manifest 后必须改用子 manifest 声明的 digest 校验，不能继续拿 index
        digest 与子 manifest 比较，否则合法镜像会被误判为签名非法。
        """
        manifest = await self._fetch_manifest(reference, reference.identifier)
        if manifest.media_type in INDEX_MEDIA_TYPES:
            verify_manifest_digest(manifest, reference.digest)
            entry = self._select_platform(manifest.raw, reference)
            child_digest = str(entry.get("digest") or "")
            if not _DIGEST_RE.match(child_digest):
                raise AppError(
                    ErrorCode.DRV_SIGNATURE_INVALID,
                    "OCI index 子 manifest digest 非法",
                    details={"digest": child_digest},
                )
            child = OciReference(
                registry=reference.registry,
                repository=reference.repository,
                digest=child_digest,
            )
            child_manifest = await self._fetch_manifest(child, child_digest)
            if child_manifest.media_type in INDEX_MEDIA_TYPES:
                raise AppError(
                    ErrorCode.DRV_UNSUPPORTED,
                    "OCI index 嵌套 index 不受支持",
                    details={"digest": child_digest},
                )
            verify_manifest_digest(child_manifest, child_digest)
            return child_manifest
        verify_manifest_digest(manifest, reference.digest)
        return manifest

    async def _fetch_manifest(
        self, reference: OciReference, identifier: str
    ) -> OciManifest:
        accept = ", ".join(MANIFEST_MEDIA_TYPES + INDEX_MEDIA_TYPES)
        response = await self._request(
            reference,
            "GET",
            f"/v2/{reference.repository}/manifests/{identifier}",
            headers={"Accept": accept},
        )
        if response.status_code != 200:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "OCI manifest 拉取失败",
                details={
                    "registry": reference.registry,
                    "repository": reference.repository,
                    "reference": identifier,
                    "status": response.status_code,
                },
            )
        body = response.content
        digest = sha256_digest(body)
        header_digest = response.headers.get("docker-content-digest")
        if header_digest and header_digest != digest:
            raise AppError(
                ErrorCode.DRV_SIGNATURE_INVALID,
                "OCI manifest digest 与 registry 声明不一致",
                details={"declared": header_digest, "actual": digest},
            )
        try:
            raw = json.loads(body)
        except json.JSONDecodeError as exc:
            raise AppError(ErrorCode.DRV_LOAD_FAILED, "OCI manifest 不是合法 JSON") from exc
        media_type = (
            response.headers.get("content-type", "").split(";", 1)[0].strip()
            or raw.get("mediaType", "")
        )
        if not media_type:
            media_type = (
                INDEX_MEDIA_TYPES[0]
                if isinstance(raw.get("manifests"), list)
                else MANIFEST_MEDIA_TYPES[0]
            )
        config = raw.get("config") or {}
        layers = tuple(
            OciLayer(
                media_type=layer.get("mediaType", ""),
                digest=layer.get("digest", ""),
                size=int(layer.get("size", 0)),
            )
            for layer in (raw.get("layers") or [])
        )
        for layer in layers:
            if not _DIGEST_RE.match(layer.digest):
                raise AppError(
                    ErrorCode.DRV_SIGNATURE_INVALID,
                    "OCI layer digest 非法",
                    details={"digest": layer.digest},
                )
        return OciManifest(
            reference=reference,
            digest=digest,
            media_type=media_type,
            size=len(body),
            config_digest=config.get("digest", ""),
            config_size=int(config.get("size", 0)),
            layers=layers,
            raw=raw,
        )

    @staticmethod
    def _select_platform(raw: dict[str, Any], reference: OciReference) -> dict[str, Any]:
        os_name, architecture = _platform_strings()
        manifests = raw.get("manifests") or []
        candidates = [
            item
            for item in manifests
            if (item.get("platform") or {}).get("os") in (os_name, "linux")
            and (item.get("platform") or {}).get("architecture") in (architecture, "amd64")
        ]
        if not candidates:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "OCI index 中没有匹配当前平台的镜像",
                details={
                    "registry": reference.registry,
                    "repository": reference.repository,
                    "os": os_name,
                    "architecture": architecture,
                },
            )
        for item in candidates:
            if (item.get("platform") or {}).get("architecture") == architecture:
                return item
        return candidates[0]

    # ------------------------------------------------------------------ pull
    async def pull(
        self, reference: OciReference, blob_dir: str | Path, *, include_layers: bool = True
    ) -> OciManifest:
        """拉取并校验 manifest/config/layers 到本地 blob 目录。

        blob 以 ``sha256:<hex>`` 命名；已存在且校验通过时跳过下载（可重入）。
        """
        manifest = await self.resolve(reference)
        root = Path(blob_dir)
        root.mkdir(parents=True, exist_ok=True)
        await self._download_blob(
            reference, manifest.config_digest, root, expected_size=manifest.config_size
        )
        if include_layers:
            for layer in manifest.layers:
                await self._download_blob(
                    reference, layer.digest, root, expected_size=layer.size
                )
        store_manifest = root / "manifests"
        store_manifest.mkdir(parents=True, exist_ok=True)
        target = store_manifest / manifest.digest.replace(":", "-")
        target.write_bytes(json.dumps(manifest.raw, sort_keys=True).encode("utf-8"))
        return manifest

    async def _download_blob(
        self,
        reference: OciReference,
        digest: str,
        root: Path,
        *,
        expected_size: int = 0,
    ) -> Path:
        if not _DIGEST_RE.match(digest):
            raise AppError(
                ErrorCode.DRV_SIGNATURE_INVALID, "OCI blob digest 非法", details={"digest": digest}
            )
        target = root / digest.replace(":", "-")
        if target.exists():
            verify_digest(target.read_bytes(), digest, subject="OCI blob")
            return target

        response = await self._request(
            reference,
            "GET",
            f"/v2/{reference.repository}/blobs/{digest}",
            stream=True,
        )
        if response.status_code != 200:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "OCI blob 拉取失败",
                details={"digest": digest, "status": response.status_code},
            )
        hasher = hashlib.sha256()
        total = 0
        fd, tmp_name = tempfile.mkstemp(dir=str(root), prefix=".blob-")
        try:
            with os.fdopen(fd, "wb") as handle:
                async for chunk in response.aiter_bytes():
                    hasher.update(chunk)
                    total += len(chunk)
                    handle.write(chunk)
            actual = "sha256:" + hasher.hexdigest()
            if actual != digest:
                raise AppError(
                    ErrorCode.DRV_SIGNATURE_INVALID,
                    "OCI blob digest 校验失败",
                    details={"expected": digest, "actual": actual},
                )
            if expected_size and total != expected_size:
                raise AppError(
                    ErrorCode.DRV_SIGNATURE_INVALID,
                    "OCI blob 大小与 manifest 声明不一致",
                    details={"expected": expected_size, "actual": total},
                )
            await asyncio.to_thread(os.replace, tmp_name, target)
            return target
        finally:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)


def encode_registry_auth(username: str, password: str, registry: str) -> str:
    """Docker Engine API ``X-Registry-Auth`` 头。"""
    if not username:
        return ""
    payload = {
        "username": username,
        "password": password,
        "serveraddress": registry,
    }
    return base64.urlsafe_b64encode(
        json.dumps(payload, separators=(",", ":")).encode("utf-8")
    ).decode("ascii")
