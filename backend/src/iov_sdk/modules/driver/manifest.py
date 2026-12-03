"""驱动 manifest 解析、签名校验与平台兼容矩阵校验（《05》§4.2）。"""

from __future__ import annotations

import hashlib
import hmac
import json
from typing import Any

import yaml

from iov_sdk.contracts.governance import DriverManifest
from iov_sdk.kernel import in_version_range
from iov_sdk.kernel.errors import AppError, ErrorCode


def load_manifest(raw: str | dict[str, Any]) -> DriverManifest:
    if isinstance(raw, str):
        try:
            data = yaml.safe_load(raw)
        except yaml.YAMLError as exc:
            raise AppError(ErrorCode.DRV_UNSUPPORTED, "manifest YAML 非法") from exc
    else:
        data = raw
    if not isinstance(data, dict):
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "manifest 必须是对象")
    try:
        return DriverManifest.model_validate(data)
    except ValueError as exc:
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "manifest 校验失败",
            details={"error": str(exc)},
        ) from exc


def _canonical_without_signature(manifest: dict[str, Any]) -> bytes:
    body = {key: value for key, value in manifest.items() if key != "signature"}
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def verify_manifest_signature(manifest: DriverManifest, signing_key: str) -> None:
    """校验 manifest 签名。

    平台核心内置 HMAC-SHA256 校验；其他算法（如 cosign）需要外部验证器，
    缺失时显式失败，不做静默放行。
    """
    signature = manifest.signature
    alg = signature.alg.lower()
    if alg not in ("hmac-sha256", "hmac_sha256"):
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "当前部署未配置该签名算法的验证器",
            details={"alg": signature.alg},
        )
    if not signing_key:
        raise AppError(ErrorCode.DRV_SIGNATURE_INVALID, "驱动签名密钥未配置")
    expected = hmac.new(
        signing_key.encode("utf-8"),
        _canonical_without_signature(manifest.model_dump(by_alias=True)),
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(expected, signature.value):
        raise AppError(
            ErrorCode.DRV_SIGNATURE_INVALID,
            "驱动 manifest 签名不匹配",
            details={"driverId": manifest.driver_id, "version": manifest.version},
        )


def verify_platform_compatibility(manifest: DriverManifest, platform_version: str) -> None:
    expression = manifest.compatibility.platform or "*"
    if not in_version_range(platform_version, expression):
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "驱动与平台版本不兼容",
            details={
                "driverId": manifest.driver_id,
                "version": manifest.version,
                "platform": platform_version,
                "required": expression,
            },
        )
