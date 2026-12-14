"""北向 AK/SK 凭证生命周期契约（camelCase JSON）。"""

from __future__ import annotations

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import Field

from iov_sdk.contracts.common import ApiModel


class CredentialCreate(ApiModel):
    """创建凭证；SK 仅在本次响应中返回一次。

    ``actor`` 为空时绑定当前调用主体；``roles`` 决定凭证的 RBAC 权限。
    """

    actor: str | None = Field(default=None, min_length=1, max_length=200)
    description: str | None = Field(default=None, max_length=200)
    expires_in_days: int | None = Field(default=None, ge=1)
    roles: list[str] = Field(
        default_factory=lambda: ["business_dev"], min_length=1, max_length=20
    )
    scopes: list[str] = Field(default_factory=list, max_length=50)


class CredentialRotateRequest(ApiModel):
    description: str | None = Field(default=None, max_length=200)
    expires_in_days: int | None = Field(default=None, ge=1)


class CredentialOut(ApiModel):
    access_key: str
    tenant_id: UUID
    actor: str
    description: str | None
    roles: list[str]
    scopes: list[str]
    status: Literal["ACTIVE", "DISABLED", "REVOKED", "EXPIRED", "ROTATING"]
    expires_at: datetime | None
    disabled_at: datetime | None
    rotated_at: datetime | None
    replaced_by: str | None
    revoked_at: datetime | None
    created_at: datetime


class CredentialIssueOut(CredentialOut):
    secret_key: str


class CredentialRotateOut(CredentialIssueOut):
    previous: CredentialOut
