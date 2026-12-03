"""command-service：创建、Outbox 投递、回执合并、取消与超时补偿（《05》§1.7/§2.2）。"""

from __future__ import annotations

import hashlib
import json
from datetime import timedelta
from typing import Any
from uuid import UUID

from iov_sdk.infra.redpanda import CMD_TOPIC, RedpandaProducer
from iov_sdk.infra.repo import AuditRepository, CommandRepository, DeviceRegistryRepository
from iov_sdk.kernel import iso, utcnow
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.command.state_machine import REPLY_RANK, is_terminal, map_reply
from iov_sdk.settings import Settings


def payload_hash(service: str, params: dict[str, Any], timeout_ms: int) -> str:
    raw = json.dumps(
        {"service": service, "params": params, "timeoutMs": timeout_ms},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class CommandService:
    def __init__(
        self,
        repo: CommandRepository,
        registry: DeviceRegistryRepository,
        audit: AuditRepository,
        settings: Settings,
        producer: RedpandaProducer,
    ) -> None:
        self._repo = repo
        self._registry = registry
        self._audit = audit
        self._settings = settings
        self._producer = producer

    async def create(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        service: str,
        params: dict[str, Any],
        timeout_ms: int,
        idempotency_key: str | None,
        actor: str,
    ) -> tuple[dict[str, Any], bool]:
        device = await self._registry.get_device(tenant_id, device_id)
        if device is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        status = device["status"]
        if status == "RETIRED":
            raise AppError(
                ErrorCode.DEV_INVALID_STATE,
                "设备已退役，拒绝下发指令",
                details={"deviceId": str(device_id)},
            )
        if status == "OFFLINE" and self._settings.command_offline_policy == "reject":
            raise AppError(
                ErrorCode.CMD_OFFLINE,
                "设备离线且策略为拒绝",
                details={"deviceId": str(device_id)},
                headers={"Retry-After": "30"},
            )
        expires_at = utcnow() + timedelta(seconds=self._settings.command_queue_ttl_s)
        digest = payload_hash(service, params, timeout_ms)
        envelope = {
            "tenantId": str(tenant_id),
            "deviceId": str(device_id),
            "service": service,
            "params": params,
            "timeoutMs": timeout_ms,
            "idempotencyKey": idempotency_key,
            "state": "QUEUED",
            "attempt": 0,
            "cellId": device["cell_id"],
            "epoch": int(device.get("epoch", 0)),
            "expiresAt": iso(expires_at),
            "createdAt": iso(utcnow()),
        }
        row, created = await self._repo.create_with_outbox(
            tenant_id,
            device_id=device_id,
            service=service,
            params=params,
            timeout_ms=timeout_ms,
            idempotency_key=idempotency_key,
            payload_hash=digest,
            expires_at=expires_at,
            cell_id=device["cell_id"],
            epoch=int(device.get("epoch", 0)),
            topic=CMD_TOPIC,
            envelope=envelope,
        )
        if not created:
            return row, False
        command_id_hint = row["command_id"]
        await self._repo.add_attempt(command_id_hint, 0)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="command.create",
            target=f"command/{command_id_hint}",
            result="SUCCESS",
            security_critical=False,
            after={"deviceId": str(device_id), "service": service, "digest": digest},
        )
        return row, True

    async def get(self, tenant_id: UUID, command_id: UUID) -> dict[str, Any]:
        row = await self._repo.get(tenant_id, command_id)
        if row is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, "指令不存在", details={"commandId": str(command_id)})
        return row

    async def list_for_device(
        self, tenant_id: UUID, device_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        return await self._repo.list_for_device(tenant_id, device_id, cursor, limit)

    async def cancel(
        self, tenant_id: UUID, device_id: UUID, command_id: UUID, *, actor: str
    ) -> dict[str, Any]:
        existing = await self.get(tenant_id, command_id)
        if existing["device_id"] != device_id:
            raise AppError(ErrorCode.DEV_NOT_FOUND, "指令不属于该设备")
        if is_terminal(existing["state"]):
            raise AppError(
                ErrorCode.CMD_REJECTED,
                "终态指令不可取消",
                details={"commandId": str(command_id), "state": existing["state"]},
            )
        row = await self._repo.cancel(tenant_id, command_id)
        if row is None:
            raise AppError(ErrorCode.CMD_REJECTED, "指令取消失败")
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="command.cancel",
            target=f"command/{command_id}",
            result="SUCCESS",
            security_critical=False,
            before={"state": existing["state"]},
            after={"state": "CANCELED"},
        )
        return row

    async def apply_reply(
        self,
        tenant_id: UUID,
        command_id: UUID,
        *,
        reply_state: str,
        error: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], bool]:
        target = map_reply(reply_state)
        existing = await self._repo.get(tenant_id, command_id)
        if existing is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, "指令不存在", details={"commandId": str(command_id)})
        rank = REPLY_RANK.get(target, 0)
        if target in ("SUCCEEDED", "FAILED", "REJECTED", "TIMEOUT", "EXPIRED", "CANCELED"):
            rank = 5
        row, late = await self._repo.reply(
            tenant_id, command_id, target, incoming_rank=rank, error=error
        )
        attempt = int(existing.get("attempt", 0))
        await self._repo.add_attempt(command_id, attempt, error=error, reply_state=reply_state)
        if row is not None:
            await self._audit.append(
                tenant_id,
                actor="device",
                action="command.reply",
                target=f"command/{command_id}",
                result="SUCCESS",
                security_critical=False,
                before={"state": existing["state"]},
                after={"state": row["state"], "late": late},
            )
        assert row is not None
        return row, late

    async def dispatch_outbox(self, limit: int = 100) -> int:
        """Outbox 投递：成功后置 SENT，失败按指数退避重试（可重试错误）。"""
        due = await self._repo.due_outbox(limit)
        sent = 0
        for item in due:
            command_id = item["command_id"]
            existing = await self._repo.get(item["tenant_id"], command_id)
            if existing is not None and is_terminal(existing["state"]):
                # 已取消/终态的指令不再投递，避免设备收到作废指令。
                await self._repo.mark_outbox(
                    command_id, status="SENT", error=None, retry_delay_s=0
                )
                continue
            try:
                await self._producer.publish(
                    item["topic"],
                    item["payload"],
                    key=str(item["device_id"]),
                    headers={"commandId": str(command_id), "tenantId": str(item["tenant_id"])},
                )
            except AppError:
                retry_count = int(item.get("retry_count", 0))
                delay = min(2**retry_count, 300)
                await self._repo.mark_outbox(
                    command_id, status="FAILED", error={"reason": "publish_failed"}, retry_delay_s=delay
                )
                continue
            await self._repo.mark_outbox(command_id, status="SENT", error=None, retry_delay_s=0)
            await self._repo.transition(
                item["tenant_id"],
                command_id,
                "SENT",
                allowed_from=frozenset({"QUEUED"}),
                increment_attempt=True,
            )
            sent += 1
        return sent

    async def scan_timeouts(self, limit: int = 100) -> int:
        due = await self._repo.due_timeouts(limit)
        count = 0
        for item in due:
            row = await self._repo.mark_expired_or_timeout(item["tenant_id"], item["command_id"])
            if row is None:
                continue
            count += 1
            await self._audit.append(
                item["tenant_id"],
                actor="system",
                action="command.timeout",
                target=f"command/{item['command_id']}",
                result="SUCCESS",
                security_critical=False,
                before={"state": item["state"]},
                after={"state": row["state"]},
            )
        return count

    async def attempts(self, command_id: UUID) -> list[dict[str, Any]]:
        return await self._repo.list_attempts(command_id)
