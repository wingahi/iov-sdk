"""command-service：创建、Outbox 投递、回执合并、取消与超时补偿（《05》§1.7/§2.2）。"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from iov_sdk.infra.redpanda import CMD_TOPIC, RedpandaProducer
from iov_sdk.infra.repo import AuditRepository, CommandRepository, DeviceRegistryRepository
from iov_sdk.kernel import iso, utcnow
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.command.state_machine import REPLY_RANK, is_terminal, map_reply
from iov_sdk.modules.observability.metrics import METRICS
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


def reply_dedupe_key(
    command_id: UUID,
    reply_state: str,
    device_ts: datetime | None,
    error: dict[str, Any] | None,
    reply_id: str | None,
) -> str:
    """生成回执去重键：优先设备 replyId，否则按状态/时间/错误指纹。"""
    if reply_id:
        return f"id:{reply_id}"
    raw = "|".join(
        [
            str(command_id),
            reply_state,
            device_ts.isoformat() if device_ts else "",
            json.dumps(error or {}, sort_keys=True, separators=(",", ":"), default=str),
        ]
    ).encode("utf-8")
    return "fp:" + hashlib.sha256(raw).hexdigest()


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

    async def cancel(self, tenant_id: UUID, device_id: UUID, command_id: UUID, *, actor: str) -> dict[str, Any]:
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

    async def apply_device_reply(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        command_id: UUID | None,
        idempotency_key: str | None,
        reply_state: str,
        error: dict[str, Any] | None = None,
        device_ts: datetime | None = None,
        reply_id: str | None = None,
        actor: str = "device",
    ) -> dict[str, Any]:
        """接收设备/网关回执：按 commandId 或幂等键关联，合并状态并落明细。"""
        if command_id is None and not idempotency_key:
            raise AppError(
                ErrorCode.CMD_REPLY_INVALID,
                "必须提供 commandId 或 idempotencyKey",
            )
        if command_id is not None:
            existing = await self._repo.get(tenant_id, command_id)
        else:
            assert idempotency_key is not None
            existing = await self._repo.get_by_idempotency_key(tenant_id, device_id, idempotency_key)
        if existing is None:
            raise AppError(
                ErrorCode.DEV_NOT_FOUND,
                "指令不存在",
                details={
                    "commandId": str(command_id) if command_id else None,
                    "idempotencyKey": idempotency_key,
                },
            )
        if str(existing["device_id"]) != str(device_id):
            raise AppError(
                ErrorCode.DEV_NOT_FOUND,
                "指令不属于当前设备",
                details={
                    "commandId": str(existing["command_id"]),
                    "deviceId": str(device_id),
                },
            )
        if idempotency_key is not None and existing.get("idempotency_key") != idempotency_key:
            raise AppError(
                ErrorCode.CMD_REPLY_INVALID,
                "commandId 与 idempotencyKey 不匹配",
                details={
                    "commandId": str(existing["command_id"]),
                    "idempotencyKey": idempotency_key,
                },
            )

        target = map_reply(reply_state)
        now = utcnow()
        if device_ts is not None:
            if device_ts.tzinfo is None:
                device_ts = device_ts.replace(tzinfo=UTC)
            skew = self._settings.command_reply_clock_skew_s
            if device_ts > now + timedelta(seconds=skew):
                raise AppError(
                    ErrorCode.INVALID_ARGUMENT,
                    "deviceTs 超出允许时钟偏差",
                    details={
                        "deviceTs": iso(device_ts),
                        "maxSkewSeconds": skew,
                        "serverTime": iso(now),
                    },
                )

        rank = 5 if is_terminal(target) else REPLY_RANK.get(target, 0)
        reply_key = reply_dedupe_key(existing["command_id"], reply_state, device_ts, error, reply_id)
        row, late, duplicate, received_at = await self._repo.reply(
            tenant_id,
            existing["command_id"],
            target,
            incoming_rank=rank,
            error=error,
            reply_key=reply_key,
            reply_state=reply_state,
            device_id=device_id,
            idempotency_key=idempotency_key or existing.get("idempotency_key"),
            device_ts=device_ts,
        )
        if row is None:
            raise AppError(
                ErrorCode.DEV_NOT_FOUND,
                "指令不存在",
                details={"commandId": str(existing["command_id"])},
            )
        if not duplicate:
            await self._repo.add_attempt(
                existing["command_id"],
                int(existing.get("attempt", 0)),
                error=error,
                reply_state=reply_state,
            )
            if late:
                METRICS.observe_late_reply()
            await self._audit.append(
                tenant_id,
                actor=actor,
                action="command.reply",
                target=f"command/{existing['command_id']}",
                result="SUCCESS",
                security_critical=False,
                before={"state": existing["state"]},
                after={"state": row["state"], "late": late},
            )
        return {
            "command": row,
            "late": late,
            "duplicate": duplicate,
            "received_at": received_at or now,
        }

    async def apply_reply(
        self,
        tenant_id: UUID,
        command_id: UUID,
        *,
        reply_state: str,
        error: dict[str, Any] | None = None,
        actor: str = "device",
    ) -> tuple[dict[str, Any], bool]:
        existing = await self._repo.get(tenant_id, command_id)
        if existing is None:
            raise AppError(
                ErrorCode.DEV_NOT_FOUND,
                "指令不存在",
                details={"commandId": str(command_id)},
            )
        result = await self.apply_device_reply(
            tenant_id,
            existing["device_id"],
            command_id=command_id,
            idempotency_key=None,
            reply_state=reply_state,
            error=error,
            actor=actor,
        )
        return result["command"], result["late"]

    async def dispatch_outbox(self, limit: int = 100) -> int:
        """Outbox 投递：成功后置 SENT，失败按指数退避重试（可重试错误）。"""
        due = await self._repo.due_outbox(limit)
        sent = 0
        for item in due:
            command_id = item["command_id"]
            existing = await self._repo.get(item["tenant_id"], command_id)
            if existing is not None and is_terminal(existing["state"]):
                # 已取消/终态的指令不再投递，避免设备收到作废指令。
                await self._repo.mark_outbox(command_id, status="SENT", error=None, retry_delay_s=0)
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

    async def reply_detail(self, tenant_id: UUID, command_id: UUID) -> dict[str, Any]:
        """回执明细视图：指令终态 + 全部回执记录 + 投递尝试（终态合并过程）。"""
        command = await self.get(tenant_id, command_id)
        return {
            "command": command,
            "replies": await self._repo.list_replies(tenant_id, command_id),
            "attempts": await self._repo.list_attempts(command_id),
        }
