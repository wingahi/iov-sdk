"""北向 API 序列化：DB/CH 行 → 契约模型。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, TypeVar
from uuid import UUID

from pydantic import BaseModel

from iov_sdk.contracts.catalog import ImportTaskOut
from iov_sdk.contracts.governance import (
    AuditOut,
    ConfigOut,
    DriverOut,
    MappingOut,
    ModelOut,
    SubscriptionOut,
    TenantOut,
)
from iov_sdk.contracts.runtime import AlarmOut, CommandOut, EventEnvelope

T = TypeVar("T", bound=BaseModel)


def to_model(model: type[T], row: dict[str, Any]) -> T:
    fields = set(model.model_fields)
    return model.model_validate({key: value for key, value in row.items() if key in fields})


def model_out(row: dict[str, Any]) -> ModelOut:
    spec = row.get("spec") or {}
    return ModelOut(
        definition_id=row["definition_id"],
        tenant_id=row["tenant_id"],
        model_id=row["model_id"],
        product_key=row["product_key"],
        model_version=row["model_version"],
        schema_version=row["schema_version"],
        properties=spec.get("properties", []),
        events=spec.get("events", []),
        services=spec.get("services", []),
        status=row["status"],
        created_at=row["created_at"],
        published_at=row.get("published_at"),
    )


def mapping_out(row: dict[str, Any]) -> MappingOut:
    return MappingOut(
        mapping_id=row["mapping_id"],
        tenant_id=row["tenant_id"],
        mapping_key=row["mapping_key"],
        mapping_version=row["mapping_version"],
        model_id=row["model_id"],
        scope=row["scope"],
        rules=row["rules"],
        status=row["status"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def driver_out(row: dict[str, Any]) -> DriverOut:
    return DriverOut(
        driver_id=row["driver_id"],
        driver_key=row["driver_key"],
        protocol=row["protocol"],
        current_version=row.get("current_version"),
        versions=row.get("versions", []),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def config_out(row: dict[str, Any]) -> ConfigOut:
    return ConfigOut(
        version_id=row["version_id"],
        tenant_id=row["tenant_id"],
        version=row["version"],
        revision=row["revision"],
        scope=row["scope"],
        payload=row["payload"],
        status=row["status"],
        signature=row["signature"],
        created_at=row["created_at"],
        published_at=row.get("published_at"),
    )


def tenant_out(row: dict[str, Any]) -> TenantOut:
    return TenantOut(
        tenant_id=row["tenant_id"],
        name=row["name"],
        status=row["status"],
        quotas=row.get("quotas") or {},
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def audit_out(row: dict[str, Any]) -> AuditOut:
    return AuditOut(
        audit_id=row["audit_id"],
        tenant_id=row["tenant_id"],
        actor=row["actor"],
        action=row["action"],
        target=row["target"],
        before=row.get("before"),
        after=row.get("after"),
        ts=row["ts"],
        result=row["result"],
        prev_hash=row["prev_hash"],
        hash=row["hash"],
        security_critical=bool(row["security_critical"]),
    )


def event_out(row: dict[str, Any]) -> EventEnvelope:
    return EventEnvelope(
        event_id=_uuid(row["event_id"]),
        tenant_id=_uuid(row["tenant_id"]),
        device_id=_uuid(row["device_id"]),
        device_key=row.get("device_key", ""),
        event_type=row.get("event_type", "telemetry"),
        event_key=row.get("event_key", ""),
        level=row.get("level", "info"),
        device_ts=_dt(row.get("device_ts")),
        server_ts=_dt(row.get("server_ts")),
        model_id=row.get("model_id") or "",
        model_version=row.get("model_version") or "0.0.0",
        mapping_version=row.get("mapping_version") or "0.0.0",
        schema_version=row.get("schema_version") or "0.0.0",
        raw_code=row.get("raw_code", ""),
        payload=row.get("payload") or {},
        raw_ref=row.get("raw_ref", ""),
        replay_of=_uuid(row["replay_of"]) if row.get("replay_of") else None,
        is_current=bool(row.get("is_current", 1)),
        ingest_version=row.get("ingest_version"),
    )


def alarm_out(row: dict[str, Any]) -> AlarmOut:
    return AlarmOut(
        alarm_id=_uuid(row["alarm_id"]),
        tenant_id=_uuid(row["tenant_id"]),
        device_id=_uuid(row["device_id"]),
        code=row["code"],
        level=row.get("level", "info"),
        state=row.get("state", "ACTIVE"),
        first_seen=_dt(row.get("first_seen")),
        last_seen=_dt(row.get("last_seen")),
        count=int(row.get("count", 1)),
        cleared_at=_dt(row["cleared_at"]) if row.get("cleared_at") else None,
        dedupe_key=row.get("dedupe_key", ""),
        suppressed_by=row.get("suppressed_by") or None,
        suppressed_until=_dt(row["suppressed_until"]) if row.get("suppressed_until") else None,
    )


def command_out(row: dict[str, Any]) -> CommandOut:
    return CommandOut(
        command_id=row["command_id"],
        tenant_id=row["tenant_id"],
        device_id=row["device_id"],
        service=row["service"],
        params=row.get("params") or {},
        timeout_ms=int(row["timeout_ms"]),
        idempotency_key=row.get("idempotency_key"),
        state=row["state"],
        attempt=int(row.get("attempt", 0)),
        cell_id=row["cell_id"],
        epoch=int(row.get("epoch", 0)),
        expires_at=row["expires_at"],
        error=row.get("error"),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def subscription_out(row: dict[str, Any]) -> SubscriptionOut:
    return SubscriptionOut(
        subscription_id=row["subscription_id"],
        tenant_id=row["tenant_id"],
        filter=row.get("filter") or {},
        target=row.get("target") or {},
        cursor=row.get("cursor"),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def import_task_out(row: dict[str, Any]) -> ImportTaskOut:
    return ImportTaskOut(
        task_id=row["task_id"],
        status=row["status"],
        total=int(row.get("total", 0)),
        accepted=int(row.get("accepted", 0)),
        rejected=int(row.get("rejected", 0)),
        failures=row.get("failures") or [],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def dump(model: BaseModel) -> dict[str, Any]:
    return model.model_dump(by_alias=True, mode="json")


def _uuid(value: Any) -> UUID:
    return value if isinstance(value, UUID) else UUID(str(value))


def _dt(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if value is None:
        return datetime.now(UTC)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00").replace("T", " ")).replace(tzinfo=UTC)
