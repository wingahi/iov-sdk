"""北向 API 序列化：DB/CH 行 → 契约模型。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, TypeVar
from uuid import UUID

from pydantic import BaseModel

from iov_sdk.contracts.catalog import DeviceLifecycleOut, ImportTaskOut
from iov_sdk.contracts.certificates import (
    CertificateIssueOut,
    CertificateOut,
    CertificateRotateOut,
)
from iov_sdk.contracts.credentials import (
    CredentialIssueOut,
    CredentialOut,
    CredentialRotateOut,
)
from iov_sdk.contracts.governance import (
    AuditOut,
    ConfigDeliveryOut,
    ConfigOut,
    DriverOut,
    MappingOut,
    ModelOut,
    SubscriptionOut,
    TenantOut,
)
from iov_sdk.contracts.runtime import (
    AlarmOut,
    CommandOut,
    CommandReplyOut,
    DlqEntryOut,
    EventEnvelope,
    InboundWebhookDeliveryOut,
    InboundWebhookOut,
)
from iov_sdk.modules.stream.inbound import inbound_endpoint

from iov_sdk.modules.iam.credentials import credential_status

T = TypeVar("T", bound=BaseModel)


def to_model(model: type[T], row: dict[str, Any]) -> T:
    fields = set(model.model_fields)
    return model.model_validate({key: value for key, value in row.items() if key in fields})


def credential_out(row: dict[str, Any]) -> CredentialOut:
    return CredentialOut(
        access_key=row["access_key"],
        tenant_id=row["tenant_id"],
        actor=row["actor"],
        description=row.get("description"),
        roles=list(row.get("roles") or []),
        scopes=list(row.get("scopes") or []),
        status=credential_status(row),
        expires_at=row.get("expires_at"),
        disabled_at=row.get("disabled_at"),
        rotated_at=row.get("rotated_at"),
        replaced_by=row.get("replaced_by"),
        revoked_at=row.get("revoked_at"),
        created_at=row["created_at"],
    )


def credential_issue_out(row: dict[str, Any], secret_key: str) -> CredentialIssueOut:
    return CredentialIssueOut(
        **credential_out(row).model_dump(), secret_key=secret_key
    )


def credential_rotate_out(
    row: dict[str, Any], previous: dict[str, Any], secret_key: str
) -> CredentialRotateOut:
    return CredentialRotateOut(
        **credential_issue_out(row, secret_key).model_dump(),
        previous=credential_out(previous),
    )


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


def lifecycle_out(row: dict[str, Any]) -> DeviceLifecycleOut:
    return DeviceLifecycleOut(
        device_id=row["device_id"],
        status=row["status"],
        last_heartbeat_at=row.get("last_heartbeat_at"),
        heartbeat_interval_s=int(row.get("heartbeat_interval_s") or 60),
        activated_at=row.get("activated_at"),
        cell_id=row["cell_id"],
        epoch=int(row.get("epoch", 0)),
        server_time=datetime.now(UTC),
    )


def certificate_out(row: dict[str, Any]) -> CertificateOut:
    return CertificateOut(
        cert_id=row["cert_id"],
        tenant_id=row["tenant_id"],
        device_id=row["device_id"],
        serial_number=row["serial_number"],
        fingerprint_sha256=row["fingerprint_sha256"],
        subject_cn=row["subject_cn"],
        status=row["status"],
        not_before=row["not_before"],
        not_after=row["not_after"],
        retained_until=row.get("retained_until"),
        replaced_by=row.get("replaced_by"),
        issued_at=row["issued_at"],
        revoked_at=row.get("revoked_at"),
        revoke_reason=row.get("revoke_reason"),
        certificate_pem=row["cert_pem"],
    )


def certificate_issue_out(
    row: dict[str, Any], *, chain_pem: str, private_key_pem: str | None
) -> CertificateIssueOut:
    base = certificate_out(row)
    return CertificateIssueOut(
        **base.model_dump(),
        chain_pem=chain_pem,
        private_key_pem=private_key_pem,
    )


def certificate_rotate_out(
    row: dict[str, Any],
    previous: dict[str, Any],
    *,
    chain_pem: str,
    private_key_pem: str | None,
) -> CertificateRotateOut:
    base = certificate_issue_out(row, chain_pem=chain_pem, private_key_pem=private_key_pem)
    return CertificateRotateOut(
        **base.model_dump(),
        previous=certificate_out(previous),
    )


def config_delivery_out(
    config: dict[str, Any], delivery: dict[str, Any]
) -> ConfigDeliveryOut:
    return ConfigDeliveryOut(
        delivery_id=delivery["delivery_id"],
        target_type=delivery["target_type"],
        target_id=delivery["target_id"],
        version_id=config["version_id"],
        version=config["version"],
        revision=int(config["revision"]),
        scope=config["scope"],
        payload=config["payload"],
        status=config["status"],
        signature=config["signature"],
        delivered_at=delivery["delivered_at"],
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


def dlq_entry_out(row: dict[str, Any]) -> DlqEntryOut:
    return DlqEntryOut(
        dlq_id=_uuid(row["dlq_id"]),
        tenant_id=_uuid(row["tenant_id"]),
        device_id=_optional_uuid(row.get("device_id")),
        subscription_id=_optional_uuid(row.get("subscription_id")),
        event_id=_optional_uuid(row.get("event_id")),
        target_type=row.get("target_type") or "",
        raw_ref=row.get("raw_ref") or "",
        reason=row.get("reason") or "",
        detail=row.get("detail") or "",
        retry_count=int(row.get("retry_count") or 0),
        max_retry=int(row.get("max_retry") or 0),
        status=row.get("status") or "PENDING",
        replay_count=int(row.get("replay_count") or 0),
        replayed_at=_optional_dt(row.get("replayed_at")),
        ts=_dt(row.get("ts")),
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


def command_reply_out(
    row: dict[str, Any],
    *,
    reply_state: str,
    late_reply: bool,
    duplicate: bool,
    received_at: datetime,
) -> CommandReplyOut:
    return CommandReplyOut(
        command_id=row["command_id"],
        tenant_id=row["tenant_id"],
        device_id=row["device_id"],
        state=row["state"],
        reply_state=reply_state,
        idempotency_key=row.get("idempotency_key"),
        late_reply=late_reply,
        duplicate=duplicate,
        received_at=received_at,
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


def import_task_out(row: dict[str, Any]) -> ImportTaskOut:    return ImportTaskOut(
        task_id=row["task_id"],
        status=row["status"],
        total=int(row.get("total", 0)),
        accepted=int(row.get("accepted", 0)),
        rejected=int(row.get("rejected", 0)),
        failures=row.get("failures") or [],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def inbound_webhook_out(row: dict[str, Any]) -> InboundWebhookOut:
    return InboundWebhookOut(
        webhook_id=_uuid(row["webhook_id"]),
        tenant_id=_uuid(row["tenant_id"]),
        name=row["name"],
        description=row.get("description") or "",
        status=row["status"],
        clock_skew_s=int(row.get("clock_skew_s") or 300),
        endpoint=inbound_endpoint(_uuid(row["webhook_id"])),
        last_received_at=_optional_dt(row.get("last_received_at")),
        created_at=_dt(row.get("created_at")),
        updated_at=_dt(row.get("updated_at")),
    )


def inbound_delivery_out(row: dict[str, Any]) -> InboundWebhookDeliveryOut:
    return InboundWebhookDeliveryOut(
        delivery_id=_uuid(row["delivery_id"]),
        tenant_id=_uuid(row["tenant_id"]),
        webhook_id=_uuid(row["webhook_id"]),
        idempotency_key=row["idempotency_key"],
        status=row["status"],
        event_type=row["event_type"],
        payload=row.get("payload") or {},
        result=row.get("result") or {},
        duplicate=bool(row.get("duplicate")),
        received_at=_dt(row.get("received_at")),
        processed_at=_optional_dt(row.get("processed_at")),
    )


def dump(model: BaseModel) -> dict[str, Any]:
    return model.model_dump(by_alias=True, mode="json")


def _uuid(value: Any) -> UUID:
    return value if isinstance(value, UUID) else UUID(str(value))


def _optional_uuid(value: Any) -> UUID | None:
    if not value:
        return None
    try:
        parsed = value if isinstance(value, UUID) else UUID(str(value))
    except ValueError:
        return None
    return None if parsed.int == 0 else parsed


def _optional_dt(value: Any) -> datetime | None:
    return _dt(value) if value else None


def _dt(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if value is None:
        return datetime.now(UTC)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00").replace("T", " ")).replace(tzinfo=UTC)
