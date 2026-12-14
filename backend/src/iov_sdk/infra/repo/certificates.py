"""设备证书仓储：证书生命周期记录与 device_identity 投影更新。"""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from iov_sdk.infra.postgres import Postgres
from iov_sdk.kernel import (
    cursor_time,
    decode_cursor,
    encode_cursor,
    page_size,
    parse_cursor_time,
)


class DeviceCertificateRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        cert_id: UUID,
        serial_number: str,
        fingerprint_sha256: str,
        subject_cn: str,
        cert_pem: str,
        not_before: datetime,
        not_after: datetime,
        status: str = "ACTIVE",
        retained_until: datetime | None = None,
        replaced_by: UUID | None = None,
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO device_certificate
                (cert_id, tenant_id, device_id, serial_number, fingerprint_sha256, subject_cn,
                 cert_pem, status, not_before, not_after, retained_until, replaced_by)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
            RETURNING *
            """,
            cert_id,
            tenant_id,
            device_id,
            serial_number,
            fingerprint_sha256,
            subject_cn,
            cert_pem,
            status,
            not_before,
            not_after,
            retained_until,
            replaced_by,
        )
        assert row is not None
        return dict(row)

    async def get(
        self, tenant_id: UUID, device_id: UUID, cert_id: UUID
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT * FROM device_certificate
            WHERE tenant_id=$1 AND device_id=$2 AND cert_id=$3
            """,
            tenant_id,
            device_id,
            cert_id,
        )
        return dict(row) if row else None

    async def get_active_for_device(
        self, tenant_id: UUID, device_id: UUID
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT * FROM device_certificate
            WHERE tenant_id=$1 AND device_id=$2 AND status='ACTIVE'
            ORDER BY issued_at DESC, cert_id DESC
            LIMIT 1
            """,
            tenant_id,
            device_id,
        )
        return dict(row) if row else None

    async def get_by_fingerprint(self, fingerprint_sha256: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM device_certificate WHERE fingerprint_sha256=$1",
            fingerprint_sha256,
        )
        return dict(row) if row else None

    async def list_for_device(
        self,
        tenant_id: UUID,
        device_id: UUID,
        cursor: str | None,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            rows = await self._db.fetch(
                """
                SELECT * FROM device_certificate
                WHERE tenant_id=$1 AND device_id=$2
                  AND (issued_at, cert_id) < ($3::timestamptz, $4::uuid)
                ORDER BY issued_at DESC, cert_id DESC
                LIMIT $5
                """,
                tenant_id,
                device_id,
                parse_cursor_time(cursor_data["issuedAt"]),
                UUID(cursor_data["id"]),
                size + 1,
            )
        else:
            rows = await self._db.fetch(
                """
                SELECT * FROM device_certificate
                WHERE tenant_id=$1 AND device_id=$2
                ORDER BY issued_at DESC, cert_id DESC
                LIMIT $3
                """,
                tenant_id,
                device_id,
                size + 1,
            )
        items = [dict(row) for row in rows]
        if len(items) <= size:
            return items, None
        page = items[:size]
        last = page[-1]
        return page, encode_cursor(
            {"issuedAt": cursor_time(last["issued_at"]), "id": str(last["cert_id"])}
        )

    async def mark_rotating(
        self, tenant_id: UUID, cert_id: UUID, *, retained_until: datetime, replaced_by: UUID
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE device_certificate
            SET status='ROTATING', retained_until=$3, replaced_by=$4, updated_at=now()
            WHERE tenant_id=$1 AND cert_id=$2 AND status='ACTIVE'
            RETURNING *
            """,
            tenant_id,
            cert_id,
            retained_until,
            replaced_by,
        )
        return dict(row) if row else None

    async def revoke(
        self, tenant_id: UUID, cert_id: UUID, *, reason: str
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE device_certificate
            SET status='REVOKED', revoked_at=COALESCE(revoked_at, now()), revoke_reason=$3,
                updated_at=now()
            WHERE tenant_id=$1 AND cert_id=$2
            RETURNING *
            """,
            tenant_id,
            cert_id,
            reason,
        )
        return dict(row) if row else None

    async def revoked_serials(self) -> list[tuple[int, datetime]]:
        rows = await self._db.fetch(
            """
            SELECT serial_number, revoked_at FROM device_certificate
            WHERE status='REVOKED' AND revoked_at IS NOT NULL
            ORDER BY revoked_at ASC, cert_id ASC
            """
        )
        return [(int(row["serial_number"]), row["revoked_at"]) for row in rows]

    async def set_identity_cert(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        fingerprint_sha256: str,
        serial_number: str,
        not_after: datetime,
        rotated: bool,
    ) -> None:
        await self._db.execute(
            """
            INSERT INTO device_identity
                (device_id, tenant_id, auth_type, cert_fingerprint, cert_serial, cert_not_after,
                 issued_at, rotated_at, revoked_at)
            VALUES ($1,$2,'CERT',$3,$4,$5, now(),
                    CASE WHEN $6 THEN now() ELSE NULL END, NULL)
            ON CONFLICT (tenant_id, device_id) DO UPDATE SET
                auth_type='CERT',
                cert_fingerprint=EXCLUDED.cert_fingerprint,
                cert_serial=EXCLUDED.cert_serial,
                cert_not_after=EXCLUDED.cert_not_after,
                issued_at=EXCLUDED.issued_at,
                rotated_at=CASE WHEN $6 THEN now() ELSE device_identity.rotated_at END,
                revoked_at=NULL
            """,
            device_id,
            tenant_id,
            fingerprint_sha256,
            serial_number,
            not_after,
            rotated,
        )

    async def mark_identity_revoked(
        self, tenant_id: UUID, device_id: UUID, *, fingerprint_sha256: str
    ) -> None:
        await self._db.execute(
            """
            UPDATE device_identity
            SET revoked_at=COALESCE(revoked_at, now())
            WHERE tenant_id=$1 AND device_id=$2 AND cert_fingerprint=$3
            """,
            tenant_id,
            device_id,
            fingerprint_sha256,
        )
