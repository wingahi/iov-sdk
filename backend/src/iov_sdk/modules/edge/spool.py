"""SQLite 磁盘 spool：断网缓存、容量上限、优先级淘汰与幂等补传。

补传顺序按本地接收顺序（FIFO）保证同一 ``deviceId`` 的事件严格保序；
优先级仅用于容量溢出时的淘汰选择，不改变设备内时序。已确认投递的
``eventId`` 保留一段时间的墓碑记录，重复入队/重复补传都会被拒绝。
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

PRIORITY = {"critical": 100, "alarm": 90, "command": 80, "event": 50, "telemetry": 10}


@dataclass(frozen=True)
class SpoolEntry:
    event_id: UUID
    priority: int
    payload: dict[str, Any]
    ts: datetime
    attempts: int
    device_id: str | None = None
    event_ts: datetime | None = None

    @property
    def event_type(self) -> str:
        return str(self.payload.get("eventType") or "telemetry")


class DiskSpool:
    def __init__(
        self,
        path: str,
        *,
        max_days: int = 7,
        max_disk_ratio: float = 0.2,
        disk_path: str | None = None,
    ) -> None:
        self._path = path
        self._max_days = max_days
        self._max_disk_ratio = max_disk_ratio
        self._disk_path = disk_path or os.path.dirname(path) or "."
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS spool (
              event_id TEXT PRIMARY KEY,
              priority INTEGER NOT NULL,
              payload TEXT NOT NULL,
              ts REAL NOT NULL,
              attempts INTEGER NOT NULL DEFAULT 0,
              device_id TEXT,
              event_ts REAL
            )
            """
        )
        # 兼容旧版 spool 文件：就地补列，不丢断网期间已缓存的数据。
        self._ensure_column("spool", "device_id", "TEXT")
        self._ensure_column("spool", "event_ts", "REAL")
        # 已投递墓碑：保证同一 eventId 在保留窗口内重复补传不会二次入库。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS delivered (
              event_id TEXT PRIMARY KEY,
              ts REAL NOT NULL
            )
            """
        )
        # 本地阈值告警状态：跨进程重启保持 ACTIVE/CLEARED 迁移，避免告警风暴。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS alarm_state (
              code TEXT PRIMARY KEY,
              active INTEGER NOT NULL,
              count INTEGER NOT NULL DEFAULT 0,
              first_seen REAL,
              last_seen REAL,
              last_value REAL
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_spool_order ON spool (priority DESC, ts ASC)"
        )
        self._conn.execute("CREATE INDEX IF NOT EXISTS idx_spool_device ON spool (device_id, ts ASC)")
        self._conn.execute("CREATE INDEX IF NOT EXISTS idx_delivered_ts ON delivered (ts ASC)")
        self._conn.commit()

    def _ensure_column(self, table: str, column: str, decl: str) -> None:
        columns = {row[1] for row in self._conn.execute(f"PRAGMA table_info({table})")}
        if column not in columns:
            self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def enqueue(
        self,
        event_id: UUID,
        priority: str | int,
        payload: dict[str, Any],
        *,
        device_id: str | None = None,
        event_ts: datetime | None = None,
    ) -> bool:
        """入队；重复 eventId（排队中或已投递）返回 ``False``。"""
        value = priority if isinstance(priority, int) else PRIORITY.get(priority, 10)
        with self._lock:
            self._prune_locked()
            if self.contains_locked(event_id):
                return False
            if self.usage_ratio() > self._max_disk_ratio:
                self._evict_low_priority_locked()
            try:
                self._conn.execute(
                    "INSERT OR IGNORE INTO spool "
                    "(event_id, priority, payload, ts, device_id, event_ts) VALUES (?,?,?,?,?,?)",
                    (
                        str(event_id),
                        value,
                        json.dumps(payload, ensure_ascii=False, default=str),
                        time.time(),
                        device_id,
                        event_ts.timestamp() if event_ts else None,
                    ),
                )
                self._conn.commit()
            except sqlite3.Error:
                return False
        return True

    def contains(self, event_id: UUID) -> bool:
        with self._lock:
            return self.contains_locked(event_id)

    def contains_locked(self, event_id: UUID) -> bool:
        key = str(event_id)
        row = self._conn.execute(
            "SELECT 1 FROM spool WHERE event_id=? UNION ALL SELECT 1 FROM delivered WHERE event_id=? LIMIT 1",
            (key, key),
        ).fetchone()
        return row is not None

    def peek(self, limit: int = 500) -> list[SpoolEntry]:
        """按本地接收顺序返回待补传事件，保证同一设备内严格保序。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT event_id, priority, payload, ts, attempts, device_id, event_ts "
                "FROM spool ORDER BY ts ASC, rowid ASC LIMIT ?",
                (limit,),
            ).fetchall()
        return [
            SpoolEntry(
                event_id=UUID(row[0]),
                priority=row[1],
                payload=json.loads(row[2]),
                ts=datetime.fromtimestamp(row[3], tz=UTC),
                attempts=row[4],
                device_id=row[5],
                event_ts=datetime.fromtimestamp(row[6], tz=UTC) if row[6] is not None else None,
            )
            for row in rows
        ]

    def ack(self, event_ids: list[UUID]) -> None:
        if not event_ids:
            return
        keys = [(str(item),) for item in event_ids]
        now = time.time()
        with self._lock:
            self._conn.executemany("DELETE FROM spool WHERE event_id=?", keys)
            self._conn.executemany(
                "INSERT OR REPLACE INTO delivered (event_id, ts) VALUES (?,?)",
                [(key[0], now) for key in keys],
            )
            self._conn.commit()

    def mark_attempt(self, event_ids: list[UUID]) -> None:
        if not event_ids:
            return
        with self._lock:
            self._conn.executemany(
                "UPDATE spool SET attempts=attempts+1 WHERE event_id=?",
                [(str(item),) for item in event_ids],
            )
            self._conn.commit()

    def count(self) -> int:
        with self._lock:
            return int(self._conn.execute("SELECT COUNT(*) FROM spool").fetchone()[0])

    def stats(self) -> dict[str, Any]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT priority, COUNT(*), MIN(ts), MAX(attempts) FROM spool GROUP BY priority"
            ).fetchall()
            total = self.count_locked()
        by_priority = {
            str(row[0]): {"count": int(row[1]), "oldestTs": _iso(row[2])} for row in rows
        }
        return {
            "count": total,            "usageRatio": round(self.usage_ratio(), 4),
            "oldestTs": _iso(min((row[2] for row in rows), default=None)),
            "maxAttempts": max((int(row[3]) for row in rows), default=0),
            "byPriority": by_priority,
        }

    def count_locked(self) -> int:
        return int(self._conn.execute("SELECT COUNT(*) FROM spool").fetchone()[0])

    # --------------------------------------------------------- alarm state
    def get_alarm_state(self, code: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT code, active, count, first_seen, last_seen, last_value "
                "FROM alarm_state WHERE code=?",
                (code,),
            ).fetchone()
        if row is None:
            return None
        return {
            "code": row[0],
            "active": bool(row[1]),
            "count": int(row[2]),
            "firstSeen": _iso(row[3]),
            "lastSeen": _iso(row[4]),
            "lastValue": row[5],
        }

    def set_alarm_state(
        self,
        code: str,
        *,
        active: bool,
        count: int,
        first_seen: datetime | None,
        last_seen: datetime | None,
        last_value: float | None,
    ) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO alarm_state "
                "(code, active, count, first_seen, last_seen, last_value) VALUES (?,?,?,?,?,?)",
                (
                    code,
                    1 if active else 0,
                    count,
                    first_seen.timestamp() if first_seen else None,
                    last_seen.timestamp() if last_seen else None,
                    last_value,
                ),
            )
            self._conn.commit()

    def usage_ratio(self) -> float:
        size = 0
        for suffix in ("", "-wal", "-shm"):
            try:
                size += os.path.getsize(self._path + suffix)
            except OSError:
                continue
        total = shutil.disk_usage(self._disk_path).total or 1
        return size / total

    def _prune_locked(self) -> None:
        cutoff = time.time() - self._max_days * 86400
        self._conn.execute("DELETE FROM spool WHERE ts < ?", (cutoff,))
        self._conn.execute("DELETE FROM delivered WHERE ts < ?", (cutoff,))
        self._conn.commit()

    def _evict_low_priority_locked(self) -> None:
        # 先丢弃低优先级遥测；告警/指令/审计不在此表（spool 仅承载设备上行）。
        self._conn.execute(
            "DELETE FROM spool WHERE event_id IN ("
            "SELECT event_id FROM spool WHERE priority <= ? ORDER BY ts ASC LIMIT 1000)",
            (PRIORITY["telemetry"],),
        )
        self._conn.commit()


def _iso(value: float | None) -> str | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value, tz=UTC).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )
