"""SQLite 磁盘 spool：断网缓存、容量上限、优先级淘汰与幂等补传。"""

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
              attempts INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        self._conn.execute("CREATE INDEX IF NOT EXISTS idx_spool_order ON spool (priority DESC, ts ASC)")
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def enqueue(self, event_id: UUID, priority: str | int, payload: dict[str, Any]) -> bool:
        value = priority if isinstance(priority, int) else PRIORITY.get(priority, 10)
        with self._lock:
            self._prune_locked()
            if self.usage_ratio() > self._max_disk_ratio:
                self._evict_low_priority_locked()
            try:
                self._conn.execute(
                    "INSERT OR IGNORE INTO spool (event_id, priority, payload, ts) VALUES (?,?,?,?)",
                    (str(event_id), value, json.dumps(payload, ensure_ascii=False, default=str), time.time()),
                )
                self._conn.commit()
            except sqlite3.Error:
                return False
        return True

    def peek(self, limit: int = 500) -> list[SpoolEntry]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT event_id, priority, payload, ts, attempts FROM spool "
                "ORDER BY priority DESC, ts ASC LIMIT ?",
                (limit,),
            ).fetchall()
        return [
            SpoolEntry(
                event_id=UUID(row[0]),
                priority=row[1],
                payload=json.loads(row[2]),
                ts=datetime.fromtimestamp(row[3], tz=UTC),
                attempts=row[4],
            )
            for row in rows
        ]

    def ack(self, event_ids: list[UUID]) -> None:
        if not event_ids:
            return
        with self._lock:
            self._conn.executemany(
                "DELETE FROM spool WHERE event_id=?", [(str(item),) for item in event_ids]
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
        self._conn.commit()

    def _evict_low_priority_locked(self) -> None:
        # 先丢弃低优先级遥测；告警/指令/审计不在此表（spool 仅承载设备上行）。
        self._conn.execute(
            "DELETE FROM spool WHERE event_id IN ("
            "SELECT event_id FROM spool WHERE priority <= ? ORDER BY ts ASC LIMIT 1000)",
            (PRIORITY["telemetry"],),
        )
        self._conn.commit()
