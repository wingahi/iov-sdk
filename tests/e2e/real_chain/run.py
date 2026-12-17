#!/usr/bin/env python3
"""南北向真实链路联调：宿主机执行器。

职责：
1. 前置检查 docker compose 服务与 backend /readyz；
2. 测试前备份：PostgreSQL 全库 pg_dump、ClickHouse event/alarm/event_dlq 全量 TSV；
3. 把 tests/e2e/real_chain/run_real_chain.py 复制进 backend 容器并执行（容器内已安装
   paho / aiokafka / boto3 / grpc / websockets / asyncpg，且能直连各真实组件）；
4. 收集容器内报告到 tests/e2e/real_chain/artifacts/<runId>/，失败时抓取各服务日志；
5. 透传退出码（全部通过 0，存在失败 1，前置失败 2）。

用法：
    python3 tests/e2e/real_chain/run.py
    python3 tests/e2e/real_chain/run.py --skip-backup
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
ARTIFACTS = Path(__file__).resolve().parent / "artifacts"
CONTAINER_SCRIPT = "/tmp/run_real_chain.py"
SERVICES = ("backend", "emqx", "redpanda", "clickhouse", "objectstore", "postgres", "redis")


def run(cmd: list[str], *, check: bool = True, timeout: int | None = None) -> subprocess.CompletedProcess:
    print("+", " ".join(cmd), flush=True)
    return subprocess.run(cmd, cwd=ROOT, check=check, capture_output=False, timeout=timeout)


def capture(cmd: list[str], *, timeout: int = 120) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout)


def preflight() -> None:
    result = capture(["docker", "compose", "ps", "--services", "--status", "running"])
    running = set(result.stdout.split())
    missing = [name for name in SERVICES if name not in running]
    if missing:
        raise SystemExit(f"以下服务未运行：{missing}；请先 docker compose up -d")
    deadline = time.time() + 60
    last = ""
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://127.0.0.1:8081/readyz", timeout=3) as response:
                body = json.loads(response.read().decode())
            if body.get("status") == "ready":
                print(f"[run] backend ready：{body}", flush=True)
                return
            last = str(body)
        except Exception as exc:  # noqa: BLE001
            last = str(exc)
        time.sleep(2)
    raise SystemExit(f"backend 未就绪：{last}")


def backup(run_dir: Path) -> None:
    backup_dir = run_dir / "backup"
    backup_dir.mkdir(parents=True, exist_ok=True)
    pg_dump = capture(["docker", "compose", "exec", "-T", "postgres", "pg_dump", "-U", "iov", "-d", "iov"], timeout=300)
    if pg_dump.returncode != 0:
        raise SystemExit(f"pg_dump 失败：{pg_dump.stderr[:500]}")
    (backup_dir / "postgres.sql").write_text(pg_dump.stdout, encoding="utf-8")
    for table in ("event", "alarm", "event_dlq"):
        dump = capture(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "clickhouse",
                "clickhouse-client",
                "-q",
                f"SELECT * FROM iov.{table} FORMAT TSVWithNames",
            ],
            timeout=300,
        )
        if dump.returncode != 0:
            raise SystemExit(f"ClickHouse 备份失败 {table}：{dump.stderr[:500]}")
        (backup_dir / f"clickhouse-{table}.tsv").write_text(dump.stdout, encoding="utf-8")
    print(f"[run] 备份完成：{backup_dir}", flush=True)


def collect_logs(run_dir: Path, since_epoch: int) -> None:
    logs_dir = run_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    for service in SERVICES:
        result = capture(
            [
                "docker",
                "compose",
                "logs",
                "--no-color",
                "--timestamps",
                "--since",
                str(since_epoch),
                service,
            ],
            timeout=120,
        )
        (logs_dir / f"{service}.log").write_text(result.stdout + result.stderr, encoding="utf-8")
    print(f"[run] 服务日志已收集：{logs_dir}", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-backup", action="store_true")
    parser.add_argument("--keep-container-artifacts", action="store_true")
    args = parser.parse_args()

    preflight()
    stamp = time.strftime("%Y%m%d%H%M%S")
    run_dir = ARTIFACTS / f"{stamp}-pre"
    run_dir.mkdir(parents=True, exist_ok=True)
    started = int(time.time())
    if not args.skip_backup:
        backup(run_dir)

    run(["docker", "compose", "cp", "tests/e2e/real_chain/run_real_chain.py", f"backend:{CONTAINER_SCRIPT}"])

    process = subprocess.Popen(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "backend",
            "python",
            CONTAINER_SCRIPT,
            "--artifacts-dir",
            f"/tmp/iov-real-chain/{stamp}",
        ],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    container_dir = f"/tmp/iov-real-chain/{stamp}"
    lines: list[str] = []
    assert process.stdout is not None
    for line in process.stdout:
        print(line, end="", flush=True)
        lines.append(line)
        if line.startswith("REAL_CHAIN_ARTIFACTS="):
            container_dir = line.strip().split("=", 1)[1]
    code = process.wait()

    # 把容器内报告目录整体拷回宿主机 run_dir
    staged = ARTIFACTS / f"{stamp}-container"
    copy_result = capture(["docker", "compose", "cp", f"backend:{container_dir}", str(staged)], timeout=120)
    if copy_result.returncode == 0 and staged.exists():
        import shutil

        for item in staged.iterdir():
            target = run_dir / item.name
            if item.is_dir():
                shutil.copytree(item, target, dirs_exist_ok=True)
            else:
                shutil.copy2(item, target)
        shutil.rmtree(staged)
        if not args.keep_container_artifacts:
            capture(["docker", "compose", "exec", "-T", "backend", "rm", "-rf", container_dir])
    else:
        print(
            f"[run] 拷贝容器内报告失败：{copy_result.returncode} {copy_result.stderr[:300]}",
            flush=True,
        )

    report = run_dir / "report.json"
    if report.exists():
        data = json.loads(report.read_text(encoding="utf-8"))
        summary = data.get("summary", {})
        print(
            f"[run] 结果：{summary.get('passed')}/{summary.get('total')} 通过，失败 {summary.get('failed')}；"
            f"报告 {run_dir / 'report.md'}",
            flush=True,
        )
        if summary.get("failed"):
            collect_logs(run_dir, started)
    else:
        print("[run] 未生成 report.json，收集服务日志用于定位", flush=True)
        collect_logs(run_dir, started)
    return 0 if code == 0 else (code if code in (1, 2) else 1)


if __name__ == "__main__":
    sys.exit(main())
