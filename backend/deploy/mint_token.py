#!/usr/bin/env python3
"""签发本地联调用 HS256 JWT。

默认读取 backend/deploy/iov.env 的 IOV_JWT_HS256_SECRET / IOV_JWT_ISSUER / IOV_JWT_AUDIENCE，
可用命令行覆盖 sub、租户、角色与有效期；也可指定其他 env 文件路径。

用法示例：
    python deploy/mint_token.py --sub platform-admin \
        --tenant-id 42f9192b-caad-568b-aae8-907381ff9729 \
        --roles platform_admin --expires-hours 24

    python deploy/mint_token.py --env-file /path/to/other.env --roles readonly --expires-hours 1

    # 由 compose 的 console-token 一次性服务调用：同时落盘到挂载目录
    python deploy/mint_token.py --out-file /app/deploy/console.jwt
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
import time
from pathlib import Path

import jwt

DEFAULT_ENV_FILE = Path(__file__).resolve().parent / "iov.env"
DEFAULT_TENANT = "42f9192b-caad-568b-aae8-907381ff9729"


def load_env(path: Path) -> dict[str, str]:
    if not path.is_file():
        raise SystemExit(f"配置文件不存在: {path}")
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        values[key.strip()] = value
    return values


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="签发 iov-sdk HS256 JWT")
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE, help="env 配置路径")
    parser.add_argument("--sub", default="platform-admin", help="token subject")
    parser.add_argument("--tenant-id", default=DEFAULT_TENANT, help="租户 ID")
    parser.add_argument("--roles", default="platform_admin", help="角色列表，逗号分隔，如 platform_admin,readonly")
    parser.add_argument("--expires-hours", type=float, default=24.0, help="有效期（小时）")
    parser.add_argument("--out-file", type=Path, default=None, help="可选：把 token 写入该文件")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    env = load_env(args.env_file)
    secret = env.get("IOV_JWT_HS256_SECRET", "")
    if not secret:
        raise SystemExit(f"{args.env_file} 缺少 IOV_JWT_HS256_SECRET")
    roles = [item.strip() for item in args.roles.split(",") if item.strip()]
    if not roles:
        raise SystemExit("--roles 不能为空")
    if args.expires_hours <= 0:
        raise SystemExit("--expires-hours 必须大于 0")

    now = int(time.time())
    exp = now + int(args.expires_hours * 3600)
    claims: dict[str, object] = {
        "sub": args.sub,
        "tenantId": args.tenant_id,
        "roles": roles,
        "iat": now,
        "exp": exp,
    }
    if env.get("IOV_JWT_ISSUER"):
        claims["iss"] = env["IOV_JWT_ISSUER"]
    if env.get("IOV_JWT_AUDIENCE"):
        claims["aud"] = env["IOV_JWT_AUDIENCE"]

    token = jwt.encode(claims, secret, algorithm="HS256")
    exp_utc = dt.datetime.fromtimestamp(exp, dt.UTC)
    exp_local = exp_utc.astimezone()

    print("=" * 72)
    print(" 控制台 JWT（本地开发便利，仅用于联调；禁止用于生产）")
    print("=" * 72)
    print(f"token={token}")
    print(f"sub={args.sub}")
    print(f"tenant_id={args.tenant_id}")
    print(f"roles={','.join(roles)}")
    print(f"iss={claims.get('iss', '')}")
    print(f"aud={claims.get('aud', '')}")
    print(f"issued_at={dt.datetime.fromtimestamp(now, dt.UTC).isoformat()}")
    print(f"expires_at_utc={exp_utc.isoformat()}")
    print(f"expires_at_local={exp_local.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    print(f"expires_in_hours={args.expires_hours:g}")

    if args.out_file is not None:
        args.out_file.parent.mkdir(parents=True, exist_ok=True)
        args.out_file.write_text(token + "\n", encoding="utf-8")
        print(f"token_file={args.out_file.resolve()}")

    print("=" * 72)


if __name__ == "__main__":
    try:
        main()
    except jwt.PyJWTError as exc:
        print(f"签发失败: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
