#!/usr/bin/env python3
"""验证“沿用数据库卷、服务重启后旧版本仍可用”。

用法（宿主机）：

    docker compose exec api python /srv/tests/persistence_before_restart.py
    # 记录输出的版本号后重启服务（数据库卷 pgdata 保持挂载、不重建）
    docker compose restart api
    docker compose exec api python /srv/tests/persistence_after_restart.py \
        '<重启前输出的 JSON 版本>'

重启前脚本取一次完整备份并打印两表版本；重启后脚本用同一组版本请求差量备份，
若两表都 reused、ZIP 为空，即说明版本持久化在数据库卷中、重启后依旧有效。
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
import zipfile

import io

BASE_URL = os.environ.get("API_BASE_URL", "http://localhost:8000")
BATCH = os.environ.get("PERSIST_BATCH", "B2026-1101")


def post_backup(payload: dict) -> tuple[int, bytes, dict[str, str]]:
    req = urllib.request.Request(
        f"{BASE_URL}/api/v1/backups",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), dict(exc.headers)


def before() -> int:
    status, body, headers = post_backup({"batch_no": BATCH})
    if status != 200:
        print(f"完整备份失败: {status} {body[:200]!r}")
        return 1
    meta = json.loads(headers["X-Backup-Metadata"])
    print("重启前版本（重启后原样传回）：")
    print(json.dumps(meta["versions"]))
    print(
        "\n下一步：\n"
        "  docker compose restart api\n"
        "  docker compose exec api python /srv/tests/persistence_after_restart.py "
        f"'{json.dumps(meta['versions'])}'"
    )
    return 0


def after(versions_json: str) -> int:
    versions = json.loads(versions_json)
    status, body, headers = post_backup({
        "batch_no": BATCH,
        "known_versions": {
            table: {"version": ver} for table, ver in versions.items()
        },
    })
    if status != 200:
        print(f"差量备份失败: {status} {body[:200]!r}")
        return 1
    meta = json.loads(headers["X-Backup-Metadata"])
    names = zipfile.ZipFile(io.BytesIO(body)).namelist()
    ok = (
        meta["export_mode"] == "delta"
        and all(t["status"] == "reused" for t in meta["tables"])
        and names == []
        and meta["versions"] == versions
    )
    if ok:
        print("PASS：服务重启后旧版本仍然命中，两表均 reused，ZIP 为空")
        return 0
    print(
        "FAIL：重启后版本未命中或状态异常 "
        f"meta={json.dumps(meta, ensure_ascii=False)} zip={names}"
    )
    return 1


if __name__ == "__main__":
    if len(sys.argv) == 1:
        sys.exit(before())
    sys.exit(after(sys.argv[1]))
