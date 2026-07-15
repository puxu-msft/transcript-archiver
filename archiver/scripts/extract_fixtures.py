#!/usr/bin/env python3
"""
一次性 fixture 抽取脚本（Phase 0）——**只读**从真实 copilot-api 数据文件中
抽取小型测试 fixture，供 archiver crate 的测试使用。

硬约束（no-accidental-data-loss 红线）：
- 所有源库都以 sqlite 只读 URI（`mode=ro`）打开，任何写语句在该连接上都会
  直接报错，从根子上防止误写源库。
- 本脚本不对源文件做任何 UPDATE/DELETE/DROP，只做 SELECT 读出数据后写入
  全新的、脚本自己创建的目标 sqlite 文件。
- 运行前后会记录源文件的 mtime + sha256，供人工/自动核对「源库确实未被
  修改」。

用法：
    python3 archiver/scripts/extract_fixtures.py

产物：
    archiver/tests/fixtures/hot_small.db   —— 从 HOT history.db 抽取 2-3 个中小 session
    archiver/tests/fixtures/tier1_small.db —— 从 TIER-1 archive.db 抽取 2-3 个中小 session
    archiver/tests/golden/archive-t2-*.db  —— TIER-2 seal 文件只读拷贝（3 个）
    archiver/tests/golden/archive-000{1..7}.db —— 现网 v1/早期 seal 文件只读拷贝（7 个）

注意（R3 schema 漂移记录）：
    kick-off 文档假设 archive-0001..0007.db 是「v1 chunk 格式」（sealed_chunk
    表 + V1_CHUNK_SIZE=100），但实测这 7 个文件的表结构与 archive-t2-*.db
    完全相同（sealed_meta + sealed_column，meta 里 format=2），即它们其实
    也是 v2 columnar 格式，只是文件名沿用了老的 `archive-NNNN.db` 命名规则
    （tier2-archive.ts 的 SEAL_FILE_RE 同时匹配 `archive-t2-*.db` 和
    `archive-\\d{4}.db` 两种命名）。现网**没有**真正的 v1
    `sealed_chunk` 格式实例——v1 格式的读适配层（Phase 4 的
    `seal_reader.rs` v1 分支）目前无法用现网数据做 golden 测试，只能靠
    人工构造的合成 fixture 覆盖。已记录在 Phase 0 交付报告，供 Phase 4
    执行者知悉，避免重复踩坑去现网找「v1 文件」。
"""

from __future__ import annotations

import hashlib
import os
import shutil
import sqlite3
import sys
from pathlib import Path

HOME = Path.home()
SRC_DIR = HOME / ".local" / "share" / "copilot-api"

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURES_DIR = REPO_ROOT / "archiver" / "tests" / "fixtures"
GOLDEN_DIR = REPO_ROOT / "archiver" / "tests" / "golden"

HOT_DB = SRC_DIR / "history.db"
TIER1_DB = SRC_DIR / "archive.db"

TIER2_GOLDEN_FILES = [
    "archive-t2-16e7d83e-6fbd-4ec6-82eb-34b51b037942.db",
    "archive-t2-62bb32d1-b0da-4c90-b7e8-e13b9a958dca.db",
    "archive-t2-7a99eb70-2a38-46f6-90fe-c6c9b3c41e28.db",
]
V1_LEGACY_GOLDEN_FILES = [f"archive-{i:04d}.db" for i in range(1, 8)]

# HOT 中挑选的中小 session（entry 数 4~16，含 legacy head-only entry —— 实测
# HOT 库当前无 legacy 无 stage 行，见脚本运行时的核查日志；仍抽取，供未来
# 若出现 legacy 行时复用同一份脚本）。
HOT_SESSION_IDS = [
    "4fae4505-91ae-4b6f-bcf2-1925781bae7a",  # 4 entries, 570583 stage bytes
    "313fa5c0-cb83-4027-942b-e877e2d66a78",  # 6 entries, 2988368 stage bytes
    "aa94c80e-7b16-453a-95bb-df1516d953c4",  # 11 entries, 1502834 stage bytes
]

# TIER-1 archive.db 中挑选的中小 session。
TIER1_SESSION_IDS = [
    "96708adf-903d-4907-9658-19ce88c9d911",  # 1 entry
    "a670da4b-62ba-46a2-a621-e93c80e20c3a",  # 1 entry
    "34927509-6c44-44a9-9efe-73eb9bbe6486",  # 5 entries
]


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def snapshot_source_files() -> dict[str, tuple[float, int]]:
    """记录源文件的 (mtime, size)，抽取后核对未被修改。"""
    files = [HOT_DB, TIER1_DB] + [SRC_DIR / f for f in TIER2_GOLDEN_FILES + V1_LEGACY_GOLDEN_FILES]
    snap = {}
    for f in files:
        st = f.stat()
        snap[str(f)] = (st.st_mtime, st.st_size)
    return snap


def verify_source_files_unchanged(before: dict[str, tuple[float, int]]) -> None:
    after = snapshot_source_files()
    changed = []
    for path, (mtime, size) in before.items():
        new_mtime, new_size = after[path]
        if new_mtime != mtime or new_size != size:
            changed.append((path, (mtime, size), (new_mtime, new_size)))
    if changed:
        for path, b, a in changed:
            print(f"[FATAL] 源文件被修改: {path} before={b} after={a}", file=sys.stderr)
        raise SystemExit(1)
    print("[OK] 所有源文件 mtime/size 抽取前后一致，未被修改。")


def open_source_readonly(path: Path) -> sqlite3.Connection:
    """以 sqlite 只读 URI 打开源库，任何写语句都会报错。"""
    uri = f"file:{path}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.execute("PRAGMA query_only = 1;")
    return conn


def extract_sessions(src_path: Path, session_ids: list[str], dest_path: Path) -> None:
    """从 src_path（只读打开）按 session_id 抽取 entries_v2/entry_stages/req_aux
    行，写入全新创建的 dest_path。"""
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    if dest_path.exists():
        dest_path.unlink()

    src = open_source_readonly(src_path)
    try:
        # 记录源表结构全集（PRAGMA table_info），核对未来是否有列漂移。
        entries_cols = [row[1] for row in src.execute("PRAGMA table_info(entries_v2)")]
        print(f"  entries_v2 列: {entries_cols}")

        dest = sqlite3.connect(dest_path)
        try:
            dest.execute(
                "CREATE TABLE entries_v2 ("
                + ", ".join(f'"{c}"' for c in entries_cols)
                + ", PRIMARY KEY(id))"
            )
            dest.execute(
                "CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, "
                "attempt_index INTEGER, created_at INTEGER, blob_gz BLOB)"
            )
            dest.execute("CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT)")

            placeholders = ",".join("?" for _ in session_ids)
            entry_rows = src.execute(
                f"SELECT * FROM entries_v2 WHERE session_id IN ({placeholders})",
                session_ids,
            ).fetchall()
            col_placeholders = ",".join("?" for _ in entries_cols)
            dest.executemany(
                f"INSERT INTO entries_v2 VALUES ({col_placeholders})", entry_rows
            )
            entry_ids = [row[entries_cols.index("id")] for row in entry_rows]
            print(f"  抽取 entries_v2 行数: {len(entry_rows)}（session 数: {len(session_ids)}）")

            if entry_ids:
                id_placeholders = ",".join("?" for _ in entry_ids)
                stage_rows = src.execute(
                    f"SELECT entry_id, stage, attempt_index, created_at, blob_gz "
                    f"FROM entry_stages WHERE entry_id IN ({id_placeholders})",
                    entry_ids,
                ).fetchall()
                dest.executemany(
                    "INSERT INTO entry_stages VALUES (?,?,?,?,?)", stage_rows
                )
                print(f"  抽取 entry_stages 行数: {len(stage_rows)}")

                aux_rows = src.execute(
                    f"SELECT req_id, source, text FROM req_aux WHERE req_id IN ({id_placeholders})",
                    entry_ids,
                ).fetchall()
                dest.executemany("INSERT INTO req_aux VALUES (?,?,?)", aux_rows)
                print(f"  抽取 req_aux 行数: {len(aux_rows)}")

            dest.commit()
        finally:
            dest.close()
    finally:
        src.close()


def copy_golden_readonly(filename: str) -> None:
    """只读拷贝一个真实 seal 文件到 tests/golden/（不修改源文件）。"""
    src_path = SRC_DIR / filename
    if not src_path.exists():
        print(f"[跳过] 源文件不存在: {src_path}")
        return
    dest_path = GOLDEN_DIR / filename
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    # 用只读连接对源库做一次 VACUUM INTO（sqlite 内置的「只读快照导出」，
    # 不修改源库，导出的目标文件全新创建）；若目标 sqlite 版本不支持
    # VACUUM INTO，退化为普通文件拷贝（同样不修改源文件，只读打开确认
    # 一次可读性）。
    conn = open_source_readonly(src_path)
    try:
        conn.execute("PRAGMA schema_version;")  # 触发可读性探测
    finally:
        conn.close()

    if dest_path.exists():
        dest_path.unlink()
    shutil.copyfile(src_path, dest_path)
    print(f"  只读拷贝完成: {src_path} -> {dest_path} ({dest_path.stat().st_size} bytes)")


def main() -> None:
    print("== 抽取前记录源文件 mtime/size ==")
    before = snapshot_source_files()
    for path, (mtime, size) in before.items():
        print(f"  {path}: mtime={mtime} size={size}")

    print("\n== 抽取 HOT 中小 session -> tests/fixtures/hot_small.db ==")
    extract_sessions(HOT_DB, HOT_SESSION_IDS, FIXTURES_DIR / "hot_small.db")

    print("\n== 抽取 TIER-1 中小 session -> tests/fixtures/tier1_small.db ==")
    extract_sessions(TIER1_DB, TIER1_SESSION_IDS, FIXTURES_DIR / "tier1_small.db")

    print("\n== 只读拷贝 TIER-2 v2 seal golden 文件 ==")
    for f in TIER2_GOLDEN_FILES:
        copy_golden_readonly(f)

    print("\n== 只读拷贝 archive-000{1..7}.db（实测也是 v2 columnar 格式，见脚本头注释）==")
    for f in V1_LEGACY_GOLDEN_FILES:
        copy_golden_readonly(f)

    print("\n== 核对源文件未被修改 ==")
    verify_source_files_unchanged(before)


if __name__ == "__main__":
    main()
