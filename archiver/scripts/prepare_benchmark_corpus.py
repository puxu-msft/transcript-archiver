#!/usr/bin/env python3
"""从一致性备份只读抽取固定 top-3 性能语料。

源库始终通过 SQLite `mode=ro` URI ATTACH，目标文件必须不存在。产物旁边
写入 JSON manifest，记录源/目标 SHA-256、schema、行数和压缩源字节，供
性能结果复现和防止语料漂移。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Iterable

TOP3_SESSION_IDS = (
    "1a1428a4-9c8e-4a9d-98f3-08d5bf495030",
    "e6ffc6de-df8f-4158-a8a1-dda3da2e818c",
    "aca9db5c-19cc-44e9-a595-a201c11dc840",
)
TABLES = (
    "entries_v2",
    "entry_stages",
    "req_aux",
    "req_msg",
    "msg_blob",
    "response_sessions",
)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def require_tables(connection: sqlite3.Connection, tables: Iterable[str]) -> None:
    present = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM main.sqlite_master WHERE type='table'"
        )
    }
    missing = set(tables) - present
    if missing:
        raise RuntimeError(f"源库缺少基准所需表: {sorted(missing)}")


def prepare(source: Path, destination: Path) -> dict[str, object]:
    if not source.is_file():
        raise FileNotFoundError(f"源库不存在: {source}")
    if destination.exists() or destination.with_suffix(destination.suffix + ".json").exists():
        raise FileExistsError(f"拒绝覆盖既有基准产物: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)

    source_uri = f"file:{source.resolve()}?mode=ro"
    connection = sqlite3.connect(source_uri, uri=True)
    connection.execute("ATTACH DATABASE ? AS corpus", (str(destination.resolve()),))
    try:
        require_tables(connection, TABLES)
        session_placeholders = ",".join("?" for _ in TOP3_SESSION_IDS)
        connection.execute("PRAGMA corpus.auto_vacuum = INCREMENTAL")

        for table in TABLES:
            create_sql = connection.execute(
                "SELECT sql FROM main.sqlite_master WHERE type='table' AND name=?",
                (table,),
            ).fetchone()[0]
            definition_start = create_sql.index("(")
            connection.execute(
                f"CREATE TABLE corpus.{quoted(table)} " + create_sql[definition_start:]
            )

        connection.execute(
            f"INSERT INTO corpus.entries_v2 SELECT * FROM main.entries_v2 "
            f"WHERE session_id IN ({session_placeholders})",
            TOP3_SESSION_IDS,
        )
        connection.execute(
            "INSERT INTO corpus.entry_stages SELECT * FROM main.entry_stages "
            "WHERE entry_id IN (SELECT id FROM corpus.entries_v2)"
        )
        connection.execute(
            "INSERT INTO corpus.req_aux SELECT * FROM main.req_aux "
            "WHERE req_id IN (SELECT id FROM corpus.entries_v2)"
        )
        connection.execute(
            "INSERT INTO corpus.req_msg SELECT * FROM main.req_msg "
            "WHERE req_id IN (SELECT id FROM corpus.entries_v2)"
        )
        connection.execute(
            "INSERT INTO corpus.msg_blob SELECT * FROM main.msg_blob "
            "WHERE hash IN (SELECT DISTINCT hash FROM corpus.req_msg)"
        )
        connection.execute(
            "INSERT INTO corpus.response_sessions SELECT * FROM main.response_sessions "
            "WHERE session_id IN (SELECT DISTINCT session_id FROM corpus.entries_v2)"
        )

        for index_name, index_sql in connection.execute(
            "SELECT name, sql FROM main.sqlite_master "
            "WHERE type='index' AND tbl_name IN "
            "('entries_v2','entry_stages','req_aux','req_msg','msg_blob','response_sessions') "
            "AND sql IS NOT NULL ORDER BY name"
        ):
            on_position = index_sql.upper().index(" ON ")
            connection.execute(
                f"CREATE INDEX corpus.{quoted(index_name)}" + index_sql[on_position:]
            )
        connection.commit()

        sessions = []
        for session_id in TOP3_SESSION_IDS:
            entry_count = connection.execute(
                "SELECT COUNT(*) FROM corpus.entries_v2 WHERE session_id=?", (session_id,)
            ).fetchone()[0]
            if entry_count == 0:
                raise RuntimeError(f"固定 session 在源库中不存在: {session_id}")
            compressed_bytes = connection.execute(
                "SELECT COALESCE(SUM(LENGTH(blob_gz)), 0) + "
                "COALESCE((SELECT SUM(LENGTH(blob_gz)) FROM corpus.entry_stages "
                "WHERE entry_id IN (SELECT id FROM corpus.entries_v2 WHERE session_id=?)), 0) "
                "FROM corpus.entries_v2 WHERE session_id=?",
                (session_id, session_id),
            ).fetchone()[0]
            sessions.append(
                {
                    "session_id": session_id,
                    "entry_count": entry_count,
                    "compressed_source_bytes": compressed_bytes,
                }
            )

        source_schema = {
            table: [
                {"name": row[1], "type": row[2], "not_null": bool(row[3]), "pk": row[5]}
                for row in connection.execute(f"PRAGMA main.table_info({quoted(table)})")
            ]
            for table in TABLES
        }
        corpus_schema = {
            table: [
                {"name": row[1], "type": row[2], "not_null": bool(row[3]), "pk": row[5]}
                for row in connection.execute(f"PRAGMA corpus.table_info({quoted(table)})")
            ]
            for table in TABLES
        }
        table_rows = {
            table: connection.execute(
                f"SELECT COUNT(*) FROM corpus.{quoted(table)}"
            ).fetchone()[0]
            for table in TABLES
        }
    except Exception:
        connection.close()
        destination.unlink(missing_ok=True)
        raise
    finally:
        try:
            connection.execute("DETACH DATABASE corpus")
        except sqlite3.Error:
            pass
        connection.close()

    manifest = {
        "format_version": 1,
        "source_path": str(source.resolve()),
        "source_size_bytes": source.stat().st_size,
        "source_sha256": sha256(source),
        "destination_path": str(destination.resolve()),
        "destination_size_bytes": destination.stat().st_size,
        "destination_sha256": sha256(destination),
        "sessions": sessions,
        "table_rows": table_rows,
        "source_schema": source_schema,
        "corpus_schema": corpus_schema,
    }
    manifest_path = destination.with_suffix(destination.suffix + ".json")
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--source",
        type=Path,
        default=Path.home() / "archiver-run" / "history.db.bak",
    )
    parser.add_argument(
        "--destination",
        type=Path,
        default=Path.home() / "archiver-bench" / "top3-corpus.db",
    )
    args = parser.parse_args()
    manifest = prepare(args.source, args.destination)
    print(json.dumps(manifest, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
