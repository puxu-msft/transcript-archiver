//! 运行时合成的 SQLite 测试夹具。
//!
//! 测试数据库必须只创建在 `tempfile` 目录中，绝不能把真实或生成的
//! `history.db`、`archive.db`、seal 文件提交到 Git。

#![allow(dead_code)]

use std::io::Write;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, params};
use serde_json::{Value, json};

pub const SYNTHETIC_SEAL_SESSION_ID: &str = "synthetic-seal-session";
pub const SYNTHETIC_SEAL_FILE: &str = "archive-t2-synthetic-seal-session.db";

fn zstd_json(value: &Value) -> Vec<u8> {
    zstd::stream::encode_all(serde_json::to_vec(value).unwrap().as_slice(), 3).unwrap()
}

fn gzip_json(value: &Value) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(&serde_json::to_vec(value).unwrap())
        .unwrap();
    encoder.finish().unwrap()
}

/// 创建包含两个 session、完整标量列、四种 stage 行、`request_group`
/// 展开成员及三类 aux facet 的 HOT/TIER-1 同构夹具。
pub fn create_history_fixture(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (
            id TEXT PRIMARY KEY,
            session_id TEXT,
            agent_id TEXT,
            started_at INTEGER NOT NULL,
            ended_at INTEGER,
            duration_ms INTEGER,
            model TEXT,
            endpoint TEXT,
            transport TEXT,
            status TEXT NOT NULL,
            input_tokens INTEGER,
            output_tokens INTEGER,
            cache_read INTEGER,
            cache_creation INTEGER,
            reasoning_tokens INTEGER,
            usage_normalized INTEGER NOT NULL DEFAULT 0,
            stages_migrated INTEGER NOT NULL DEFAULT 0,
            cache_write_backfilled INTEGER NOT NULL DEFAULT 0,
            stop_reason TEXT,
            error_message TEXT,
            message_count INTEGER,
            preview_text TEXT,
            response_preview_text TEXT,
            pid INTEGER,
            boot_time INTEGER,
            git_sha TEXT,
            pinned INTEGER NOT NULL DEFAULT 0,
            request_bytes INTEGER,
            response_bytes INTEGER,
            multiplier REAL,
            client_stream_open_ms INTEGER,
            client_first_real_ms INTEGER,
            buffer_hold_start_ms INTEGER,
            blob_gz BLOB NOT NULL,
            prev_req_id TEXT,
            raw_path TEXT
         );
         CREATE TABLE entry_stages (
            entry_id TEXT NOT NULL,
            stage TEXT NOT NULL,
            attempt_index INTEGER NOT NULL,
            created_at INTEGER NOT NULL,
            blob_gz BLOB NOT NULL
         );
         CREATE TABLE req_aux (
            req_id TEXT NOT NULL,
            source TEXT NOT NULL,
            text TEXT NOT NULL,
            PRIMARY KEY (req_id, source)
         );",
    )
    .unwrap();

    for i in 0..3i64 {
        let id = format!("synthetic-entry-{i}");
        let session_id = if i < 2 {
            "synthetic-session-alpha"
        } else {
            "synthetic-session-beta"
        };
        let started_at = 1_780_000_000_000i64 + i * 1_000;
        let head = json!({
            "id": id,
            "sessionId": session_id,
            "headOnlyDiagnostic": {"sequence": i, "unicode": "组合字符 é"}
        });
        let head_blob = if i % 2 == 0 {
            zstd_json(&head)
        } else {
            gzip_json(&head)
        };
        let previous_id = (i > 0).then(|| format!("synthetic-entry-{}", i - 1));

        conn.execute(
            "INSERT INTO entries_v2 (
                id, session_id, agent_id, started_at, ended_at, duration_ms,
                model, endpoint, transport, status, input_tokens, output_tokens,
                cache_read, cache_creation, reasoning_tokens, usage_normalized,
                stages_migrated, cache_write_backfilled, stop_reason, error_message,
                message_count, preview_text, response_preview_text, pid, boot_time,
                git_sha, pinned, request_bytes, response_bytes, multiplier,
                client_stream_open_ms, client_first_real_ms, buffer_hold_start_ms,
                blob_gz, prev_req_id, raw_path
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12,
                ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23,
                ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32, ?33, ?34,
                ?35, ?36
             )",
            params![
                id,
                session_id,
                format!("synthetic-agent-{}", i % 2),
                started_at,
                started_at + 250,
                250i64,
                "claude-synthetic",
                "/v1/messages",
                "sse",
                "completed",
                100 + i,
                20 + i,
                50 + i,
                5 + i,
                3 + i,
                1i64,
                1i64,
                1i64,
                "end_turn",
                Option::<String>::None,
                2 + i,
                format!("request preview {i}"),
                format!("response preview {i}"),
                4_000 + i,
                1_779_999_000_000i64,
                "synthetic-git-sha",
                0i64,
                1_024 + i,
                2_048 + i,
                1.25f64,
                10 + i,
                20 + i,
                30 + i,
                head_blob,
                previous_id,
                format!("/tmp/synthetic/{i}.json"),
            ],
        )
        .unwrap();

        let stages = [
            (
                "client_request",
                -1,
                json!({
                    "model": "claude-synthetic",
                    "messages": [{"role": "user", "content": format!("request {i}")}],
                    "stream": true
                }),
            ),
            (
                "client_response",
                -1,
                json!({"status": 200, "body": {"content": format!("response {i}")}}),
            ),
            (
                "request_group",
                -1,
                json!([
                    {
                        "stage": "effective_source",
                        "attemptIndex": 0,
                        "payload": {"body": {"source": format!("effective {i}")}}
                    },
                    {
                        "stage": "upstream_request",
                        "attemptIndex": 0,
                        "payload": {"body": {"messages": [{"role": "user", "content": format!("upstream {i}")}]}}
                    }
                ]),
            ),
            (
                "upstream_response",
                0,
                json!({
                    "status": 200,
                    "attempts": [{
                        "index": 0,
                        "sseEvents": [
                            {"offsetMs": 1, "type": "message_start", "raw": "{}"},
                            {"offsetMs": 2, "type": "content_block_delta", "raw": format!("delta-{i}")}
                        ]
                    }]
                }),
            ),
        ];

        for (stage_index, (stage, attempt_index, payload)) in stages.into_iter().enumerate() {
            let blob = if stage_index % 2 == 0 {
                zstd_json(&payload)
            } else {
                gzip_json(&payload)
            };
            conn.execute(
                "INSERT INTO entry_stages (entry_id, stage, attempt_index, created_at, blob_gz) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![id, stage, attempt_index, started_at + stage_index as i64, blob],
            )
            .unwrap();
        }

        for (source, text) in [
            ("req-headers", format!("{{\"x-request-id\":\"{id}\"}}")),
            ("resp-headers", "{\"content-type\":\"text/event-stream\"}".to_string()),
            ("rewrites-resp", format!("{{\"sequence\":{i}}}")),
        ] {
            conn.execute(
                "INSERT INTO req_aux (req_id, source, text) VALUES (?1, ?2, ?3)",
                params![id, source, text],
            )
            .unwrap();
        }
    }

    path
}

pub fn synthetic_seal_entries() -> Vec<Value> {
    (0..3)
        .map(|i| {
            json!({
                "id": format!("synthetic-sealed-entry-{i}"),
                "sessionId": SYNTHETIC_SEAL_SESSION_ID,
                "startedAt": 1_780_100_000_000i64 + i,
                "status": "completed",
                "model": {"resolved": "claude-synthetic"},
                "clientRequest": {
                    "messages": [{"role": "user", "content": format!("sealed request {i}")}]
                },
                "clientResponse": {"body": {"content": format!("sealed response {i}")}},
                "attempts": [{
                    "index": 0,
                    "effectiveSource": {"body": {"source": format!("sealed source {i}")}},
                    "upstreamRequest": {"body": {"sequence": i}},
                    "upstreamResponse": {"body": {"sequence": i, "ok": true}}
                }]
            })
        })
        .collect()
}

fn seal_columns() -> [(&'static str, &'static str); 8] {
    [
        ("[\"id\"]", "id"),
        ("[\"sessionId\"]", "sessionId"),
        ("[\"startedAt\"]", "startedAt"),
        ("[\"status\"]", "status"),
        ("[\"model\"]", "model"),
        ("[\"clientRequest\"]", "clientRequest"),
        ("[\"clientResponse\"]", "clientResponse"),
        ("[\"attempts\"]", "attempts"),
    ]
}

fn embedded_seal_columns() -> [&'static str; 8] {
    [
        "id",
        "sessionId",
        "startedAt",
        "status",
        "model",
        "clientRequest",
        "clientResponse",
        "attempts",
    ]
}

/// 创建上游 v2 的 `sealed_column(name, idx, blob)` 独立索引布局。
pub fn create_separate_idx_seal_fixture(dir: &Path, filename: &str) -> PathBuf {
    let path = dir.join(filename);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
         CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
    )
    .unwrap();

    let entries = synthetic_seal_entries();
    let entry_ids: Vec<String> = entries
        .iter()
        .map(|entry| entry["id"].as_str().unwrap().to_string())
        .collect();
    let columns: Vec<&str> = seal_columns().iter().map(|(name, _)| *name).collect();
    let meta = json!({
        "format": 2,
        "count": entries.len(),
        "windowLog": 24,
        "columns": columns,
        "entryIds": entry_ids,
    });
    conn.execute(
        "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
        [meta.to_string()],
    )
    .unwrap();

    let indices: Vec<usize> = (0..entries.len()).collect();
    let idx_bytes = serde_json::to_vec(&indices).unwrap();
    for (column_name, field_name) in seal_columns() {
        let mut ndjson = String::new();
        for entry in &entries {
            ndjson.push_str(&entry[field_name].to_string());
            ndjson.push('\n');
        }
        let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 3).unwrap();
        conn.execute(
            "INSERT INTO sealed_column (name, idx, blob) VALUES (?1, ?2, ?3)",
            params![column_name, idx_bytes, compressed],
        )
        .unwrap();
    }

    path
}

/// 创建历史 v2 的 `sealed_column(name, blob)` 内嵌 `idx`/`vals` 布局。
pub fn create_embedded_idx_seal_fixture(dir: &Path, filename: &str) -> PathBuf {
    let path = dir.join(filename);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
         CREATE TABLE sealed_column (name TEXT PRIMARY KEY, blob BLOB NOT NULL);",
    )
    .unwrap();

    let entries = synthetic_seal_entries();
    let entry_ids: Vec<String> = entries
        .iter()
        .map(|entry| entry["id"].as_str().unwrap().to_string())
        .collect();
    let columns = embedded_seal_columns();
    let meta = json!({
        "format": 2,
        "count": entries.len(),
        "windowLog": 27,
        "columns": columns,
        "entryIds": entry_ids,
    });
    conn.execute(
        "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
        [meta.to_string()],
    )
    .unwrap();

    let indices: Vec<usize> = (0..entries.len()).collect();
    for field_name in embedded_seal_columns() {
        let values: Vec<Value> = entries
            .iter()
            .map(|entry| entry[field_name].clone())
            .collect();
        let embedded = json!({"idx": indices, "vals": values});
        let compressed = zstd::stream::encode_all(embedded.to_string().as_bytes(), 3).unwrap();
        conn.execute(
            "INSERT INTO sealed_column (name, blob) VALUES (?1, ?2)",
            params![field_name, compressed],
        )
        .unwrap();
    }

    path
}
