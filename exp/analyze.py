#!/usr/bin/env python3
"""量化 copilot-api history.db 的 session 内语义无损压缩收益。

三条正交收益轴：
  1) 去重轴    : messages/tools/system 的 session 内内容寻址去重
  2) 编码轴    : JSON -> 紧凑二进制 (msgpack) 消除结构包装冗余
  3) 列式轴    : sseEvents JSON -> 列式 (parquet, 字典+delta) 消除结构冗余

判等：语义无损下，去重单元取其 canonical msgpack（object key 排序，array 顺序保留）
      —— 即最终真正落盘形态。hash(sha256) 仅做候选分桶，桶内做完整字节比对判等，
      并统计"同 hash 不同字节"真实碰撞数以评估碰撞率。

只读打开原库，不修改。
"""
from __future__ import annotations
import argparse, io, json, sqlite3, sys, hashlib, os
from collections import defaultdict
from dataclasses import dataclass, field

import zstandard as zstd
import msgpack
import pyarrow as pa
import pyarrow.parquet as pq

DB_DEFAULT = os.path.expanduser("~/.local/share/copilot-api/history.db")
ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
STAGES = ("client_request", "request_group", "upstream_response", "client_response")
AUX_SOURCES = ("rewrites-req", "rewrites-resp", "req-headers", "resp-headers")

# 语义数组：其元素被抽为独立去重单元；其余留在 skeleton
UNIT_ARRAY_KEYS = {"messages": "message", "tools": "tool", "system": "system_block"}

_dctx = zstd.ZstdDecompressor()


def maybe_decompress(b: bytes) -> bytes:
    if b[:4] == ZSTD_MAGIC:
        return _dctx.decompress(b, max_output_size=512 * 1024 * 1024)
    return b


def canon(o):
    """规范化：object key 排序（key 顺序非语义），array 顺序保留（是语义）。"""
    if isinstance(o, dict):
        return {k: canon(o[k]) for k in sorted(o)}
    if isinstance(o, list):
        return [canon(x) for x in o]
    return o


def canon_msgpack(o) -> bytes:
    return msgpack.packb(canon(o), use_bin_type=True)


def compact_json_len(o) -> int:
    return len(json.dumps(o, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


@dataclass
class TypeStat:
    occ: int = 0            # 出现次数（未去重）
    raw_json: int = 0       # 所有出现的紧凑 JSON 字节和（逻辑总量）
    l1_msgpack: int = 0     # stage 内去重后 msgpack 字节和
    uniq: int = 0           # session 内唯一单元数
    l2_msgpack: int = 0     # session 内去重后 msgpack 字节和
    l2_json: int = 0        # session 内唯一单元的紧凑 JSON 字节和（编码轴对比用）


@dataclass
class SessionResult:
    session_id: str
    n_entries: int = 0
    l0_zstd: int = 0        # 现状：blob_gz 字节和（≈磁盘占用）
    raw_decompressed: int = 0
    types: dict = field(default_factory=lambda: defaultdict(TypeStat))
    collisions: int = 0     # 同 sha256 不同 msgpack 字节的真实碰撞数
    # sse 列式
    sse_events: int = 0
    sse_raw_json: int = 0   # sseEvents 作为 JSON 单元的字节
    sse_parquet: int = 0    # 列式 parquet(zstd) 字节
    sse_json_zstd: int = 0  # 对照：sse JSON 直接 zstd
    # 最终落盘
    units_msgpack_zstd: int = 0  # 去重后唯一单元(msgpack)整体 zstd


def emit_units(obj, sink):
    """递归抽取。sink(type, obj) 收集去重单元；返回 skeleton（大数组挖成 ref 计数）。
    sseEvents 单独经 sink('__sse__', event) 走列式。"""
    if isinstance(obj, dict):
        skel = {}
        for k, v in obj.items():
            if k in UNIT_ARRAY_KEYS and isinstance(v, list):
                utype = UNIT_ARRAY_KEYS[k]
                for elem in v:
                    sink(utype, elem)
                skel[k] = {"$units": len(v)}
            elif k == "sseEvents" and isinstance(v, list):
                for elem in v:
                    sink("__sse__", elem)
                skel[k] = {"$sse": len(v)}
            elif k == "headers" and isinstance(v, dict):
                sink("headers", v)
                skel[k] = "$headers"
            else:
                skel[k] = emit_units(v, sink)
        return skel
    if isinstance(obj, list):
        return [emit_units(x, sink) for x in obj]
    return obj


def load_blobs(db, entry_id):
    """yield (label, raw_bytes) —— 该 entry 的全部 stage + aux blob，已解压。"""
    for stage, blob in db.execute(
        "SELECT stage, blob_gz FROM entry_stages WHERE entry_id=?", (entry_id,)
    ):
        yield stage, maybe_decompress(blob)
    for source, text in db.execute(
        "SELECT source, text FROM req_aux WHERE req_id=?", (entry_id,)
    ):
        b = text.encode("utf-8") if isinstance(text, str) else text
        yield f"aux:{source}", maybe_decompress(b)


def process_session(db, session_id, zlevel) -> SessionResult:
    r = SessionResult(session_id=session_id)
    entries = [row[0] for row in db.execute(
        "SELECT id FROM entries_v2 WHERE session_id=? ORDER BY started_at", (session_id,))]
    r.n_entries = len(entries)

    # session 级去重表: sha256 -> (msgpack_bytes, type)
    uniq: dict[bytes, bytes] = {}
    uniq_type: dict[bytes, str] = {}
    sse_off: list[int] = []
    sse_type: list[str] = []
    sse_raw: list[str] = []

    for eid in entries:
        entry_local_seen: set[bytes] = set()  # L1: stage 内去重
        for label, raw in load_blobs(db, eid):
            r.raw_decompressed += len(raw)
            try:
                obj = json.loads(raw)
            except Exception:
                # 非 JSON：整块作为一个 skeleton 单元（仍无损，去重率下降）
                obj = {"$opaque": raw.decode("utf-8", "replace")}

            skel_units: list[tuple[str, object]] = []

            def sink(utype, o):
                if utype == "__sse__":
                    # sseEvents 走列式，不进 msgpack 去重池
                    r.sse_events += 1
                    r.sse_raw_json += compact_json_len(o)
                    if isinstance(o, dict):
                        sse_off.append(o.get("offsetMs"))
                        sse_type.append(o.get("type"))
                        raw_field = o.get("raw")
                        if raw_field is not None and not isinstance(raw_field, str):
                            raw_field = json.dumps(raw_field, separators=(",", ":"), ensure_ascii=False)
                        sse_raw.append(raw_field)
                    else:
                        sse_off.append(None); sse_type.append(None)
                        sse_raw.append(json.dumps(o, ensure_ascii=False))
                    return
                skel_units.append((utype, o))

            skeleton = emit_units(obj, sink)
            skel_units.append(("skeleton", skeleton))

            for utype, o in skel_units:
                mp = canon_msgpack(o)
                ts = r.types[utype]
                ts.occ += 1
                ts.raw_json += compact_json_len(o)
                sha = hashlib.sha256(mp).digest()
                # L1: stage 内去重
                if sha not in entry_local_seen:
                    entry_local_seen.add(sha)
                    ts.l1_msgpack += len(mp)
                # L2: session 内去重 + 完整字节比对判碰撞
                if sha in uniq:
                    if uniq[sha] != mp:
                        r.collisions += 1  # sha 相同但字节不同 —— 真实碰撞
                else:
                    uniq[sha] = mp
                    uniq_type[sha] = utype

    # L2 汇总（按类型）
    for sha, mp in uniq.items():
        ts = r.types[uniq_type[sha]]
        ts.uniq += 1
        ts.l2_msgpack += len(mp)
        ts.l2_json += compact_json_len(msgpack.unpackb(mp, raw=False))

    # 最终落盘：唯一单元 msgpack 拼接 -> zstd
    cctx = zstd.ZstdCompressor(level=zlevel)
    if uniq:
        buf = b"".join(uniq.values())
        r.units_msgpack_zstd = len(cctx.compress(buf))

    # sseEvents 列式 parquet(zstd)
    if r.sse_events:
        table = pa.table({
            "offsetMs": pa.array(sse_off, type=pa.int64()),
            "type": pa.array(sse_type, type=pa.string()).dictionary_encode(),
            "raw": pa.array(sse_raw, type=pa.string()),
        })
        sink_buf = io.BytesIO()
        pq.write_table(table, sink_buf, compression="zstd", compression_level=zlevel)
        r.sse_parquet = sink_buf.tell()
        # 对照：sse JSON 直接 zstd
        sse_json = json.dumps(
            [{"offsetMs": o, "type": t, "raw": rw} for o, t, rw in zip(sse_off, sse_type, sse_raw)],
            separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        r.sse_json_zstd = len(cctx.compress(sse_json))

    # L0 baseline
    row = db.execute(
        "SELECT COALESCE(SUM(LENGTH(blob_gz)),0) FROM entry_stages "
        "WHERE entry_id IN (SELECT id FROM entries_v2 WHERE session_id=?)", (session_id,)).fetchone()
    aux = db.execute(
        "SELECT COALESCE(SUM(LENGTH(text)),0) FROM req_aux "
        "WHERE req_id IN (SELECT id FROM entries_v2 WHERE session_id=?)", (session_id,)).fetchone()
    r.l0_zstd = (row[0] or 0) + (aux[0] or 0)
    return r


def human(n):
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024:
            return f"{n:.1f}{unit}" if unit != "B" else f"{int(n)}B"
        n /= 1024
    return f"{n:.1f}PB"


def pct(part, whole):
    return f"{100*part/whole:.1f}%" if whole else "—"


def render_report(results: list[SessionResult], scope: str) -> str:
    L = []
    agg = SessionResult(session_id="__ALL__")
    tt: dict[str, TypeStat] = defaultdict(TypeStat)
    for r in results:
        agg.n_entries += r.n_entries
        agg.l0_zstd += r.l0_zstd
        agg.raw_decompressed += r.raw_decompressed
        agg.collisions += r.collisions
        agg.sse_events += r.sse_events
        agg.sse_raw_json += r.sse_raw_json
        agg.sse_parquet += r.sse_parquet
        agg.sse_json_zstd += r.sse_json_zstd
        agg.units_msgpack_zstd += r.units_msgpack_zstd
        for k, s in r.types.items():
            a = tt[k]
            a.occ += s.occ; a.raw_json += s.raw_json; a.l1_msgpack += s.l1_msgpack
            a.uniq += s.uniq; a.l2_msgpack += s.l2_msgpack; a.l2_json += s.l2_json

    l2_msgpack = sum(s.l2_msgpack for s in tt.values())
    l2_json = sum(s.l2_json for s in tt.values())
    l1_msgpack = sum(s.l1_msgpack for s in tt.values())
    raw_json = sum(s.raw_json for s in tt.values())
    final = agg.units_msgpack_zstd + agg.sse_parquet

    L.append(f"# copilot-api history.db 压缩收益量化报告\n")
    L.append(f"- 口径：{scope}，session 内语义无损去重 + 二进制编码 + sseEvents 列式")
    L.append(f"- 覆盖 session：{len(results)}，entry：{agg.n_entries}")
    L.append(f"- **sha256 分桶 + 完整字节比对，真实碰撞数：{agg.collisions}**（0 = 去重完全无损）\n")

    L.append("## 分层收益（非 sseEvents 语义单元）\n")
    L.append("| 层 | 说明 | 大小 | vs L0 |")
    L.append("|---|---|--:|--:|")
    L.append(f"| L0 baseline | 现状 blob_gz+aux 落盘（≈磁盘） | {human(agg.l0_zstd)} | 100% |")
    L.append(f"| — raw | 解压后原始字节（含 sse） | {human(agg.raw_decompressed)} | {pct(agg.raw_decompressed, agg.l0_zstd)} |")
    L.append(f"| — 逻辑 JSON | 单元紧凑 JSON 总量（未去重） | {human(raw_json)} | {pct(raw_json, agg.l0_zstd)} |")
    L.append(f"| L1 stage 内去重 | 每 entry 内去重(msgpack) | {human(l1_msgpack)} | {pct(l1_msgpack, agg.l0_zstd)} |")
    L.append(f"| L2 session 内去重 | +跨 entry 去重(msgpack) | {human(l2_msgpack)} | {pct(l2_msgpack, agg.l0_zstd)} |")
    L.append(f"| L2 (JSON 对照) | 同上但用紧凑 JSON | {human(l2_json)} | {pct(l2_json, agg.l0_zstd)} |")
    L.append(f"| **L2 + zstd** | 唯一单元(msgpack)整体 zstd | **{human(agg.units_msgpack_zstd)}** | **{pct(agg.units_msgpack_zstd, agg.l0_zstd)}** |")
    L.append("")
    L.append(f"- 编码轴（去重后 JSON→msgpack）：{human(l2_json)} → {human(l2_msgpack)}（省 {pct(l2_json-l2_msgpack, l2_json)}）")
    L.append(f"- 去重轴（逻辑 JSON→L2）：{human(raw_json)} → {human(l2_msgpack)}（{raw_json/max(l2_msgpack,1):.1f}×）\n")

    L.append("## sseEvents 列式轴\n")
    L.append("| 方案 | 大小 | vs JSON |")
    L.append("|---|--:|--:|")
    L.append(f"| 逻辑 JSON（未压缩） | {human(agg.sse_raw_json)} | 100% |")
    L.append(f"| JSON + zstd | {human(agg.sse_json_zstd)} | {pct(agg.sse_json_zstd, agg.sse_raw_json)} |")
    L.append(f"| **列式 parquet(zstd)** | **{human(agg.sse_parquet)}** | **{pct(agg.sse_parquet, agg.sse_raw_json)}** |")
    L.append(f"\n- sse 事件数：{agg.sse_events}（保留 offsetMs 时序 + type + raw 上游原始值）\n")

    L.append("## 分项贡献（按单元类型）\n")
    L.append("| 类型 | 出现 | 唯一 | 逻辑JSON | L2(msgpack) | 去重率 |")
    L.append("|---|--:|--:|--:|--:|--:|")
    for k in sorted(tt, key=lambda k: -tt[k].raw_json):
        s = tt[k]
        dedup = pct(s.raw_json - s.l2_msgpack, s.raw_json)
        L.append(f"| {k} | {s.occ} | {s.uniq} | {human(s.raw_json)} | {human(s.l2_msgpack)} | {dedup} |")
    sse_dedup = pct(agg.sse_raw_json - agg.sse_parquet, agg.sse_raw_json)
    L.append(f"| sse_event | {agg.sse_events} | (列式) | {human(agg.sse_raw_json)} | {human(agg.sse_parquet)} | {sse_dedup} |")
    L.append("")

    L.append("## 总账\n")
    L.append(f"- 现状 L0：**{human(agg.l0_zstd)}**")
    L.append(f"- 最终落盘（L2 msgpack+zstd 单元 + sse 列式 parquet）：**{human(final)}**")
    L.append(f"- **压缩比：{agg.l0_zstd/max(final,1):.1f}× （降到 {pct(final, agg.l0_zstd)}）**\n")

    L.append("## per-session（前 20）\n")
    L.append("| session | entries | L0 | 最终 | 比 |")
    L.append("|---|--:|--:|--:|--:|")
    for r in sorted(results, key=lambda r: -r.l0_zstd)[:20]:
        f = r.units_msgpack_zstd + r.sse_parquet
        L.append(f"| {r.session_id[:12]} | {r.n_entries} | {human(r.l0_zstd)} | {human(f)} | {r.l0_zstd/max(f,1):.1f}× |")
    return "\n".join(L) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DB_DEFAULT)
    ap.add_argument("--sample", type=int, default=0, help="只处理体积最大的 N 个 session")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--zlevel", type=int, default=19)
    ap.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "report", "report.md"))
    args = ap.parse_args()

    if not args.all and not args.sample:
        args.sample = 5  # 默认快速验证

    db = sqlite3.connect(f"file:{args.db}?mode=ro", uri=True)
    # 按 session 体积排序
    sessions = [row[0] for row in db.execute("""
        SELECT e.session_id
        FROM entries_v2 e
        JOIN entry_stages s ON s.entry_id = e.id
        WHERE e.session_id IS NOT NULL
        GROUP BY e.session_id
        ORDER BY SUM(LENGTH(s.blob_gz)) DESC
    """)]
    if not args.all:
        sessions = sessions[:args.sample]
    scope = "全量" if args.all else f"采样 top-{len(sessions)}"

    results = []
    for i, sid in enumerate(sessions, 1):
        r = process_session(db, sid, args.zlevel)
        results.append(r)
        f = r.units_msgpack_zstd + r.sse_parquet
        print(f"[{i}/{len(sessions)}] {sid[:12]} entries={r.n_entries} "
              f"L0={human(r.l0_zstd)} final={human(f)} "
              f"ratio={r.l0_zstd/max(f,1):.1f}x collisions={r.collisions}", file=sys.stderr)

    report = render_report(results, scope)
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w") as fh:
        fh.write(report)
    print(f"\n报告已写入 {args.out}", file=sys.stderr)
    print(report)


if __name__ == "__main__":
    main()
