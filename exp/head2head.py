"""头对头: v2(session-group 列式+zstd-LDM) vs 显式 message 去重。
在同一 session、同一源字节基线上比最终落盘字节，检验 ADR 否决 dedup 在超大 session 上是否仍成立。

v2 仿真尽量忠实于 tier2-archive.ts 的 v2 seal:
  - 整 session 所有 entry 的 stage payload 解压、组装
  - 按 top-level key 列式转置 (同类内容连续)
  - messages/sseEvents deepExtract 到独立列
  - 每值 NDJSON 一行, 整列单 zstd 流, L19 + LDM, windowLog=24 (16MB, = SEAL_WINDOW_LOG)
显式去重路线复用 analyze.py 的口径 (message 级内容寻址去重 + msgpack + sse 列式 parquet + zstd)。
"""
from __future__ import annotations
import sqlite3, json, os, sys, io, hashlib
from collections import defaultdict
import zstandard as zstd
import msgpack
import pyarrow as pa
import pyarrow.parquet as pq

DB = os.path.expanduser("~/.local/share/copilot-api/history.db")
ZMAGIC = b"\x28\xb5\x2f\xfd"
_dc = zstd.ZstdDecompressor()
dec = lambda b: _dc.decompress(b, max_output_size=512 * 1024 * 1024) if b[:4] == ZMAGIC else b

# v2 参数 (tier2-archive.ts: SEAL_WINDOW_LOG=24, zstd L19 + LDM)
# 可用 V2_WINDOW_LOG 环境变量覆盖窗口大小 (24=16MB 现状; 27=128MB, zstd --long) 做对照
_WLOG = int(os.environ.get("V2_WINDOW_LOG", "24"))
V2_PARAMS = zstd.ZstdCompressionParameters.from_level(19, enable_ldm=True, window_log=_WLOG)

EXTRACT_KEYS = {"messages", "sse_events", "sseEvents"}


def deep_extract(obj, key_hits):
    """把 EXTRACT_KEYS 命中的值收集到 key_hits[key]，返回挖空后的结构。"""
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if k in EXTRACT_KEYS and isinstance(v, list):
                key_hits[k].extend(v)
                out[k] = {"$n": len(v)}
            else:
                out[k] = deep_extract(v, key_hits)
        return out
    if isinstance(obj, list):
        return [deep_extract(x, key_hits) for x in obj]
    return obj


def load_entry_payloads(db, eid):
    """该 entry 的所有 stage payload (解压+parse) 以 (stagekey, obj) 形式产出。"""
    for stage, blob in db.execute("SELECT stage, blob_gz FROM entry_stages WHERE entry_id=?", (eid,)):
        try:
            yield stage, json.loads(dec(blob))
        except Exception:
            yield stage, {"$opaque": dec(blob).decode("utf-8", "replace")}
    # legacy head blob (若无 stage 行时 messages 在 head; 这里一并纳入源字节保证公平)
    row = db.execute("SELECT blob_gz FROM entries_v2 WHERE id=?", (eid,)).fetchone()
    for source, text in db.execute("SELECT source, text FROM req_aux WHERE req_id=?", (eid,)):
        b = text.encode() if isinstance(text, str) else text
        try:
            yield f"aux:{source}", json.loads(dec(b))
        except Exception:
            yield f"aux:{source}", {"$opaque": (dec(b)).decode("utf-8", "replace")}


class _ColStream:
    """一列的流式 zstd 压缩器: 逐值喂 NDJSON, 内存有界, 只留压缩计数。"""
    __slots__ = ("_sink", "_w")
    def __init__(self):
        self._sink = _CountSink()
        self._w = zstd.ZstdCompressor(compression_params=V2_PARAMS).stream_writer(self._sink)
    def feed(self, v):
        self._w.write(json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        self._w.write(b"\n")
    def close(self):
        self._w.close()
        return self._sink.n

class _CountSink:
    __slots__ = ("n",)
    def __init__(self): self.n = 0
    def write(self, b): self.n += len(b); return len(b)

def v2_seal(db, entries):
    """v2 仿真(流式内存有界): 列式转置 + deepExtract + 每列单 zstd 流 (L19+LDM,win24)。"""
    cols = {}  # colkey -> _ColStream
    def col(k):
        s = cols.get(k)
        if s is None: s = cols[k] = _ColStream()
        return s
    for eid in entries:
        for stagekey, obj in load_entry_payloads(db, eid):
            hits = defaultdict(list)
            skel = deep_extract(obj, hits)
            col(f"{stagekey}::skel").feed(skel)
            for k, vals in hits.items():
                cs = col(f"{stagekey}::{k}")
                for v in vals: cs.feed(v)
    return sum(cs.close() for cs in cols.values())


# ---- 显式去重路线 (analyze.py 口径的精简版) ----
def canon(o):
    if isinstance(o, dict): return {k: canon(o[k]) for k in sorted(o)}
    if isinstance(o, list): return [canon(x) for x in o]
    return o

UNIT_KEYS = {"messages": "message", "tools": "tool", "system": "system_block"}

def emit(obj, sink):
    if isinstance(obj, dict):
        skel = {}
        for k, v in obj.items():
            if k in UNIT_KEYS and isinstance(v, list):
                for e in v: sink(UNIT_KEYS[k], e)
                skel[k] = {"$n": len(v)}
            elif k in ("sseEvents", "sse_events") and isinstance(v, list):
                for e in v: sink("__sse__", e)
                skel[k] = {"$n": len(v)}
            else:
                skel[k] = emit(v, sink)
        return skel
    if isinstance(obj, list):
        return [emit(x, sink) for x in obj]
    return obj

def dedup_seal(db, entries):
    uniq = {}
    sse_off, sse_type, sse_raw = [], [], []
    for eid in entries:
        for stagekey, obj in load_entry_payloads(db, eid):
            units = []
            def sink(t, o):
                if t == "__sse__":
                    if isinstance(o, dict):
                        sse_off.append(o.get("offsetMs")); sse_type.append(o.get("type"))
                        rf = o.get("raw")
                        sse_raw.append(rf if isinstance(rf, str) or rf is None else json.dumps(rf, ensure_ascii=False))
                    else:
                        sse_off.append(None); sse_type.append(None); sse_raw.append(json.dumps(o, ensure_ascii=False))
                    return
                units.append((t, o))
            skel = emit(obj, sink)
            units.append(("skeleton", skel))
            for t, o in units:
                mp = msgpack.packb(canon(o), use_bin_type=True)
                uniq[hashlib.sha256(mp).digest()] = mp
    cc = zstd.ZstdCompressor(level=19)
    total = len(cc.compress(b"".join(uniq.values()))) if uniq else 0
    if sse_off:
        t = pa.table({"offsetMs": pa.array(sse_off, pa.int64()),
                      "type": pa.array(sse_type, pa.string()).dictionary_encode(),
                      "raw": pa.array(sse_raw, pa.string())})
        b = io.BytesIO(); pq.write_table(t, b, compression="zstd", compression_level=19)
        total += b.tell()
    return total, len(uniq)


def human(n):
    for u in ("B", "KB", "MB", "GB"):
        if abs(n) < 1024: return f"{n:.1f}{u}"
        n /= 1024
    return f"{n:.1f}TB"


def main():
    db = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    sids = sys.argv[1:] or [
        "1a1428a4-9c8e-4a9d-98f3-08d5bf495030",  # 1445 entries (最大, 测 LDM 窗口天花板)
        "e6ffc6de-df8f-4158-a8a1-dda3da2e818c",  # 750
    ]
    print(f"{'session':14} {'entries':>7} {'L0':>9} {'v2(列式+LDM)':>13} {'dedup':>9} {'v2/dedup':>9}")
    for sid in sids:
        ents = [r[0] for r in db.execute("SELECT id FROM entries_v2 WHERE session_id=? ORDER BY started_at", (sid,))]
        l0 = db.execute("SELECT COALESCE(SUM(LENGTH(blob_gz)),0) FROM entry_stages WHERE entry_id IN (SELECT id FROM entries_v2 WHERE session_id=?)", (sid,)).fetchone()[0]
        v2 = v2_seal(db, ents)
        if os.environ.get("V2_ONLY"):
            print(f"{sid[:14]} {len(ents):>7} {human(l0):>9} {human(v2):>13} {'(wlog=%d)'%_WLOG:>9}")
            sys.stdout.flush()
            continue
        dd, nu = dedup_seal(db, ents)
        print(f"{sid[:14]} {len(ents):>7} {human(l0):>9} {human(v2):>13} {human(dd):>9} {v2/max(dd,1):>8.2f}x")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
