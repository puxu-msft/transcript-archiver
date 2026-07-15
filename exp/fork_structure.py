"""验证会话结构: 线性增长链 vs 分叉 DAG。
量化「非相邻/分叉型」共享 —— 即 message 级内容寻址去重能抓、而「相邻请求前缀 diff」会漏掉的红利。

对每个 session:
  - 抽取每个请求 (client_request / request_group 的 inbound messages) 的有序 message 内容哈希列表。
  - 三种存储模型的 message 实例数对比:
      raw:     所有请求所有位置的 message 实例总数 (= 不去重)
      lin_adj: 只把每个请求表示为「相邻上一请求 + 尾部追加」的前缀 diff 存储
               (若本请求不是上一请求的前缀延伸, 则整条重存) —— 线性假设
      cas:     内容寻址, distinct 哈希数 —— 拓扑无关去重
  - 关键指标 fork_savings = (lin_adj - cas) / raw: 纯靠「非相邻/分叉共享」多省下的比例,
    即前缀 diff 漏掉、而内容寻址抓到的红利。
  - 另统计分叉事件: 请求 i 与上一请求 i-1 的最长公共前缀 < min(len) (即尾部分叉), 计一次 fork。
"""
from __future__ import annotations
import sqlite3, json, os, sys, hashlib
import zstandard as zstd

DB = os.path.expanduser("~/.local/share/copilot-api/history.db")
ZMAGIC = b"\x28\xb5\x2f\xfd"
_dc = zstd.ZstdDecompressor()
dec = lambda b: _dc.decompress(b, max_output_size=512 * 1024 * 1024) if b[:4] == ZMAGIC else b


STRIP_CC = bool(os.environ.get("STRIP_CC"))


def _strip_cc(o):
    """剥离 cache_control / ephemeral 等逐轮易失标记 (copilot-api normalize-message 同款噪声)。"""
    if isinstance(o, dict):
        return {k: _strip_cc(v) for k, v in o.items() if k not in ("cache_control", "ephemeral")}
    if isinstance(o, list):
        return [_strip_cc(x) for x in o]
    return o


def canon(o):
    if STRIP_CC:
        o = _strip_cc(o)
    if isinstance(o, dict): return {k: canon(o[k]) for k in sorted(o)}
    if isinstance(o, list): return [canon(x) for x in o]
    return o


def msg_hash(m):
    return hashlib.sha256(json.dumps(canon(m), separators=(",", ":"), ensure_ascii=False).encode()).digest()


def find_messages(obj):
    """从一个 stage payload 里找 inbound messages 数组 (第一处命中即返回)。"""
    if isinstance(obj, dict):
        if isinstance(obj.get("messages"), list):
            return obj["messages"]
        b = obj.get("body")
        if isinstance(b, dict) and isinstance(b.get("messages"), list):
            return b["messages"]
        for v in obj.values():
            r = find_messages(v)
            if r is not None: return r
    if isinstance(obj, list):
        for v in obj:
            r = find_messages(v)
            if r is not None: return r
    return None


def request_hashlists(db, eid):
    """该 entry 的 inbound message 哈希序列 (优先 client_request; 退回 request_group 首个含 messages 的 leg)。"""
    for stage in ("client_request", "request_group"):
        row = db.execute("SELECT blob_gz FROM entry_stages WHERE entry_id=? AND stage=?", (eid, stage)).fetchone()
        if not row: continue
        try:
            msgs = find_messages(json.loads(dec(row[0])))
        except Exception:
            continue
        if msgs:
            return [msg_hash(m) for m in msgs]
    return None


def lcp(a, b):
    n = 0
    for x, y in zip(a, b):
        if x != y: break
        n += 1
    return n


def analyze(db, sid):
    ents = [r[0] for r in db.execute("SELECT id FROM entries_v2 WHERE session_id=? ORDER BY started_at", (sid,))]
    seqs = []
    for eid in ents:
        hl = request_hashlists(db, eid)
        if hl: seqs.append(hl)
    raw = sum(len(s) for s in seqs)
    distinct = set()
    for s in seqs: distinct.update(s)
    cas = len(distinct)

    # lin_adj: 相邻前缀 diff。请求 i 存 (len_i - lcp(i-1,i)) 条新 message; 首请求全存。
    lin_adj = 0
    forks = 0
    prev = None
    for s in seqs:
        if prev is None:
            lin_adj += len(s)
        else:
            common = lcp(prev, s)
            lin_adj += len(s) - common
            if common < min(len(prev), len(s)):  # 尾部分叉 (不是纯前缀延伸)
                forks += 1
        prev = s
    return dict(reqs=len(seqs), raw=raw, lin_adj=lin_adj, cas=cas, forks=forks)


def main():
    db = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    sids = sys.argv[1:] or [
        "1a1428a4-9c8e-4a9d-98f3-08d5bf495030",
        "e6ffc6de-df8f-4158-a8a1-dda3da2e818c",
        "aca9db5c-19cc-44e9-a595-a201c11dc840",
    ]
    print(f"{'session':14} {'reqs':>5} {'raw':>8} {'lin_adj':>8} {'cas':>7} {'forks':>6} {'fork_save%':>10} {'cas/raw':>8}")
    for sid in sids:
        r = analyze(db, sid)
        fork_save = 100.0 * (r["lin_adj"] - r["cas"]) / max(r["raw"], 1)
        print(f"{sid[:14]} {r['reqs']:>5} {r['raw']:>8} {r['lin_adj']:>8} {r['cas']:>7} {r['forks']:>6} {fork_save:>9.2f}% {r['cas']/max(r['raw'],1):>7.4f}")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
