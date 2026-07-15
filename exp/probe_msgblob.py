import sqlite3, json, os, zstandard as z

DB = os.path.expanduser("~/.local/share/copilot-api/history.db")
db = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
dc = z.ZstdDecompressor()
dec = lambda b: dc.decompress(b, max_output_size=512 * 1024 * 1024) if b[:4] == b"\x28\xb5\x2f\xfd" else b

# 1) msg_blob / req_msg schema + 关系
print("=== msg_blob sample ===")
for h, t in db.execute("SELECT hash, text FROM msg_blob LIMIT 2"):
    print(f"  hash={h[:16]} len={len(t)} head={t[:120]!r}")

print("\n=== req_msg sample (一个 entry 的引用) ===")
eid = db.execute("SELECT req_id FROM req_msg LIMIT 1").fetchone()[0]
refs = db.execute("SELECT pos, hash FROM req_msg WHERE req_id=? ORDER BY pos", (eid,)).fetchall()
print(f"  entry {eid}: {len(refs)} refs")

# 2) 关键：entry_stages 是否内联了 msg_blob 指向的文本？（超集假设）
#    取该 entry 的 client_request messages，看 req_msg→msg_blob 的文本是否都能在其中找到
row = db.execute("SELECT blob_gz FROM entry_stages WHERE entry_id=? AND stage='client_request'", (eid,)).fetchone()
if row:
    obj = json.loads(dec(row[0]))
    msgs = obj.get("messages") or obj.get("body", {}).get("messages") or []
    inline_texts = set()
    def collect(o):
        if isinstance(o, dict):
            for v in o.values(): collect(v)
        elif isinstance(o, list):
            for v in o: collect(v)
        elif isinstance(o, str):
            inline_texts.add(o)
    collect(msgs)
    inline_blob = json.dumps(msgs, ensure_ascii=False)
    print(f"\n=== 超集验证 (entry {eid}) ===")
    print(f"  client_request messages 数={len(msgs)}, inline 字符串片段={len(inline_texts)}")
    hit = miss = 0
    for pos, h in refs:
        t = db.execute("SELECT text FROM msg_blob WHERE hash=?", (h,)).fetchone()
        if not t: continue
        t = t[0]
        # msg_blob text 是否作为子串出现在 inline 的 message JSON 里
        if t in inline_blob or any(t in s for s in inline_texts):
            hit += 1
        else:
            miss += 1
            if miss <= 3:
                print(f"    MISS pos={pos} hash={h[:12]} len={len(t)} head={t[:100]!r}")
    print(f"  msg_blob 文本命中 inline: hit={hit} miss={miss}")
    print(f"  => {'超集成立(entry_stages 自包含)' if miss==0 else '超集不成立！可能丢数据'}")

# 3) msg_blob 是否有 FK 指向 entry？（孤儿 GC 判断）
print("\n=== msg_blob 引用关系 ===")
print("  msg_blob 总行:", db.execute("SELECT count(*) FROM msg_blob").fetchone()[0])
print("  被 req_msg 引用的 distinct hash:", db.execute("SELECT count(DISTINCT hash) FROM req_msg").fetchone()[0])
orphan = db.execute("SELECT count(*) FROM msg_blob WHERE hash NOT IN (SELECT DISTINCT hash FROM req_msg)").fetchone()[0]
print(f"  当前已无引用的孤儿 msg_blob: {orphan}")
