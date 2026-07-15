# 头对头实测: v2 列式+LDM vs 显式去重

脚本 `exp/head2head.py`。目的: 检验 copilot-api-js ADR (`2026-07-14-tiered-archive-cold-format`) 否决「内容寻址去重」、采用「session-group 列式 + zstd-LDM」的结论,在**超大 agent 会话**上是否仍成立——即 rust 替换实现应选哪个压缩核。

## 方法

同一 session、同一源字节(entry_stages 各 stage payload 解压组装 + req_aux),两条路线同基线比最终落盘字节:
- **v2 仿真**: 忠实 `tier2-archive.ts` v2 seal 算法——按 top-level key 列式转置、messages/sse deepExtract 到独立列、每列 NDJSON 逐值流经 zstd **L19 + LDM + windowLog=24(16MB, = SEAL_WINDOW_LOG)**。流式压缩、内存有界。
- **显式去重**: `analyze.py` 口径——message 级内容寻址去重(sha256 + 完整字节比对)+ msgpack + sse 列式 parquet + zstd L19。

## 结果

| session | entries | L0(落盘 zstd blob) | v2 列式+LDM | 显式去重 | v2/dedup |
|---|---|---|---|---|---|
| e6ffc6de | 750 | 777.5MB | 12.3MB | 4.3MB | 2.84× |
| aca9db5c | 615 | 683.9MB | 15.5MB | 7.9MB | 1.97× |
| 1a1428a4 | 1445 | 657.2MB | 39.2MB | **9.6MB** | **4.07×** |

## 结论

**显式去重稳胜 v2 列式+LDM 约 2–4×,且优势随 session 规模扩大。**

关键机制——**16MB LDM 窗口天花板**: 1445 条 session 的 L0(657MB)比 750 条(777MB)还小,但 v2 反膨胀到 39.2MB(三者最差),去重却稳在 9.6MB。session 越大,列式流越长,相距 >16MB 的跨请求重复(Claude Code 每轮重发增长对话,重复相距极远)LDM 折不到;显式去重与距离无关,稳折。v2 在**最需要压缩的超大会话上恶化最狠**。

**对 ADR 的修正**: ADR 用 150 条样本(每条 2.88MB,总量在几个 16MB 窗口内)未触及窗口天花板,故得出「LDM 可恢复去重压缩率、更简单」的结论。真实负载中超大 agent 会话是字节主体,该结论不成立。rust 替换实现的**压缩核选显式去重**。

## 诚实标注

- v2 是 Python **仿真**,非 TS 原实现调用。但忠实实现了文档记载的算法,机制(窗口天花板)清晰可解释,三组数据趋势一致。
- 若需进一步铁证,可拿 TS 实际产出的 `archive-t2-*.db` 与去重路线对同一 session 比对(需该 session 的 L0,已 seal 的取源较麻烦)。当前证据已足以定压缩核方向。
- 内存: v2 改流式(每列独立 zstd 流式写、逐值丢弃)后,1445 session 峰值内存受控(<10GB),不再 OOM。
