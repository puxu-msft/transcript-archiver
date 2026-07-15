# 头对头实测: v2 列式+LDM vs 显式去重

脚本 `exp/head2head.py`。目的: 检验 copilot-api-js ADR (`2026-07-14-tiered-archive-cold-format`) 否决「内容寻址去重」、采用「session-group 列式 + zstd-LDM」的结论,在**超大 agent 会话**上是否仍成立——即 rust 替换实现应选哪个压缩核。

## 方法

同一 session、同一源字节(entry_stages 各 stage payload 解压组装 + req_aux),两条路线同基线比最终落盘字节:
- **v2 仿真**: 忠实 `tier2-archive.ts` v2 seal 算法——按 top-level key 列式转置、messages/sse deepExtract 到独立列、每列 NDJSON 逐值流经 zstd **L19 + LDM + windowLog=24(16MB, = SEAL_WINDOW_LOG)**。流式压缩、内存有界。
- **显式去重**: `analyze.py` 口径——message 级内容寻址去重(sha256 + 完整字节比对)+ msgpack + sse 列式 parquet + zstd L19。

## 结果

| session | entries | L0(落盘 zstd blob) | v2@16MB(现状) | v2@128MB | 显式去重 | 去重 vs 16MB | 去重 vs 128MB |
|---|---|---|---|---|---|---|---|
| e6ffc6de | 750 | 777.5MB | 12.3MB | 9.1MB | 4.3MB | 2.84× | 2.12× |
| aca9db5c | 615 | 683.9MB | 15.5MB | 13.2MB | 7.9MB | 1.97× | 1.67× |
| 1a1428a4 | 1445 | 657.2MB | 39.2MB | 19.7MB | **9.6MB** | 4.07× | **2.05×** |

## 结论（含 windowLog 对照修正）

**显式去重稳胜 v2 列式+LDM;但优势幅度取决于 v2 的窗口配置:**
- 对现状 v2（windowLog=24, 16MB 窗口）：胜 **2–4×**，优势随 session 增大（1445 条 4.07×）。
- 对窗口拉满的 v2（windowLog=27, 128MB, `zstd --long`）：仍胜 **1.67–2.05×**。窗口拉大把超大 session 的差距砍掉近半（1445：39.2→19.7MB），但**无法抹平**——去重仍结构性领先约 2×。

**两个真因(修正原「单一窗口天花板」的简化归因)**:
1. **16MB LDM 窗口天花板**（可缓解，非根治）：超大会话列式流远超 16MB，跨请求重复相距超窗口 LDM 折不到。拉到 128MB 能救回一大截（这对 TS 侧只是**改一行常量** `SEAL_WINDOW_LOG`）——但超大 session 未压内容达 GB 级，128MB 仍不够全覆盖。
2. **跨列/跨投影重复 LDM 永远折不到**（结构性，窗口无关）：真实 TS v2 把同一份 messages 投影进 `clientRequest.messages` 与 `clientRequest.body.messages` 两个独立 zstd 流（实测各占 20.7%、字节相等）；`attempts` 数组整体塞一列（实测占 44.4%）不拆分。独立流之间的重复无论窗口多大都不折叠。显式去重按内容寻址坍缩这些，与列/流边界无关。

**对压缩核选型的含义**：显式去重更优是稳健结论（保守 ~2×），但「4×」头条只在对比**未调优的现状 v2** 时成立；若仅追求压缩率，TS 侧改 `SEAL_WINDOW_LOG=27` 一行即可拿到过半收益。选显式去重（rust 重写）的完整理由还需叠加非压缩收益（离线、内存可控、与在线解耦、语义无损强校验），而非仅凭压缩比。

## 方法学诚实标注（reviewer 复审后补强）

- v2 是 Python **仿真**，非 TS 原实现。**关键差异**：`head2head.py::deep_extract` 对数组**递归下钻**抽取 messages/sse，而真实 `tier2-archive.ts::deepExtract`（`:169-191`）遇数组即停、不递归——`attempts` 数组整体不拆（实测占真实 seal 44.4%）。即**我的仿真比真实 TS 更激进/更细粒度地分列**，更利于 LDM 折叠。**方向：仿真低估了真实 v2 的劣势**，故上表「去重胜 v2」的幅度是**保守下界**，真实差距只会更大。
- windowLog=27 对照已补做（见上表），修正了原「单点 16MB 下结论」的不足。
- **未做的铁证对照**：拿 TS 实际产出的 `archive-t2-*.db` 字节 vs 去重路线同 session 对照。当前已 seal 的 3 个 session 源数据已被 TS 级联删除，无法回跑；仍完整存在于 HOT 的大 session（1a1428a4/e6ffc6de）可手动触发 TS seal 再对照，但因 D1 决定整体替换 TS 分层、且仿真已偏保守，判断补此铁证的边际价值有限（留记录，供用户定夺）。
- 内存: v2 改流式（每列独立 zstd 流式写、逐值丢弃）后，1445 session 峰值 <10GB，不再 OOM。
