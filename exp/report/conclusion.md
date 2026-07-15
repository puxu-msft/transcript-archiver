# copilot-api history.db 压缩收益量化报告（结论）

> 数据源：`~/.local/share/copilot-api/history.db`（15 GB，2 天，16799 entry，41 session）。
> 全量跑到 **29/41 session 手动停止**（后段小 session 太慢，收益结论已稳）。29 个 session 覆盖 **13.1 GB / 约 87%** 的库体积，是可信的代表性样本。
> 详细分层/分项见 `report.md`（top-3 采样，含每类型去重率与三轴拆解）。

## 总账（29 session，覆盖 87%）

| 指标 | 值 |
|---|--:|
| 现状 L0（磁盘占用） | **13.1 GB** |
| 归档后（session 内 message 去重 + msgpack + sse 列式 + zstd） | **293.3 MB** |
| **整体压缩比** | **45.6×（降到 2.19%）** |
| per-session 比 | min 13.1× / 中位 56.9× / max 345.8× |
| **真实碰撞（sha256 分桶 + 完整字节比对）** | **0**（去重完全无损） |

**外推全库**：剩 12 个 session 均 <116 MB 且多为低重复短会话，保守按中位比估，全库 15 GB → **约 350 MB 量级**，整体 **40× 上下**。

## 结构性结论（来自 top-3 分层拆解，见 report.md）

1. **膨胀根因 = message 副本**：message 逻辑量 14.4 GB，517 万次出现仅 **9507 条唯一**（99.8% 是副本）。副本 = stage 内 6 份 + session 内跨 entry 前缀 O(N²) 累积。
2. **去重必须到 session 级**：仅 stage 内去重（L1）只降到 98.7%（几乎无效）；加 session 内跨 entry 去重（L2）才降到 5.5%。**跨 entry 前缀去重是钥匙** → rust 去重表须以 session 为作用域、跨 entry 累积。
3. **三轴贡献**：去重轴 75.6×（绝对主力）；编码轴 JSON→msgpack 仅省 6.2%（去重后包装冗余占比小）；sseEvents 列式与 JSON+zstd 打平（列式价值在**可 SQL 查询诊断**，非省空间）；外层 zstd 再 15×。
4. **分项去重率**：message/tool/system ≥99.8%；headers 仅 7%（每请求含时间戳/nonce，本就不可去，合理保留）；skeleton 79.5%（剩每 entry 唯一的**响应正文**，不可压硬核）。
5. **压缩比方差大**（13×~346×）：取决于 session 的对话轮数与重复度。长对话（前缀累积重）压得狠，短会话/多唯一工具输出压得少——这是真实分布，不是缺陷。

## 对 rust 实现的定型结论

- **显式内容寻址去重（message-level）**做语义级跨距去重，**不靠 zstd 窗口**（够不着 GB 级散布重复，且无法 object 级惰性解压）。
- **睿智的 zstd**：同型聚簇（首要）+ 全局共享字典（调和 session 独立 vs 跨 session 样板）+ 相似度排序（可选）。
- **冷热分离**：冷层 = 内容寻址去重 object 池（按 session 分片，可独立移走）；热层 = sqlite/duckdb 索引（全文 + 筛选），命中后回冷层惰性解压。
- **sseEvents** 走列式（parquet/duckdb），保真时序 + 可查诊断（keepalive/间隔）。

详见 `README.md` 目标形态章节。

## PoC 局限（诚实标注）

- 停在 29/41，未出全 41 的精确分项汇总；分项拆解基于 top-3 采样（结构性比例已足够代表）。
- 量化口径为**语义无损**（允许 JSON 等价变换），非字节级——依据是库内 JSON 本为 copilot-api 二手重序列化，字节保真无意义。
- 未实现 roundtrip 还原、未实现全局字典/聚簇的实测收益（列为 rust 阶段/可选精化）。
- python 版慢（每 occurrence canon+msgpack，O(N²) per session）；rust 版应增量维护 session 去重表，避免重复序列化。
