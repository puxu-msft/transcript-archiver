# exp/ — copilot-api history.db 压缩收益量化 PoC

## 背景与目标

`~/.local/share/copilot-api/history.db`（约 15 GB，2 天数据，16799 个 entry）体积异常膨胀。最终要写一个 **rust 程序**，按 `session-id` 把数据从主库**移走并语义无损地压缩归档**。本 PoC 只回答一个问题：**这样做能把 15 GB 压到多少，各手段各贡献多少**，为 rust 选型定型。

## 数据结构（已探明）

一个 `entries_v2` 行 = 一次客户端请求（`req_id`），关联多份 blob（字段名 `blob_gz` 实为 **zstd** 压缩）：

| 存储 | 大小 | 说明 |
|---|---|---|
| `entry_stages.blob_gz` | 11.16 GB | 每 entry 4 个 stage |
| └ `request_group` | 6.05 GB | list：`effective_source` + `upstream_request`（inbound/attempts 的 effective/wire） |
| └ `client_request` | 4.84 GB | 客户端原始请求 |
| └ `upstream_response` | 189 MB | 含 `sseEvents` |
| └ `client_response` | 79 MB | 含 `sseEvents` |
| `req_aux.text`(rewrites) | 3.21 GB | 每次请求重写前/后完整体 |
| `msg_blob.text` | 277 MB | 系统**已有**的内容寻址去重消息（93344 条承载 360 万引用，37×，佐证去重威力） |

## 膨胀根因（三层重复）

1. **stage 内冗余**：单个 `request_group` 内同一份 messages 存 4 份（`effective_source.messages` + `.body.messages` + `upstream_request.messages` + `.body.messages`），加 `client_request` 共约 6 份。
2. **session 内跨 entry 前缀冗余**（大头）：实测同 session 相邻请求 `shared_prefix` 单调增长，第 N 次请求 = 前 N-1 次全部消息 + 新增几条 → O(N²) 累积。
3. **`req_aux` rewrites**：又各存一份完整 messages 快照。

## 设计决策（与用户逐条确认）

- **无损级别 = 语义无损（内容无损）**：能还原语义等价内容即可，**完全允许 JSON 等价变换**（重排 key、去空白、字段值语义等价、数字/文本归一），不保证逐字节原样。依据：库里的 JSON 本就是 copilot-api **二手重序列化**的产物，非原始 wire 字节，逐字节保真无意义。因此处理后**不保留任何 JSON string，全部转二进制 object**。
- **去重判等口径**：单元先 `canon`（object key 排序——key 顺序非语义；array 顺序保留——是语义）再 msgpack，比对这个**确定性二进制序列化**。sha256 仅分桶，桶内完整字节比对，统计真实碰撞。
- **去重边界 = session 内**：每 session 视为自包含、可独立移走的归档单元；跨 session 公共块各存一份，不共享。
- **必须保留的原始语义**（诊断价值，不可去）：时序信息（含 keepalive 心跳的存在与时刻）、delta 事件边界、上游原始值（`encrypted_content`、`id` 等）、HTTP 头内容、model/usage/stopReason 等标量。
- **可去除的冗余**（收益来源）：① **结构包装本身**（JSON 的括号/引号/key 名/文本化数字）→ 转紧凑二进制/列式消除；② **多份副本**（stage 内 6 份 messages、跨 entry 前缀、body 与 sseEvents 的派生关系）→ 内容寻址去重消除。

## 混合存储目标形态（rust 阶段）

**冷热分离 + 惰性解压**架构：

- **冷层（保真高压）**：内容寻址的去重二进制 object 池（msgpack/rkyv）+ zstd。存完整原文，只在真正访问原文时**按 object 逐个解出**。按 session 分片，契合「按 session 移走」。
- **热层（索引/查询）**：派生数据灌入高层次可查询库（sqlite/duckdb）——全文索引（message 内容）+ 筛选索引（model/时间/token/session/tool 名/sse 事件类型/是否含 keepalive…）。查询只碰索引，命中后拿 object ref 回冷层解压。
- sseEvents 单独走列式（parquet/duckdb），既是冷层保真存储，本身又可 SQL 查询（诊断 keepalive/事件间隔），无需再建索引。

按数据的同构性与访问模式分流，避免一把 JSON 压到底：

| 数据 | 性质 | 目标格式 | 层 | rust 库 |
|---|---|---|---|---|
| entry/session/attempt 关系与标量元数据 | 规整关系表 | sqlite/duckdb 表 | 热 | rusqlite / duckdb-rs |
| 派生索引（全文/筛选） | 查询加速 | sqlite FTS5 / duckdb | 热 | rusqlite / duckdb-rs |
| `sseEvents` 事件流 | 海量同构记录 | 列式 parquet（offsetMs delta、type 字典、raw 增量） | 冷+可查 | arrow-rs / duckdb-rs |
| `messages`/`tools`/`system` 语义单元 | 变长、跨 entry 高重复 | 内容寻址二进制 object 池 + session 内去重 | 冷 | rmp / ciborium / rkyv |
| 统一外层 | — | zstd | — | zstd |

### 去重与压缩的分工（关键）

两个机制各司其职，不越界：

| 机制 | 负责 | 不负责 |
|---|---|---|
| **显式内容寻址去重** | 语义级、跨距离的**副本消除**（跨 entry 前缀 O(N²)、stage 内 6 份） | — |
| **睿智的 zstd** | 去重**之后**唯一单元内部的**局部冗余 + 熵编码** | 不指望它跨 GB 找副本 |

**为什么不靠 zstd 去重**：zstd 靠滑动窗口 LZ 匹配（level 19 窗口 8MB，开 `--long` 最多 128MB）；session 级重复散布在 GB 级解压数据里，窗口够不着，且 LZ 匹配长度/哈希链有上限，是「尽力找」而非「保证去重」。显式去重是 O(N) 语义去重，与距离无关，稳拿 99.8%。更关键：只有显式 ref 才能支撑冷热分离的**按 object 惰性解压**，纯大块 zstd 做不到「只解某一条」。

**「睿智的 zstd」手法**（rust 阶段，按优先级）：
1. **同型聚簇（首要）**：按单元类型/来源分组再压（message 一簇、tool schema 一簇、header 一簇、sse 各列成列），窗口内同构，匹配率最高。sseEvents 列式已是此思路。
2. **全局共享字典（调和 session 独立 vs 跨 session 样板）**：跨 session 的公共样板（system-reminder 模板、tool schema、CLAUDE.md 措辞）在 41 个 session 各存一份是「只算 session 内去重」的代价。从全库训一个 zstd 字典（几百 KB）作**只读 sidecar**，每个 session 归档仍独立解压（连带小字典即可移走），不引入跨 session 硬依赖——以压缩字典而非去重引用的形式「跨 session 公共块存一次」，轻量且不破坏 session 独立性。比全局内容寻址去重轻得多，又拿回大部分跨 session 红利。
3. **训练字典压小对象**：message 池是海量小对象（本采样 9507 条唯一，单条几 KB），字典让每个小 object 独立解压却共享共性红利，既保 object 级惰性解压，又拿接近大块压缩的比率。（与 2 可合并为同一字典。）
4. **窗口够用即可**：去重后单 session 唯一集合才 ~200MB，默认窗口足矣，无需 `--long`。跨距重复已被显式去重吃掉。

可选精化（收益待测，勿过度设计）：
- **相似度排序**：簇内再按 minhash/simhash 把相似单元排相邻，最大化窗口内邻接冗余。
- **字段级结构分解**：把 message 高熵正文与低熵结构分列（sseEvents 列式思路推广到 messages），让 zstd 面对更同构的流。

**去重粒度 = message-level**（已定）：message 级显式去重已 99.8%，content-block 下沉边际收益极小（响应正文 ~5KB/entry，最终也压进结果），不值得复杂化抽取模型。

## PoC 量化口径

PoC 只做**测量**，不产出真实归档文件，不做 roundtrip 还原实现（那是 rust 阶段）。量化三条正交收益轴的边际与叠加贡献：

1. **去重轴**：`messages`/`tools`/`system` 的 session 内去重。判等口径 —— 语义无损下，去重单元取其**确定性二进制序列化**（msgpack，`sort_keys`，即最终真正落盘的形态）；hash 仅做**候选分桶**，桶内做**完整字节比对**判等；统计「同 hash 不同字节」真实碰撞数评估碰撞率。
2. **编码轴**：JSON → 紧凑二进制（msgpack）消除结构包装冗余（对去重后的唯一单元测量 json bytes vs msgpack bytes）。
3. **列式轴**：`sseEvents` JSON → 列式（pyarrow/parquet：offsetMs delta、type 字典、raw 保留 delta/encrypted_content/id）消除结构冗余，keepalive/ping 等高频同型事件字典化近乎免费。
4. **外层统一 zstd**，报各轴叠加后的最终落盘 vs 现状 15 GB。

## 分层 / 分项报告

- 分层：**L0 baseline**（现状每 blob 独立 zstd）→ **L1 stage 内去重** → **L2 session 内去重** → **L2 + 二进制编码** → **+ sseEvents 列式** → **+ 统一 zstd**。
- 分项按单元类型：`message` / `tool` / `system_block` / `headers` / `sse_event` / `skeleton`(剩余骨架标量)。
- 产出带层次的 markdown 表格，见 `report/`。

## 运行

```bash
cd exp
uv run analyze.py --sample 20     # 采样最大的 20 个 session，验证正确性
uv run analyze.py --all           # 全量（慢，15 GB 全解压）
```

只读打开原库，不修改。
