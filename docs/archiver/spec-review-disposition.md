# Spec 评审意见处置（review disposition）

对 `docs/archiver/spec.md` v1 草案的两轮评审（architect-advisor + GPT 对抗性 reviewer）+ 源码核实后的逐条处置。记录采纳/不采纳及理由（`record-not-adopted`）。

> 重大背景变化：评审后与用户确认了两个决策，使许多意见的前提消失：
> - **D1 定位**：rust 独立工具**完整替换** copilot-api-js 的 TS 内置四段分层归档（hot→tier1→tier1列式→tier2-seal 全部下线）。
> - **D2 读回**：**不需要在线读回**已归档 session（接受会话续接/archive 视图查询对已归档数据失效；查看归档另做离线工具，不阻塞主线）。

## 源码核实结论（三个 blocker 已关闭）

| 项 | 结论 | 证据 |
|---|---|---|
| entry_stages 是否 message 超集 | ✅ 是。msg_blob/req_msg 是**有损派生搜索索引**（归一化去噪、剥离 cache_control/system-reminder）。只读 entry_stages(+legacy head blob) 无损 | `normalize-message.ts:59,128-140`；`search-index-write.ts:99-106`；`serialize.ts:278-289,878` |
| msg_blob 孤儿 GC | ✅ 有现成 `GC_ORPHAN_MSG_BLOB_SQL`（无 FK，NOT EXISTS 全局扫描）。现存 54961 孤儿是懒 GC 已知行为 | `write.ts:217`；`reaper.ts:87,102` |
| 在线读库 | ✅ serve 会读（conversation-rebuild 会话续接、list/search/stats）。**但 D2 已定不需读回，此风险消解** | `conversation-rebuild.ts:59`；`codec.ts:197`；`read.ts` |

## 逐条处置

### 采纳（纳入 v2 spec）

- **NFR1 去掉「文本/数值归一」**（GPT major）：与语义保真冲突，且 PoC 实际未做归一化。改为精确定义「仅允许 JSON→二进制往返的类型等价（如 1.0/1 边界），不做 Unicode/文本规范化」，并加边界 fixture AC。**采纳**。
- **归档格式版本化**（两方 minor/高）：冷单元自带 `format_version`，读端兼容旧版。TS 侧自己就有 `SEAL_FORMAT` v1/v2 双读先例，证明是真需求。**采纳**。
- **VACUUM/空间回收提为必备**（architect P5-O5）：DELETE 不收缩文件，不 VACUUM 则主库不缩、核心目标落空。从「可选」移入 FR/NFR。**采纳**。
- **msg_blob 孤儿 GC 纳入删除流程 + dry-run 空间预估**（GPT blocker P6）：删 entries_v2 级联删 req_msg 但 msg_blob 无 FK 成孤儿，须显式补 GC，否则空间预估偏小、实删不干净。**采纳**（但 msg_blob 不入冷档，见下）。
- **保留窗口/会话冻结判定提为显式 FR**（architect P5-O4）：选 session 的「冷却窗口 + 无活动」谓词是安全正确性载荷件，不只是默认值。**采纳**。
- **归档持久性 + 删除闸门升级**（architect P3、GPT）：删源后归档成唯一副本，加「归档校验通过 且 已落持久存储」闸门 + object 级完整性校验命令。**采纳**。
- **AC3/AC5 改为可证伪的具体数值**（GPT major）：绑定具体 fixture 与阈值（如「≥20× / 单 session ≤5min」），锚定 exp/ 采样 session。**采纳**。
- **FR4 校验与 NFR1 合并为同一强制机制**（GPT minor）：明确内置强制校验、不可关闭，是删除前置闸门。**采纳**。
- **§6 数据模型补全 attempt/aux/有序 ref/session 容器**（architect P4）：扩为实体-关系清单。**采纳**（FTS 粒度一项因 D2 不做在线搜索而降级，见下）。

### 部分采纳 / 改形采纳

- **与既有 tier 系统的关系**（两方 blocker，最重）：**采纳其「必须正视」的核心**，但结论由 D1 决定——不是「协调/边界划分」而是**整体替换下线**。新 spec 用专门一节说明替换范围 + 下线哪些 TS 模块（tier1-migrate/tier1-compact/tier2-seal/reaper 的分层触发）+ 如何避免替换期并发（归档时要求 TS 分层已禁用）。
- **回应 ADR 否决 dedup 的理由**（GPT blocker）：**采纳「必须回应」**。方式 = 头对头实测（`exp/head2head.py`）：v2 列式+LDM vs 显式去重，同源同基线比字节，重点验证**超大 session 顶破 16MB LDM 窗口**时 dedup 是否胜出。数据出来后在 spec 记录压缩核选择依据。ADR 的 150 条样本可能未触窗口天花板。

### 不采纳（附理由）

- **P1 消费方/访问接口、archive 读回退完整性、conversation-rebuild 损失、response_sessions 处置**（architect P1、GPT T4）：**不采纳**。D2 已定不需在线读回，这些全部消解。已归档 session 的查看归入另一离线工具，不在本 spec 范围。
- **复用 msg_blob 哈希作为去重候选键**（GPT P6）：**不采纳**。msg_blob 是有损归一化投影（剥离了 cache_control/system-reminder），其 hash 口径（MD5-截断、去噪后）与我们「保真去重」口径不同，复用会引入语义偏差。归档器从 entry_stages 独立解析、用 sha256+完整字节比对更保真。记录理由。
- **O1 全局共享字典的 G5 耦合细节**（GPT major）：**暂不处理**。用户已定全局字典「先可选、后置」，且新定位下 session 独立性约束仍在。留在 spec 可选项，附「若采纳须满足单 session 可独立复制/删除」前置约束即可，不展开。
- **WAL 长事务拖住 checkpoint**（GPT minor R1）：**降级**。D1 下 TS 分层下线、归档为离线独占操作，可要求归档时服务停写或短事务分批；仍在 NFR 记一句，但不作为主要风险。
- **FTS 粒度/命中→定位**（architect P4）：**降级/移出**。D2 不做在线搜索，全文索引不在本工具范围（归档查看工具另论）。

## 已实测关闭项

- **压缩核 = 显式去重**（`exp/head2head.py`，findings 见 `exp/report/head2head-findings.md`）：显式去重稳胜 v2 列式+LDM 2–4×，且优势随 session 增大扩大（1445 条：v2 39.2MB vs dedup 9.6MB = 4.07×）。根因是 16MB LDM 窗口天花板——超大会话跨请求重复相距远超窗口，LDM 折不到，去重与距离无关。**修正 ADR 否决 dedup 的结论**（ADR 150 条样本未触窗口天花板）。rust 替换实现压缩核选**显式去重**。
