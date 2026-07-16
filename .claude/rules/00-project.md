# zip-copilot-api 项目规则

本项目 = 一个 rust 归档器(`archiver/`),把 copilot-api 的 SQLite 历史库(`history.db` / `archive.db` / seal 文件)按 session 用「message 级内容寻址去重」高压归档、校验后删源、回收空间。文档在 `docs/archiver/`(spec/plan/RUNBOOK/current-tasks)。

## 环境与数据(硬约束,踩过坑)

- **权威上游源码是 `/home/xp/src/copilot-api-js`**,**不是** `/home/xp/src/refs/caozhiyuan-copilot-api`(那是无关的第三方 fork)。读 schema/序列化/seal 格式/normalize 逻辑一律以 copilot-api-js 为准。
- **任何 SQLite 数据库及 sidecar 都绝不能进入 Git**,包括真实、裁剪或运行时生成的 `history.db`、`archive.db`、seal、fixture/golden。常规测试必须在 `tempfile` 中运行时合成；真实 seal 只允许通过仓库外路径做只读验证。仓库用 `.gitignore` + `repository_hygiene_test` 双重拦截 `*.db`/`*.db-*`。
- **本机内存有限(31GB)、历史多次 OOM**。跑重实验/基准/归档务必:流式 + 串行(或低并行)+ 内存守卫(可用内存跌破阈值就杀)。**单 session 峰值内存可达 10GB**(大 seal 解压列 2.7GB + 去重表)。并行 `--jobs` 默认 min(核,4),大 session 多时调低到 2-3,别无脑打满 16 核否则 OOM。
- **copilot-api 服务在线运行、持续写 `history.db`(WAL 模式)**。归档器**全程只读源库**(`mode=ro` + `query_only=1`),删除只走事务;删源写连接必须设 `busy_timeout`(等 live 服务的写锁间隙),否则 `database is locked` 直接失败。删除测试只对拷贝/tempdir 跑,**绝不对真实文件写/删**。

## 运行归档(释放空间)

- 见 `docs/archiver/RUNBOOK.md`。要点:
  - **释放文件空间靠 VACUUM**。删行只把页放进 freelist,不缩文件。`incremental_vacuum` 实测慢到不可用(~400 页/分);真正回收用**全量 VACUUM**,但它需排他锁——对活库要在维护窗口(停服务)或对已抽空的旁路库(如 archive.db)执行。
  - **`run_archive`/`run_archive_legacy` 单 session 失败即中止整批**,对活库易被一个锁错误打死。生产上用韧性重试循环(ledger 幂等,崩了自动续)或 `--jobs` 并行版(失败收集不中止)。
  - 冷单元是已归档 session 的**唯一副本**(除非另存备份),四闸门(写→校验→确认→持久化)保证删源前冷单元完好。勿误删 `~/archiver-run/cold_units*/`。

## 架构决策(已定,勿擅改,详见 spec ADR)

- **D1** 独立 rust CLI 完整替换 copilot-api-js 的 TS 内置四段分层。
- **D2** 归档后不需在线读回。
- **D3** 压缩核 = 显式 message 级内容寻址去重(会话是分叉 DAG,去重拓扑无关,胜 v2 列式+LDM ~2×)。
- **D4** 吸收三层遗留(HOT/TIER-1/TIER-2 seal)。
- **冷单元格式**:每 session 一个 SQLite;object 池分块 zstd + 整数代理键 + manifest 分块压缩(引用结构本身是重复 DAG,平铺关系行只有 2.35×,分块压后 26.85×)+ 易失标记(cache_control/ephemeral)无损归一(剥进 skeleton,重建贴回,省~30%)+ entries_v2 全部标量列作为去重单元持久化(勿只存部分列,否则删源后诊断标量永久丢失)。

## 开发纪律(踩过坑)

- **隔离测试全绿 ≠ 正确**。本项目多个真 bug 藏在隔离测不到的缝里(见 skill `archiver-integration-verification`)。删源不可逆,进删源阶段前必做异构评审 + 端到端 + 独立地面真值。
- 后台 implementer 常遇瞬时 API 服务器错误中断——逐项 commit + `SendMessage` resume(从 transcript 恢复)不丢进度。
- 多会话并行改同一 crate 时用隔离 git worktree,避免误碰同伴未提交 WIP。

## 工作方式

- **尽量并行**:无依赖关系的工具调用/子任务在**同一条消息里同时发起**,不要串行一个个等。例如多个只读核验(不同库/不同 session 的查询)、多个独立文件的检查、独立的实验探针、可并行的 subagent 派发,都应并发。只有当后一步真正依赖前一步的输出时才串行。用户明确要求过这一点。
