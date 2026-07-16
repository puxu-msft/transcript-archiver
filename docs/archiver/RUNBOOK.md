# 归档器运维手册（RUNBOOK）

面向操作者的实操命令。归档器 = `archiver/target/release/archiver`,rust CLI,离线归档 copilot-api 的 `history.db` 并回收空间。

## 已发生的首次生产运行（2026-07-16,记录）

- 备份:`~/archiver-run/history.db.bak`（17G,删源前的一致性快照,`.backup` API 生成、已校验可读）。
- 冷单元:`~/archiver-run/cold_units/`（每 session 一个 `.db` + `archiver-ledger.db` 审计台账)。
- 结果:24 个冷 session 已归档+删源,`history.db` entry 20173→10824(-46%);因 live 服务并发写触发 `database is locked`,第 25 个 session 后整批中止。
- **文件仍 16G 未物理收缩**:删除的页进了 freelist(~7.5GB 可回收),但 `PRAGMA incremental_vacuum` 在 WAL+并发写下实测慢到不可用(~400 页/分),真正回收需**全量 VACUUM**(排他锁,须停服务)。

## 根本约束:live 服务并发写

`history.db` 被 copilot-api 服务以 WAL 模式持续写入。这同时阻碍:
- **删源事务**拿写锁(已加 `busy_timeout=60s` 缓解,但密集写时仍可能超时;且 `run_archive` 单 session 失败即中止整批)。
- **全量 VACUUM** 拿排他锁(整库重写数分钟,live writer 直接顶掉)。

→ 最快最干净的释放路径是**维护窗口**:停服务 → 归档器无锁竞争跑完 → VACUUM → 重启。

## 维护窗口一键流程（推荐,彻底释放）

```bash
set -e
ARCH=~/src/zip-copilot-api/archiver/target/release/archiver
DB=~/.local/share/copilot-api/history.db
T1=~/.local/share/copilot-api/archive.db
CU=~/archiver-run/cold_units
now=$(date +%s%3N); cutoff=$((now - 3600000))   # 排除最近1h活跃 session

# 1. 停 copilot-api 服务（按你的启停方式；确认 history.db 无写入者）
#    例如: systemctl --user stop copilot-api   或   pkill -f 'copilot-api'
#    确认: lsof ~/.local/share/copilot-api/history.db 应无写入进程

# 2.（保险）再做一次备份
sqlite3 "$DB" ".backup '$HOME/archiver-run/history.db.$(date +%F).bak'"

# 3. 续跑 HOT 归档（ledger 幂等：已删的跳过，卡住的续，剩余的处理完）
"$ARCH" archive --hot-db "$DB" --tier1-db "$T1" --cutoff-ms "$cutoff" \
  --cold-unit-dir "$CU" --confirm

# 4. 吸收三层遗留/分裂 session（archive.db 8.7G + TIER-2 seal → 冷单元 + 回收）
"$ARCH" archive-legacy --hot-db "$DB" --tier1-db "$T1" \
  --cold-unit-dir "$CU" --confirm

# 5. 全量 VACUUM 物理回收（无并发写时秒级~分钟级；需约等库大小的临时空间，当前盘 566G 足够）
sqlite3 "$DB" "VACUUM;"

# 6. 重启 copilot-api 服务
#    例如: systemctl --user start copilot-api
```

## 只想回收已删空间（不续跑归档,最小停机）

若只想把当前 ~7.5GB freelist 释放(16G→~9G),停服务后仅需:

```bash
# 停服务后
sqlite3 ~/.local/share/copilot-api/history.db "VACUUM;"
# 重启服务
```

## 只读预览（安全,任何时候可跑,不改库）

```bash
ARCH=~/src/zip-copilot-api/archiver/target/release/archiver
now=$(date +%s%3N); cutoff=$((now - 3600000))
"$ARCH" dry-run --hot-db ~/.local/share/copilot-api/history.db \
  --tier1-db ~/.local/share/copilot-api/archive.db --cutoff-ms "$cutoff"
```

## 校验冷单元完整性（AC6）

```bash
~/src/zip-copilot-api/archiver/target/release/archiver verify-integrity ~/archiver-run/cold_units/<session>.db
```

## 其它子命令

- `status --db <db>`:统计 session/entry/字节。
- `ledger-status --cold-unit-dir <dir>`:看各 session 归档状态。
- `resume --hot-db ... --cold-unit-dir ...`:推进卡在中间态的 session。

## 安全须知

- 删源前备份已在 `~/archiver-run/history.db.bak`。冷单元经四闸门(写→多源校验→确认→持久化)才删源,删除可从 ledger 中断点重入。
- 冷单元是已归档 session 的**唯一副本**,勿误删 `~/archiver-run/cold_units/`。
- 归档器只读源库 + 事务删除;VACUUM 由操作者在维护窗口手动执行(排他锁)。
