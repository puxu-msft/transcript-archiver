# copilot-api history.db 压缩收益量化报告

- 口径：采样 top-3，session 内语义无损去重 + 二进制编码 + sseEvents 列式
- 覆盖 session：3，entry：2784
- **sha256 分桶 + 完整字节比对，真实碰撞数：0**（0 = 去重完全无损）

## 分层收益（非 sseEvents 语义单元）

| 层 | 说明 | 大小 | vs L0 |
|---|---|--:|--:|
| L0 baseline | 现状 blob_gz+aux 落盘（≈磁盘） | 3.8GB | 100% |
| — raw | 解压后原始字节（含 sse） | 16.0GB | 418.8% |
| — 逻辑 JSON | 单元紧凑 JSON 总量（未去重） | 15.9GB | 416.2% |
| L1 stage 内去重 | 每 entry 内去重(msgpack) | 3.8GB | 98.7% |
| L2 session 内去重 | +跨 entry 去重(msgpack) | 214.6MB | 5.5% |
| L2 (JSON 对照) | 同上但用紧凑 JSON | 228.7MB | 5.9% |
| **L2 + zstd** | 唯一单元(msgpack)整体 zstd | **13.9MB** | **0.4%** |

- 编码轴（去重后 JSON→msgpack）：228.7MB → 214.6MB（省 6.2%）
- 去重轴（逻辑 JSON→L2）：15.9GB → 214.6MB（75.6×）

## sseEvents 列式轴

| 方案 | 大小 | vs JSON |
|---|--:|--:|
| 逻辑 JSON（未压缩） | 137.3MB | 100% |
| JSON + zstd | 12.1MB | 8.8% |
| **列式 parquet(zstd)** | **12.0MB** | **8.7%** |

- sse 事件数：671846（保留 offsetMs 时序 + type + raw 上游原始值）

## 分项贡献（按单元类型）

| 类型 | 出现 | 唯一 | 逻辑JSON | L2(msgpack) | 去重率 |
|---|--:|--:|--:|--:|--:|
| message | 5176347 | 9507 | 14.4GB | 28.6MB | 99.8% |
| skeleton | 20495 | 15234 | 850.6MB | 174.3MB | 79.5% |
| tool | 314316 | 366 | 510.8MB | 615.8KB | 99.9% |
| system_block | 35432 | 23 | 101.6MB | 100.7KB | 99.9% |
| headers | 11129 | 10507 | 11.8MB | 11.0MB | 7.0% |
| sse_event | 671846 | (列式) | 137.3MB | 12.0MB | 91.3% |

## 总账

- 现状 L0：**3.8GB**
- 最终落盘（L2 msgpack+zstd 单元 + sse 列式 parquet）：**25.9MB**
- **压缩比：150.6× （降到 0.7%）**

## per-session（前 20）

| session | entries | L0 | 最终 | 比 |
|---|--:|--:|--:|--:|
| ebe4a147-09a | 1305 | 1.5GB | 13.4MB | 114.3× |
| 8d7d43df-e5a | 729 | 1.3GB | 8.1MB | 169.9× |
| e6ffc6de-df8 | 750 | 985.3MB | 4.3MB | 227.0× |
