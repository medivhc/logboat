# logboat 总体设计（W-01）

> 状态：v1 草案，作为 W-02 骨架及 W-10..W-15 的接口依据。
> 对应 issue：medivhc/logboat#1；输入：`README.md`、`docs/coordinator/00-overview.md`。
> 范围：采集 / 传输 / 存储 / 查询 / 告警的模块划分、Go 接口、协议裁决、SQLite
> schema、测试与 CI 矩阵。**本工作项不写实现代码。**

## 1. 目标与非目标

### 1.1 目标

- 一个静态链接二进制 `logboat`，同一份源码提供节点 agent 与聚合点两个角色。
- 采集三类来源：
  1. **tracekit NDJSON**：跟读 tracekit 落盘分段（按字节偏移续读）；
  2. **systemd journal**：`journalctl -o json --after-cursor` 游标续读；
  3. **普通文本文件**：行式 tail（可选 JSON 行解析）。
- 压缩、流式、可断点续传地送到聚合点；网络中断不丢已读数据。
- 聚合点把日志落入按天分区的 SQLite，带保留策略与容量上限。
- 查询：CLI（机器可读优先）+ Web UI（检索、按 node/project/级别聚合、实时 tail）。
- 告警：日志模式（级别 / event / kv / 文本 / 频次）命中后推送 nexus。
- Linux / Windows / Android 三平台同级可用；默认零 cgo。

### 1.2 非目标（v1）

- 不做多副本 / 多聚合点一致性（单聚合点；扩展点见 §5.12）。
- 不做全文检索引擎（FTS5 列为可选增强，默认用时间窗 + 索引列 + Go 侧过滤）。
- 不做 OpenTelemetry 协议兼容；不做指标（metrics）后端，只暴露自身运行统计。
- 不做采样丢弃（日志完整性优先）；如未来需要，只允许在采集端显式配置。

## 2. 总览决策复核（D1–D3）

| 编号 | 决策 | 复核结论 | 设计落点 |
| --- | --- | --- | --- |
| D1 | 机器可读优先，NDJSON 全链路 | **通过，附一处例外** | 采集/落盘队列/传输载荷/CLI 输出全部 NDJSON；SQLite 仅作带索引的历史层，原始行可保留（`raw`）。例外：SQLite 驱动 `modernc.org/sqlite`（纯 Go、无 cgo），只被 store/CLI 引用。 |
| D2 | 聚合点部署 VPS | **通过** | 单聚合点、双监听（数据面/查询面分离）；容量默认按 2 vCPU / 4 GiB / 100 GiB 盘设计；v1 不做 HA，靠天级文件备份恢复。 |
| D3 | 总览未列出 | **需协调者确认** | 本设计建议补：**可移植交付——单二进制、默认零 cgo，Windows/Android 与 Linux 同级**。这是 AGENTS.md 的硬性验收项，建议正式列为 D3。 |

结论：D1、D2 可继续；D3 在总览里缺失，本文按上述建议承接，W-02 前需确认或改写总览。

## 3. 架构与数据流

```
节点 (Linux / Windows / Android)                     聚合点 (VPS)
┌───────────────────────────────────────┐          ┌──────────────────────────────┐
│ readers                               │          │ ingest :8081 (bearer token)  │
│  tracekit tailer ─┐                   │  HTTPS   │  解压/校验/幂等              │
│  journal reader  ─┼→ batcher → spool ─┼─gzip────→│  store.Write (按天 SQLite)   │
│  file tailer     ─┘   (磁盘 WAL,      │  NDJSON  │   ↓                          │
│                       fsync, 有界)     │          │  alert.Engine (窗口计数)     │
│                       ↓ sender 重试    │←─ ACK ───│   ↓                          │
│                  游标原子推进           │          │  notifications → nexus       │
└───────────────────────────────────────┘          │ query/web :8080 (UI+API)     │
                                                   │  day DBs: events-YYYYMMDD.db │
                                                   └──────────────────────────────┘
```

数据流语义：

1. reader 读一条来源记录 → 规范化为 `model.Record`，计算 `src_key`；
2. 记录追加到该 stream 的 spool 段文件并 `fsync`；
3. spool 落盘成功后再原子推进来源游标（崩溃重放由 `src_key` 幂等吸收）；
4. sender 对每个 stream 单飞发送已封段：gzip 压缩的 NDJSON + 批次头；
5. 聚合点在同一事务内插入并按 `(node, stream, src_key)` 去重，提交后回 ACK；
6. agent 收到 ACK 才删除段文件；失败指数退避重试，4xx 隔离到 `failed/`。

## 4. 模块划分与 Go 接口草案

### 4.1 目录布局

```text
logboat/
  cmd/logboat/            # 单入口：agent | serve | query | tail | stats | doctor | version
  internal/
    model/                # Record/Level/Stream、NDJSON 编解码、src_key、级别映射
    source/               # Reader 接口 + tracekit/journal/file 三种实现
    spool/                # 磁盘 WAL：段文件、manifest、游标、恢复、配额
    transport/            # 客户端（压缩/重试/调度）、服务端 handler、心跳
    store/                # SQLite 天级分区：schema、写入幂等、查询、保留
    query/                # 过滤解析、聚合、格式化（jsonl/text/logfmt）
    alert/                # 规则匹配、窗口计数、冷却、通知队列
    notify/               # nexus webhook 客户端
    web/                  # html/template + embed 资产 + JSON/SSE API
    config/               # JSON 配置加载、环境覆盖、校验
    platform/             # 默认数据目录、journal 探测、文件身份
  pkg/logboat/            # 稳定对外 API（供其他 Go 项目嵌入采集客户端）
  docs/                   # DESIGN.md、PLATFORMS.md（W-02+）
  scripts/                # 跨平台冒烟/交叉编译脚本（W-02+）
  .github/workflows/ci.yml
```

依赖约束：`internal/model`、`internal/source`、`internal/spool`、`internal/config`
只依赖 stdlib；`modernc.org/sqlite` 只允许出现在 `internal/store`、`cmd/logboat`、
`pkg/logboat`（若嵌入 store 能力）。`pkg/logboat` 的采集路径（Append/Tail）不拉
SQLite 依赖图。

### 4.2 model

```go
package model

type Level int8

const (
	LevelTrace Level = iota
	LevelDebug
	LevelInfo
	LevelWarn
	LevelError
	LevelFatal
)

type Kind string

const (
	KindTracekit Kind = "tracekit"
	KindJournal  Kind = "journal"
	KindFile     Kind = "file"
)

type Stream struct {
	Node    string // agent 配置的节点名，全局唯一
	Project string // tracekit/certwarden/fwdstack/...
	Name    string // 例 "tracekit:/var/lib/tracekit"
}

type Record struct {
	V     int
	TS    time.Time
	Level Level
	Event string
	Msg   string
	KV    json.RawMessage // JSON object；无字段时 "{}"

	Trace, Span, Parent uint64 // tracekit 事件透传

	Stream  Stream
	Kind    Kind
	Path    string // 文件来源路径；journal 为空
	Offset  int64  // 文件来源：本行起始偏移
	JCursor string // journal 游标
	Seq     uint64 // 传输批次内序号，仅用于 ACK，不作去重键
	RecvNS  int64  // 聚合点接收时间；agent 侧为 0
	Raw     []byte // 可选：原文（verbatim=true 时）
}

// SrcKey 是幂等键：同一来源位置重放得到相同值。
// 文件: sha256(node|stream|path|offset|len(raw))[:16]
// journal: sha256(node|stream|jcursor)[:16]
func (r Record) SrcKey() [16]byte

func (r Record) MarshalNDJSON() ([]byte, error)
func ParseNDJSON(b []byte) (Record, error)
```

规范行（tracekit 字段保持顶层不变，新增元数据收进 `lb` 命名空间，避免与未来
tracekit 字段冲突）：

```json
{"v":1,"ts":"2026-12-13T02:30:00.123456789Z","ts_ns":1765506600123456789,"level":"warn",
 "event":"queue.drop","kv":{"queue":"inbound","len":42},"trace":"0x9f2c01aa",
 "span":"0x9f2c01ac","parent":"0x9f2c01ab",
 "lb":{"node":"edge-1","project":"fwdstack","stream":"tracekit:/var/lib/tracekit",
       "kind":"tracekit","path":"/var/lib/tracekit/tracekit-1765500000-000001.ndjson",
       "off":81234,"src":"9c1f...","recv_ns":0}}
```

journal 行：`event` = `journal.<unit>`（无 unit 用 `SYSLOG_IDENTIFIER`，再退化
`journal`）；`msg` = `MESSAGE`；`lb.jcursor`。文本文件：`event` = `file.line`
（`format=json` 时按 tracekit 行解析），`level` 默认 info，可由配置正则映射。

级别映射（syslog PRIORITY → logboat）：0 emerg→Fatal，1 alert→Fatal，
2 crit→Error，3 err→Error，4 warning→Warn，5 notice→Info，6 info→Info，
7 debug→Debug。

### 4.3 source

```go
package source

type Reader interface {
	Stream() model.Stream
	// Next 返回下一条记录；暂无新数据返回 io.EOF（调用方退避后重试）。
	Next(ctx context.Context) (model.Record, error)
	// Cursor 返回可持久化的来源位置（JSON），用于重启续读。
	Cursor() (json.RawMessage, error)
	Close() error
}

type Config struct {
	Kind     model.Kind
	Project  string
	Tracekit *TracekitConfig // Dir、Glob、IncludeRotated
	Journal  *JournalConfig  // Units、Since、Matches
	File     *FileConfig     // Paths、Format(text|json)、Multiline
}

func Open(cfg Config, stream model.Stream) (Reader, error)
```

实现要点：

- `tracekit`：目录按文件名排序，记录 `(path, offset)`；遇到末尾无换行视为写入中，
  停在最后一个完整行；文件变短 / inode 变化视为轮转，重开新文件；被删除的旧段
  记一次 `gaps++`（日志本身仍在本机，可人工补采）。
- `journal`：`exec.CommandContext("journalctl", "-o", "json", "--follow",
  "--after-cursor", cur, ...)`，逐行 JSON 解码；`journalctl` 不存在时构造期报错，
  `doctor` 给出提示。Android/Windows 上该来源默认关闭。
- `file`：20ms–2s 自适应轮询（有数据加快、空闲退避），支持 `glob`、轮转检测、
  可选多行合并（以时间戳/缩进开头为界）。

### 4.4 spool（磁盘 WAL，核心可靠性组件）

```go
package spool

type Options struct {
	Dir        string        // 默认 <data>/spool
	MaxBytes   int64         // 默认 1 GiB；超限暂停读取，不丢数据
	SegmentMax int64         // 默认 1 MiB
	SegmentAge time.Duration // 默认 2s
}

type Segment struct {
	Stream   model.Stream
	FirstSeq uint64
	LastSeq  uint64
	Count    int
	Bytes    int64
	SHA256   [32]byte
	Path     string
	Created  time.Time
}

func Open(opts Options) (*Spool, error)
func (s *Spool) Recover() error // 启动时扫描：截断半行、补 manifest、重算配额

// Append 追加一批记录并 fsync；返回本段已写入的 seq 区间。
func (s *Spool) Append(stream model.Stream, recs []model.Record) (first, last uint64, err error)

// Seal 封段：写 manifest（含 sha256/count/seq 区间）并 fsync 文件与目录。
func (s *Spool) Seal(stream model.Stream) (Segment, error)

func (s *Spool) Pending() ([]Segment, error)          // 按创建时间升序
func (s *Spool) Ack(seg Segment) error                // 删除数据+manifest
func (s *Spool) Quarantine(seg Segment, reason string) error // 移到 failed/
func (s *Spool) Cursor(stream model.Stream) (json.RawMessage, error)
func (s *Spool) SetCursor(stream model.Stream, c json.RawMessage) error // tmp+fsync+rename
func (s *Spool) Usage() (bytes int64, paused bool)
func (s *Spool) Stats() Stats
```

磁盘布局：

```text
<data>/spool/
  idx/<stream16>.cursor.json          # 来源游标 + 计数器（原子替换）
  q/<stream16>/<firstSeq:016d>-<ts>.ndjson
  q/<stream16>/<firstSeq:016d>-<ts>.meta.json
  failed/<stream16>/<...>.<reason>.ndjson
```

写路径顺序固定为 **data fsync → cursor 原子写**；崩溃只可能重放，不可能跳过。
manifest 缺失的段视为未封段，启动时扫描完整行补齐（末行无换行则截断）。

### 4.5 transport（客户端与数据面）

```go
package transport

type ClientConfig struct {
	URL       string        // https://vps:8081
	Token     string        // 环境变量覆盖：LOGBOAT_TOKEN
	TLS       TLSConfig     // CA / InsecureSkipVerify(仅调试) / ServerName
	Timeout   time.Duration // 默认 30s
	UserAgent string
}

type Ack struct {
	Accepted   int
	Duplicates int
	LastSeq    uint64
}

func NewClient(cfg ClientConfig) (*Client, error)
func (c *Client) Send(ctx context.Context, seg spool.Segment, body io.Reader) (Ack, error)

// Sender 调度：每个 stream 同时最多 1 个在途批次；全局并发默认 4；
// 失败退避 1s→60s（±20% 抖动）；401/403 停止发送并本地告警；400/413 隔离该段。
type Sender struct{ /* ... */ }
func (s *Sender) Run(ctx context.Context) error
```

**协议 v1（HTTP/1.1 或 HTTP/2，均可）**

```http
POST /v1/ingest HTTP/1.1
Authorization: Bearer <node-token>
Content-Type: application/x-ndjson
Content-Encoding: gzip
X-LB-Node: edge-1
X-LB-Stream: 6f1d0c2a9b8e4d31
X-LB-First-Seq: 1001
X-LB-Last-Seq: 1462
X-LB-Count: 462
X-LB-SHA256: <未压缩 body 的 sha256 hex>
```

响应：

```json
{"accepted":462,"duplicates":0,"last_seq":1462}
```

- 服务端先校验长度上限（压缩 8 MiB / 解压 64 MiB）、SHA256、逐行解析，
  任一行损坏返回 400（整批拒绝，段进 `failed/`，本地计数并暴露在 stats）。
- 提交成功才回 200；5xx/超时/连接断由客户端原样重发。
- 幂等由 `UNIQUE(node, stream, src_key)` 保证，允许重复投递。
- `POST /v1/heartbeat` 每 30s 上报：版本、各流 lag 字节、队列深度、gaps、
  dropped、最后成功时间；服务端落 `agents` 表，Web 展示离线节点。

压缩裁决：**v1 只用 stdlib gzip（level 5）**。理由：零新依赖、全平台一致、
日志文本压缩比 4–8 倍已够用；`Content-Encoding` 留了扩展位，后续可协商 zstd
（klauspost/compress），不作为 W-02 阻塞项。

### 4.6 store

```go
package store

type Store interface {
	Write(ctx context.Context, b Batch) (WriteResult, error)
	Query(ctx context.Context, f Filter) (Page, error)
	Stats(ctx context.Context) (Stats, error)
	Maintain(ctx context.Context, now time.Time) (MaintResult, error)
	Close() error
}

type Batch struct {
	Stream  model.Stream
	Records []model.Record // 已按 ts 升序
}

type WriteResult struct {
	Accepted   int
	Duplicates int
	LastSeq    uint64
}

type Filter struct {
	Nodes    []string
	Projects []string
	Streams  []string
	Since    time.Time // 含
	Until    time.Time // 含
	MinLevel model.Level
	Event    string // 精确名或 glob（* ? [）
	KV       []KVFilter
	Text     string // 对 msg/event 做大小写不敏感子串匹配
	Limit    int    // 默认 200，上限 5000
	After    *Position
}

type KVFilter struct {
	Key, Value string
	Op         string // "=","!=","~","!~",">",">=","<","<=","exists","!exists"
}

type Position struct { // 全局键集游标：天分区 → ts → 行 id
	Day  string
	TSNs int64
	ID   int64
}

type Hit struct {
	model.Record
	ID  int64
	Day string
}

type Page struct {
	Hits []Hit
	Next *Position
}
```

查询执行：

1. 按 `Since..Until` 选定天文件（默认最多跨 `retention_days` 天）；
2. 每天一个只读连接（`mode=ro&_pragma=busy_timeout(5000)`），SQL 只做
   ts/level/node/project/event 的预过滤与 `LIMIT`；
3. kv/文本在 Go 侧过滤（复用 tracekit 的 kv 比较语义，保证跨语言一致）；
4. 按“天升序 → ts_ns → id”输出；因为天由 `ts` 决定，跨天拼接天然有序；
5. 返回 `Next` 供翻页；Web/CLI 都走同一条路径。

### 4.7 query（CLI 层）

```go
package query

type Format string // jsonl | text | logfmt

func ParseFilter(args []string, now time.Time) (store.Filter, error)
func Render(w io.Writer, hits []store.Hit, f Format) error
func Aggregate(hits []store.Hit, by []string) []Group // by: node|project|level|event|hour
```

时间参数接受：RFC3339(Nano)、`2026-12-13`、Unix 秒/纳秒、`10m/2h/7d`、`now`、
`today`、`yesterday`；`--last 1h` 等价于最近 1 小时，与 `--since/--until` 互斥。

### 4.8 alert / notify

```go
package alert

type Rule struct {
	ID        string
	Name      string
	Match     Match
	Window    time.Duration // 默认 5m（翻滚窗口）
	Threshold int           // 默认 1
	Cooldown  time.Duration // 默认 30m
	Severity  string        // info|warn|error|critical
	Targets   []notify.Target
}

type Match struct {
	Nodes    []string
	Projects []string
	MinLevel model.Level
	Event    string
	KV       []store.KVFilter
	Text     string
}

type Engine interface {
	Observe(ctx context.Context, r model.Record) error // ingest 热路径，仅内存计数
	Reload(rules []Rule) error
	Run(ctx context.Context) error // 通知重试、窗口回收
}
```

- 计数键 `(rule, bucket=floor(ts/window))`；达到阈值且距上次触发超过冷却 →
  写 `notifications`（`UNIQUE(rule_id, bucket)` 保证重启后同窗不重复）。
- 通知投递由后台队列完成，指数退避，最多 24h；失败状态可在 Web 查看。
- nexus 载荷：`{source:"logboat", rule, severity, title, body, dedupe_key, ts}`。

### 4.9 web

```go
package web

func New(cfg Config, st store.Store, al alert.Engine) (http.Handler, error)
```

| 路径 | 说明 |
| --- | --- |
| `GET /` | 总览：各 node/project 事件量、错误率、最新告警、落后节点 |
| `GET /search` | 检索表单 + 结果（服务端渲染，无前端框架） |
| `GET /api/v1/query` | 与 CLI 同语义的 JSON 查询 |
| `GET /api/v1/tail` | SSE 实时 tail（服务端 2s 轮询新天/新行，按 Position 续推） |
| `GET /api/v1/stats` | 存储/队列/告警/节点统计 |
| `GET /api/v1/alerts`、`POST /api/v1/alerts/{id}/test` | 规则列表与测试触发 |
| `GET /healthz` / `GET /readyz` | 存活 / 就绪（DB 可写、磁盘余量） |

模板与静态资源用 `embed` 打进二进制；默认只读账号可配 basic auth，写操作
（测试告警）需 `LOGBOAT_ADMIN_TOKEN`。

### 4.10 config / platform / CLI

```go
package config

type Config struct {
	DataDir string        `json:"data_dir"`
	Node    string        `json:"node"`
	Agent   AgentConfig   `json:"agent"`
	Server  ServerConfig  `json:"server"`
	Store   StoreConfig   `json:"store"`
	Alert   AlertConfig   `json:"alert"`
	Web     WebConfig     `json:"web"`
}

func Load(path string) (Config, error) // JSON；LOGBOAT_* 环境覆盖；未知字段报错
func (c Config) Validate() error
```

```go
package platform

func DefaultDataDir() string          // linux: /var/lib/logboat；windows: %ProgramData%\logboat；android/termux: $HOME/.logboat
func JournalAvailable() bool
func FileIdentity(fi os.FileInfo) string // inode / Windows file index / 路径兜底
func LockFile(path string) (io.Closer, error) // 单实例锁；Windows 用独占打开
```

CLI 命令面（`flag` 或 stdlib 手写子命令，不引入 cobra）：

```bash
logboat agent   -config /etc/logboat/agent.json   # 采集+发送
logboat serve   -config /etc/logboat/server.json  # ingest + query/web
logboat query   --node edge-1 --project fwdstack --last 1h --level warn \
                --event 'queue.*' --kv queue=inbound --format jsonl
logboat tail    --project tracekit -f              # 实时 tail（CLI 版）
logboat stats   [--json]                           # 本地 spool 或聚合点统计
logboat alert   test -config ... -rule R-001       # 触发测试通知
logboat doctor  [-config ...]                      # 目录/权限/journal/token/TLS/DB 自检
logboat version
```

配置示例（节选）：

```json
{
  "data_dir": "/var/lib/logboat",
  "node": "edge-1",
  "agent": {
    "server_url": "https://logs.example.com:8081",
    "sources": [
      {"kind": "tracekit", "project": "tracekit", "dir": "/var/lib/tracekit"},
      {"kind": "journal", "project": "host", "units": ["nginx", "certwarden"]}
    ],
    "spool_max_bytes": 1073741824,
    "redact": ["(?i)authorization:\\s*\\S+"]
  },
  "server": {"ingest_addr": ":8081", "query_addr": ":8080"},
  "store": {"dir": "/var/lib/logboat/events", "retention_days": 7, "max_bytes": 53687091200}
}
```

## 5. 关键算法与协议裁决

**J1 至少一次 + 幂等 = 有效一次。** 去重键 `(node, stream, src_key)`，`src_key`
由来源位置派生，而不是传输序号；因此崩溃重放、重复请求都安全。ACK 只在事务
提交后返回。

**J2 游标推进顺序：** spool `fsync` → 游标原子替换。绝不先推进游标再落盘。

**J3 spool 有界但不丢数据。** 超过 `MaxBytes` 暂停 reader，`stats.lag_bytes`
与心跳暴露积压；宁可落后也不静默丢日志。坏批次隔离到 `failed/`（可人工重放或
丢弃），不阻塞其他流。

**J4 每流单飞。** 同一 stream 同时只有一个在途批次，天然保序，ACK 即“该段全部
落库”；跨流并发默认 4，避免 VPS 打满。

**J5 段文件不可变。** 封段后写 manifest（计数、seq 区间、SHA256），发送端只读
已封段；manifest 同时是“可安全删除”的判据。

**J6 按天分区、按 ts 落库。** 天由事件 `ts`（UTC）决定，晚到 ≤72h 仍写入对应
天；查询按天顺序拼接即全局有序，无需跨库事务。保留策略 = 删整天文件。

**J7 压缩用 gzip(5)。** 传输与落盘格式均为 NDJSON，压缩只在传输层；便于 `zcat`
人工排障，也便于后续换 zstd。

**J8 认证：** 每节点 bearer token（服务端存 sha256），TLS 1.2+ 必需；无 TLS 时
必须显式 `insecure: true` 才允许启动。token 轮换 = 新旧并存一个窗口。

**J9 时钟：** 事件时间以来源为准，接收时间单独 `recv_ns`；心跳上报偏差，>5min
在 Web 标黄；排序/保留一律用事件时间。

**J10 背压：** ingest 端对每 token 做令牌桶（默认 5k events/s、突发 10k），
超限返回 429 + `Retry-After`，客户端退避；磁盘余量 <10% 返回 507 并停止接收。

**J11 敏感信息：** agent 侧可选 `redact` 正则，作用于 `msg` 与 kv 字符串值；
命中计数 `redacted`，不改结构。v1 不做字段级加密。

**J12 保留与容量：** 天级文件按 `retention_days` 删除；总量超 `max_bytes` 从最旧
天开始整文件淘汰；淘汰与告警写 `catalog` 审计表。容量估算（原始 ~300 B/事件，
gzip ~5x，索引 ~25%）：100 eps ≈ 0.6 GB/天；1k eps ≈ 6 GB/天；10k eps ≈ 60 GB/天。
默认 7 天 + 50 GiB 上限，超过即触发 `store.capacity` 告警。

**J13 故障矩阵：**

| 故障 | 行为 |
| --- | --- |
| agent 崩溃 | 启动扫描 spool：截断半行、补 manifest、重发；来源重放被幂等吸收 |
| 网络中断 | 段堆积到上限后暂停读取；恢复后按序续传 |
| 聚合点崩溃 | 未提交事务回滚；客户端重发同段 |
| 聚合点磁盘满 | 507 + 心跳告警；不删已落库数据 |
| agent 磁盘满 | 停止读取并本地告警；不产生半段可发送数据 |
| 日志轮转/截断 | 按文件身份+偏移重开；旧段缺失计 `gaps` |
| 半行写入 | 停在最后一个换行，下轮续读（与 tracekit 一致） |
| 重复投递 | `UNIQUE` 命中计入 `duplicates`，返回 200 |
| 批次损坏 | 400，段隔离到 `failed/`，本地指标+Web 告警 |
| 时钟回拨 | 事件时间照常入库；按 `recv_ns` 监控乱序，不重排已落库数据 |

**J14 单实例：** agent/serve 各自 `flock` 数据目录；Windows 用独占文件锁，
避免双进程写同一 spool/DB。

## 6. 存储 schema

### 6.1 目录

```text
<store.dir>/
  catalog.db                 # 元数据（天文件、流、节点、告警、通知、审计）
  events-20261213.db         # 按 UTC 天分区，WAL
  events-20261214.db
```

### 6.2 天分区库（每个 `events-YYYYMMDD.db`）

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous  = NORMAL;
PRAGMA busy_timeout = 5000;

CREATE TABLE IF NOT EXISTS events (
  id         INTEGER PRIMARY KEY,
  ts_ns      INTEGER NOT NULL,          -- 事件时间，UTC UnixNano
  recv_ns    INTEGER NOT NULL,          -- 聚合点接收时间
  node       TEXT    NOT NULL,
  project    TEXT    NOT NULL,
  stream     TEXT    NOT NULL,
  kind       TEXT    NOT NULL,          -- tracekit | journal | file
  level      INTEGER NOT NULL,          -- 0..5
  level_name TEXT    NOT NULL,
  event      TEXT    NOT NULL,
  msg        TEXT,
  trace      TEXT, span TEXT, parent TEXT,
  kv         TEXT    NOT NULL,          -- 原始 JSON object
  src_path   TEXT,
  src_off    INTEGER,
  src_key    BLOB    NOT NULL,          -- 16 字节幂等键
  raw        TEXT,                      -- verbatim 时的原始行
  UNIQUE(node, stream, src_key)
);

CREATE INDEX IF NOT EXISTS idx_events_ts        ON events(ts_ns, id);
CREATE INDEX IF NOT EXISTS idx_events_lvl_ts    ON events(level, ts_ns);
CREATE INDEX IF NOT EXISTS idx_events_event_ts  ON events(event, ts_ns);
CREATE INDEX IF NOT EXISTS idx_events_node_ts   ON events(node, project, ts_ns);
CREATE INDEX IF NOT EXISTS idx_events_trace     ON events(trace, ts_ns) WHERE trace IS NOT NULL;
```

- `UNIQUE` 只在天内生效；同一事件的天由 `ts` 固定，因此幂等完整。保留期外重放
  会重新插入，属可接受边界（与“已删除历史”语义一致）。
- 可选增强（不在 W-02）：`events_fts` 虚表（FTS5）+ 触发器，替换 `Text` 的
  LIKE 扫描。

### 6.3 catalog.db

```sql
PRAGMA journal_mode = WAL;

CREATE TABLE IF NOT EXISTS days (
  day       TEXT PRIMARY KEY,   -- YYYYMMDD (UTC)
  path      TEXT NOT NULL,
  rows      INTEGER NOT NULL DEFAULT 0,
  bytes     INTEGER NOT NULL DEFAULT 0,
  first_ns  INTEGER,
  last_ns   INTEGER,
  state     TEXT NOT NULL,      -- open | sealed | deleted
  updated_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS streams (
  node       TEXT NOT NULL,
  stream     TEXT NOT NULL,
  project    TEXT NOT NULL,
  last_seq   INTEGER NOT NULL DEFAULT 0,
  last_src   BLOB,
  first_ns   INTEGER,
  last_ns    INTEGER,
  updated_ns INTEGER NOT NULL,
  PRIMARY KEY (node, stream)
);

CREATE TABLE IF NOT EXISTS agents (
  node         TEXT PRIMARY KEY,
  version      TEXT,
  last_seen_ns INTEGER NOT NULL,
  stats_json   TEXT,             -- lag_bytes/gaps/dropped/queued 等
  clock_skew_ns INTEGER
);

CREATE TABLE IF NOT EXISTS alert_rules (
  id TEXT PRIMARY KEY, name TEXT NOT NULL, severity TEXT NOT NULL,
  spec_json TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1,
  updated_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_state (
  rule_id TEXT NOT NULL, bucket_ns INTEGER NOT NULL,
  count INTEGER NOT NULL, fired_ns INTEGER,
  PRIMARY KEY (rule_id, bucket_ns)
);

CREATE TABLE IF NOT EXISTS notifications (
  id INTEGER PRIMARY KEY,
  rule_id TEXT NOT NULL,
  bucket_ns INTEGER NOT NULL,
  target TEXT NOT NULL,
  payload TEXT NOT NULL,
  state TEXT NOT NULL,           -- pending | sent | failed
  attempts INTEGER NOT NULL DEFAULT 0,
  next_try_ns INTEGER NOT NULL,
  created_ns INTEGER NOT NULL,
  UNIQUE(rule_id, bucket_ns, target)
);

CREATE TABLE IF NOT EXISTS audit (
  id INTEGER PRIMARY KEY, ts_ns INTEGER NOT NULL,
  actor TEXT, action TEXT NOT NULL, detail TEXT
);
```

写入事务：批量按“天”分组 → 每组一个事务（`INSERT ... ON CONFLICT DO NOTHING`，
统计 `changes()` 为 accepted，差值计入 duplicates）→ 更新 `streams.last_seq`
→ 全组提交后返回 ACK。catalog 计数更新为尽力而为，启动/每日维护时重算。

维护任务（每日 + 启动）：重算 days 行数/字节；删除过期天；按 `max_bytes`
从旧到新淘汰；清理 `alert_state` 与已发送通知；`PRAGMA wal_checkpoint(TRUNCATE)`。

## 7. 测试策略与 CI 矩阵

### 7.1 分层测试

| 层 | 用例（举例） | 类型 |
| --- | --- | --- |
| model | NDJSON round-trip、`src_key` 稳定性、级别映射、坏行报错 | 单元 |
| source/tracekit | 半行停读、追加续读、轮转、截断、glob 排序 | 单元 + 临时目录 |
| source/journal | 固定 JSON 样本解析、游标续读（用假 `journalctl` 脚本） | 单元 |
| source/file | 轮询退避、多行合并、JSON 行模式 | 单元 |
| spool | Append→Seal→Ack、崩溃恢复（截断半行/补 manifest）、配额暂停、游标原子性 | 单元 |
| transport | 客户端↔`httptest` 服务端、gzip/哈希/大小限制、429/5xx 退避、400 隔离 | 集成 |
| ingest | 重复批次幂等、跨天批次、乱序 seq、坏行整批拒绝、token 校验 | 集成 |
| store | 天切换、晚到事件、keyset 翻页稳定性、保留/淘汰、并发读写 WAL | 集成 |
| query | 与 tracekit 语义对齐（glob/kv/时间/level）、聚合、格式输出 | 单元 + golden |
| alert | 阈值/窗口/冷却、重启后同桶不重复、通知重试 | 单元 + `httptest` nexus |
| e2e | 临时目录生成 tracekit 段 + 文本日志 → agent → server → query/alert 全链路；中途杀进程再启动 | e2e |

约定：

- 全部测试可在 `-short` 下跳过 e2e/时序类；`go test ./...` 默认通过。
- 时间注入 `now func() time.Time`，禁止测试 sleep 依赖；轮询用可控 ticker。
- golden 文件放 `testdata/`，fixture 直接复用 tracekit 真实行格式。
- 竞态：`-race` 只跑 Linux 全量；Windows/Android 跑功能测试。
- 性能门槛（Linux，2 vCPU 档）：ingest ≥ 20k events/s；1 小时窗口查询
  p95 < 200ms（7 天 1000 万行）；agent 1k eps 时 CPU < 3%、常驻 < 80 MiB；
  gzip 压缩比 ≥ 4x。

### 7.2 CI 矩阵（`.github/workflows/ci.yml`，W-02 落地）

| 作业 | Runner | 内容 |
| --- | --- | --- |
| `native (linux)` | ubuntu-latest | build、vet、`go test ./...`、`-race` 全量、e2e、bench 门槛 |
| `native (windows)` | windows-latest | build、vet、`go test ./...`（跳过 journal/e2e）、PowerShell 冒烟（agent→本地 serve→query） |
| `linux-arm64` | ubuntu-latest | `CGO_ENABLED=0 GOOS=linux GOARCH=arm64` build/vet + 测试二进制编译（路由器/树莓派节点） |
| `android-cross` | ubuntu-latest | `CGO_ENABLED=0 GOOS=android GOARCH=arm64` build/vet + `go test -c` 全部包 |
| `android-emulator` | ubuntu-latest + KVM | x86_64 emulator 上跑 store/query/ingest 核心用例（纯 Go SQLite），验证 arm64 交付路径无 cgo |
| `release-check` | ubuntu-latest | 六目标交叉编译矩阵（linux/windows/darwin × amd64/arm64 + android/arm64），产物 `version` 自检 |

硬性验收：matrix 全绿；`go build ./...`、`go vet ./...`、`go test ./...` 在
linux/windows 均通过；Android 交叉编译零 cgo；`docs/PLATFORMS.md` 与本文同步。

### 7.3 平台差异清单（W-02 写成 PLATFORMS.md）

- 路径：Linux `/var/lib/logboat`；Windows `%ProgramData%\logboat`；Termux
  `$HOME/.logboat`（`$TMPDIR` 可用，不依赖 `/tmp`）。
- 服务化：Linux systemd unit；Windows 控制台/Scheduled Task（v1 不做 SCM 封装）；
  Android 用 Termux `sv`/前台会话，需说明后台被杀限制。
- 来源：journal 仅 Linux；Windows 事件日志不在 v1 范围（列为后续工作项）。
- 文件身份：Linux inode；Windows 用 `syscall` 文件索引，失败退化为“路径+大小
  回退”启发式；Android 同 Linux。
- 换行/编码：统一按 `\n` 切行，容忍 `\r\n`；非法 UTF-8 以替换符入库并计数。

## 8. 与后续工作项对接

| 工作项 | 依赖本设计的部分 | 交付判据 |
| --- | --- | --- |
| W-02 骨架 | §4.1 布局、§4.2–4.10 接口、§7.2 CI | 目录+接口可编译、`version`、config 校验、CI 六作业绿 |
| W-10 agent | §4.3 source、§4.4 spool、§4.10 platform | tracekit/journal 跟读 + 游标 + 单元/集成测试 |
| W-11 传输 | §4.5 协议、J1/J2/J4 | 断网积压、重启续传、重复投递幂等通过 e2e |
| W-12 存储 | §6 schema、J6/J12 | 天分区、保留/淘汰、并发读写、容量告警 |
| W-13 查询 | §4.6/4.7/4.9 | CLI 三种格式 + Web 检索/tail，语义与 tracekit 对齐 |
| W-14 告警 | §4.8、catalog 表 | 规则命中→nexus，重启不重复，失败重试可见 |
| W-15 e2e | §7.1 e2e 场景 | 单机全链路 + 故障注入（杀进程/断网/坏行） |

## 9. 风险与待确认

1. **D3 缺失**（§2）：请协调者确认“单二进制、零 cgo、三平台同级”作为 D3，或
   给出原定的 D3 内容。
2. **SQLite 与高写入**：单库 WAL 在 20k eps 量级可承受；若实测不足，退路是
   按小时分库或增加批量大小（不改协议/接口）。
3. **Windows 文件身份**：无 inode，轮转检测需 `syscall` 特化；v1 允许退化启发式，
   并在 PLATFORMS.md 声明边界。
4. **journalctl 可用性**：容器/精简系统可能没有 journal；agent 需在启动时探测并
   明确报错，不影响其他来源。
5. **Web 认证**：v1 只有 bearer/basic 单账号；多租户与 RBAC 明确不在范围。
6. **告警窗口**：翻滚窗口实现简单、可重启去重；滑动窗口留待后续（接口不变）。
7. **容量默认值**：7 天 / 50 GiB 是按单 VPS 估的；上线前需按实际 eps 复核（§J12）。
