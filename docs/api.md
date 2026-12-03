# Go 控制面 API

管理面与 Worker 面使用同一 HTTP 服务。创建任务和手动重试带 `Idempotency-Key`，
上传以该键和字节摘要判断重复请求。所有响应包括 `X-Request-ID`。数据库不可用或
控制面无法调和任务时返回 503，限制命中时返回 429。过期或不一致的执行身份返回 409。

| 方法 | 路径 | 功能 |
| --- | --- | --- |
| GET | `/healthz`、`/readyz`、`/version`、`/metrics` | 探针、运行时版本、Prometheus 指标 |
| GET / POST | `/v1/control` | 查看状态，或传 `{"paused":true}` 暂停新接入和领取 |
| GET | `/v1/overview` | 各状态的任务计数 |
| POST | `/v1/dags/validate` | 校验规格并返回 DAG 拓扑层 |
| GET / POST | `/v1/tasks` | 游标列表，或提交文件 DAG |
| POST | `/v1/tasks/status` | 批量查询 `{"task_ids":[...]}`，最多 100 个 ID |
| GET | `/v1/tasks/{id}`、`/v1/tasks/{id}/events` | 任务详情和事件，可用 `?attempt={id}` 展开指定尝试 |
| POST | `/v1/tasks/{id}/cancel`、`/v1/tasks/{id}/retry` | 取消、创建关联的重试任务 |
| GET | `/v1/files/limits` | 上传目录、容量和截止时间 |
| GET / POST | `/v1/files` | 按原幂等键查已完成上传，或提交 `application/octet-stream` |
| GET / POST | `/v1/workers`、`/v1/workers/{id}/drain` | 查执行器容量与状态，或排空已有会话 |
| POST | `/v1/worker/register`、`/v1/worker/pulse` | 注册会话，批量续租、领取、提交进度和快照 |
| POST | `/v1/worker/heartbeat`、`/v1/worker/claim`、`/v1/worker/renew`、`/v1/worker/complete` | 兼容单项 Worker 操作 |

任务规格使用 `steps[].callable`、`depends_on`、`workload`、`resources` 和
`parameters`。节点参数覆盖同名文件参数。新规格默认 `runtime_version=go-v1`。
`GET /v1/tasks` 支持 `limit`、`cursor`、`state`、`pool`、`summary`。
摘要每页最多 100 项，完整规格每页最多 10 项。

上传必须给出 `filename` 查询参数与 `Content-Length`，并通过临时目录原子发布
元数据和输入。当前目录格式兼容原 Python 上传记录。

续租、完成需匹配 `tid`、`aid`、`session_id`、`token` 和当前有效租约。领取使用
同一 `claim_id` 重放以避免重复派发。一次 pulse 最多含 32 个领取和 32 个续租。完成
可带最终进度，与任务状态在同一事务落盘。进度最多约 256 KiB，HTTP JSON 请求上限为
1.1 MB。大产物应写入共享卷，返回路径和校验和。

控制服务供受信网络内的调用方使用。跨域配置使用 `DATAFLOW_CORS_ORIGINS` 或
`--cors-origins`。浏览器管控台也可通过同源反向代理访问。
