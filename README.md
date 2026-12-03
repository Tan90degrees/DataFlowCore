# DataFlowCore

一个文件一个任务。一个执行尝试的完整 DAG 始终在同一个执行器上运行。
单个管控服务管理多个执行器，支持 Python **3.11+** 与 **3.14t**。
有 GIL 时用常驻文件进程实现多核吞吐，无 GIL 时同时支持槽位内线程并行。
Pod 或节点故障后自动从头重试，暂不支持断点续跑。没有 Ray / KubeRay 依赖。

## 已实现

0.9.0 正式支持 Python 3.11.6：自动识别 GIL、固定常驻槽位、复用线程和缓存，
保持事件驱动、批量通信、算子级预算和低底噪。算子接口和 DAG 定义无需按版本拆分。
默认 slots=auto：有 GIL 时按执行器 CPU 预算预建槽位（最多256），无 GIL 时为1；
显式 --slots 保留部署指定数量。每槽位 CPU 分支池默认随 GIL 选择1或8，IO 独立并发。
详见 [Python 双运行时](docs/python-runtimes.md)。
组件不提供权限、身份分级、管理审计或算子白名单，入口由宿主产品接入。
保留幂等、租约隔离、停止、整文件恢复、维护、背压和业务执行事件。
详见 [内部组件验收与边界](docs/production-gaps.md)、[生产运维](docs/production-operations.md)、
[性能对比](docs/internal-performance.md)。

- HTTP 管控 API、Python DAG SDK 和 CLI。
- JSON DAG 校验、依赖推进、分支并行和数据汇合。
- 一个执行器有固定数量的常驻运行槽位，每个槽位连续执行文件任务，复用进程与线程池。
- PostgreSQL 持久化任务、执行尝试、事件和步骤进度。
- 幂等提交、幂等领取、幂等完成；租约、超时、重试上限和指数退避。
- 自动整文件重试、管控重启恢复、旧执行结果隔离。
- 排队取消、协作停止、超时进程组终止、Linux 父进程死亡保护。
- 运行环境、执行器池、槽位与 CPU/内存预算匹配。
- 算子级 CPU/内存准入，执行器内所有槽位共享预算；CPU/IO 算子与页块使用独立固定池。
- 输入校验和 SHA256 固定、输出 manifest、请求与任务身份关联诊断。
- Python 3.11.6 / 3.14t 容器、Docker Compose、Helm、真实子进程与 K8S 故障验收。
- 流式有界的页/块线程并行、批量状态查询、游标分页、执行器排空。
- 完整文档入库业务案例、故障注入与可复现性能基准。

输出采用每次执行独立目录，数据库中的成功结果引用才是正式结果。
重试可能重复计算；外部数据库/向量库写入需要业务使用稳定标识保证幂等。

## 最快启动：Docker Compose

需要 Docker Compose。默认构建安装 CPython 3.14.8t，也可构建3.11.6镜像。
构建需要联网，业务运行不动态安装依赖。

```bash
git clone https://github.com/Tan90degrees/DataFlowCore.git
cd DataFlowCore
python3 scripts/init-demo.py
docker compose up --build -d --scale worker=2
set -a
source .env
set +a
curl -sS http://127.0.0.1:8080/readyz
curl -sS -X POST http://127.0.0.1:8080/v1/tasks \
  -H 'Idempotency-Key: demo-file-001' \
  -H 'Content-Type: application/json' \
  --data-binary @examples/file_pipeline.json
```

返回任务 id 后查询：

```bash
curl -sS "http://127.0.0.1:8080/v1/tasks/<task-id>" \
```

输出位于 `data/outputs/<task-id>/<attempt-id>/write.json`。
同一个幂等键和同一个规范化请求返回同一任务；修改定义后需要新键。
初始化脚本创建随机凭证，不覆盖已有 `.env`。生产 PVC 应由 UID/GID 10001 管理。
Compose PostgreSQL 使用持久卷；保留历史时不要执行 `docker compose down -v`。

## 本机运行与开发

```bash
uv python install 3.14t
uv venv --python 3.14t .venv
# 普通有 GIL 的版本可替换为：uv venv --python 3.11.6 .venv
source .venv/bin/activate
uv pip install -e '.[dev,postgres]'
dataflow doctor
ruff check .
ruff format --check .
pytest -q
```

PostgreSQL 驱动使用纯 Python psycopg + 系统 libpq，Debian/Ubuntu 安装 `libpq5`。
默认统一使用纯 Python 驱动兼容两类运行时；无 GIL 构建还验证依赖导入后 GIL 仍关闭。

本机演示可使用 SQLite（单机开发专用），两个终端分别运行：

```bash
mkdir -p data
printf 'hello world hello\n' > data/input.txt
dataflow control --data-root "$PWD/data"
```

第二个终端启动执行器：

```bash
dataflow worker --data-root "$PWD/data" --slots 2 --cpu 4 --memory-mb 2048
```

把示例 JSON 的 input_path 改为本机输入绝对路径，然后：

```bash
dataflow submit examples/file_pipeline.json --key file-001
dataflow get <task-id>
dataflow wait <task-id>
dataflow events <task-id>
dataflow cancel <task-id>
dataflow retry <failed-or-cancelled-task-id> --key retry-001
dataflow workers
```

wait 成功返回0，失败/取消返回1。手动重试创建新任务，原记录保留；自动故障重试
在原任务下追加执行尝试。默认自动识别运行时，3.11无需--allow-gil；
--require-free-threading可强制拒绝有GIL环境。旧--allow-gil及--insecure作为兼容参数接受。

## 业务 DAG

```python
from dataflowcore.sdk import Client, Pipeline
from dataflowcore.operators import read_text, word_count, write_json

flow = (
    Pipeline("file-processing", pool="default")
    .step("read", read_text, workload="io", resources={"cpu": 0.1, "memory_mb": 64})
    .step(
        "count",
        word_count,
        depends_on=["read"],
        workload="cpu",
        resources={"cpu": 2, "memory_mb": 256},
    )
    .step(
        "write",
        write_json,
        depends_on=["count"],
        workload="io",
        resources={"cpu": 0.1, "memory_mb": 32},
    )
)
task = Client("http://control:8080").submit(flow.spec("/dataflow/input.txt"), key="file-001")
```

算子预装在镜像中，通过 module:symbol 引用，签名为 operator(context, inputs)。
支持函数、协程函数、无参数构造的 callable class；轻量实例按任务/步骤创建。重资源通过 `context.resource(key, factory)` 在同一槽位内跨任务复用，详见 [常驻运行进程](docs/resident-runners.md)。
inputs 是直接上游返回值映射，算子必须视依赖结果为只读。

0.5.0 只需要配置算子的资源，不再填写任务 CPU、内存或 DAG 线程数。就绪节点按资源
预算自动并行，完成后释放；任务仍在同一常驻槽位完成。可用资源优先回填给能运行的节点，
跨文件公平分配，老请求获得资源保护，避免持续被小请求插队。
前端节点编辑器可直接设置类型与资源，详见 [算子级资源调度](docs/operator-scheduling.md)。

```python
def process(context, inputs):
    context.check_cancelled()
    context.report(completed=0, total=100, message="processing")
    # context.input_path / context.output_dir / context.parameters
    return {"ok": True}
```

单步骤 JSON 上限256KiB，大结果写 output_dir 并返回引用。页/BOX内部并行需自行
限制线程和缓冲并保证线程安全，可使用 `context.map(fn, items, max_workers=4)`，
该接口按输入顺序流式返回，并限制预取数量。PermanentError 表示不自动重试的业务错误。
业务算子属于受信代码；任务进程隔离不提供不受信代码沙箱。

## 完整业务案例与性能

[文档入库案例](docs/business-validation.md)包含“解析 → 分块/统计 → 向量 → 索引 → 回执”，
覆盖真实 HTTP 推理调用、幂等入库、失败重试、取消、超时、管控重启及 Pod 故障。
参考输入为 UTF-8 文本/Markdown；内置向量是可重复的测试模型，供验证编排使用。
[性能报告](docs/performance.md)提供环境、原始 JSON、三轮对比和一键复现命令。

[流式 PDF 入库](docs/streaming-pdf-ingestion.md)通过普通文件任务运行 PDF 渲染、OCR、
切块和向量微批写入，支持页级预算、先完成的页先入库以及重试复用已提交的向量。

SDK 的 `statuses(ids)` 每次最多查询100个任务，`wait_many(ids)` 自动分批并容忍
暂时失联；`iter_tasks()` 遍历所有任务，默认返回摘要。`dataflow drain <session-id>`
停止该会话领取新任务，已有文件继续执行，替换 Pod 后使用新会话接收任务。
进度包含步骤时长、等权完成比例和运行槽位 PID；成功结果记录本任务 CPU 时间与常驻进程生命周期峰值 RSS。

## K8S 与验收

参见 [部署](docs/deployment.md)、[可靠性](docs/architecture.md)、
[API](docs/api.md)、[操作手册](docs/operations.md)。
CI 使用真实 PostgreSQL，分别验证3.11.6和3.14t；K8S 验收实际删除执行器 Pod、重启管控、
取消运行任务，上传 e2e-evidence。具备 Docker/kind/kubectl/Helm 的环境可运行：

```bash
docker build -t dataflowcore:e2e .
bash e2e/run.sh
```

创建 dataflowcore 本地 kind 集群，结束后运行 `kind delete cluster --name dataflowcore`。
验收 PostgreSQL emptyDir 和共享 hostPath 仅用于临时测试集群。

## 范围

第一版支持共享文件系统单文件任务、本地 DAG 和故障后整文件重试。
对象存储、断点续跑、控制面主备、租户隔离、自动 HPA、成功产物与元数据归档是后续扩展。
当前支持手动扩容执行器，队列与容量自动匹配。CPU/内存为准入预算，Pod resources
是容器资源边界。单控制面保证可恢复管理，不保证故障期间API持续可用。

## 算子配置参数

提交时可填写任务级 `parameters` 和各节点的 `steps[].parameters`；算子从 `context.parameters` 读取配置，从 `inputs` 读取上游结果。同名配置以节点值为准，嵌套配置在节点间独立。前端选中节点即可填写参数并提交。

详见 [算子参数、提交示例与优先级](docs/operator-parameters.md)。

## 前端管控台

独立静态前端通过 API 管理任务、查看 DAG 进度/日志/事件/结果、停止与重试任务、观察和排空执行器；编排器支持编辑节点与依赖、JSON 导入/导出、API 校验和提交。前后端分别构建、部署，无生产 npm 依赖。

`docker compose up --build -d` 后打开 **http://127.0.0.1:8081**，连接地址使用 `/api` 即可。Kubernetes 可设置 `console.enabled=true` 启用独立前端 Deployment/Service。

详见 [前端部署、功能边界与浏览器验收](docs/console.md)。

开发启动（Node.js 20+）：`npm run dev --prefix frontend`。默认监听 `0.0.0.0:8000`，
浏览器访问本机或服务器 IP 的 8000 端口，页面 API 地址使用 `/api`。开发服务器将请求
转发到本机 `127.0.0.1:8080`；其他管控地址用 `--api-upstream` 指定。需分别启动管控与执行器。

DAG 编排页支持本地文件上传，成功后自动填写任务输入路径与 SHA256，显示进度并支持取消。默认上限 256 MiB，可通过管控配置调整；同时更新并重启管控与前端，部署/恢复说明见 [文件上传](docs/file-uploads.md)。

上传目录可通过管控 `--upload-dir`、`DATAFLOW_UPLOAD_DIR` 或 Helm `control.uploadDir` 指定。默认 `uploads`，相对于共享 `--data-root`；也支持该范围内的绝对路径，例如 `--data-root /srv/dataflow --upload-dir /srv/dataflow/incoming`。前端自动使用配置后的路径。
