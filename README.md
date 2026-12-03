# DataFlowCore

DataFlowCore 是面向文件处理和 RAG 入库的 Go DAG 执行器。一个文件是一个持久任务，
一次执行尝试归属一个 Worker。控制面和 Worker 使用同一个 `dataflow` 二进制，
生产元数据保存在 PostgreSQL。SQLite 可用于本机开发。

- 控制面负责提交、幂等键、领取、续租、取消、排空、重试和事件查询。
- 常驻 Worker 用 goroutine 并行处理多个文件，在一个进程内推进 DAG。算子依赖通过
  Go 对象引用交接，完成结果序列化后进入任务 API。
- PDF 入库在单个 Worker 内按页渲染和并发 OCR。文本块按条数、UTF-8 字节数或等待
  时间触发微批，写入变慢时由在途页数与页字节预算向上游施加背压。
- Docker 镜像、Compose、Helm 和管控台使用 Go 控制面与执行器。

## 本机启动

需要 Linux、Go 1.25+ 和 C 编译器。SQLite 驱动通过 CGO 链接。PDF 入库需要原生
PDFium，共享库随容器镜像发布，也可单独安装。文本 DAG 可以直接运行。

```sh
mkdir -p build data
go build -o build/dataflow ./cmd/dataflow
export PATH="$PWD/build:$PATH"
printf 'hello world hello\n' > data/input.txt
dataflow control --data-root "$PWD/data" --dsn "sqlite:///$PWD/data/state.db"
```

在另一个终端启动 Worker，并把 `examples/file_pipeline.json` 中的 input_path 改成实际
文件路径后提交。容器内使用示例路径 `/dataflow/input.txt`。

```sh
dataflow worker --data-root "$PWD/data" --slots 2 --cpu 2 --memory-mb 1024
dataflow submit examples/file_pipeline.json --key word-count-001
dataflow wait TASK_ID
```

PDF 参考配置见 [流式 PDF 入库](docs/streaming-pdf-ingestion.md)。管理接口见 [API](docs/api.md)。

## 部署

本机 Compose 需要在 `.env` 中提供 `DATAFLOW_DB_PASSWORD`，并准备 UID 10001 可写的
`data/` 目录。运行 `docker compose up --build -d --scale worker=2` 后，在
`http://127.0.0.1:8081` 打开管控台。Helm 使用现有 PostgreSQL Secret 和同路径挂载的
RWX PVC。镜像需要包含当前 Go 构建，图表的运行包版本默认为 `go-v1`。

## 从 Python 执行器迁移

保留原 PostgreSQL schema 或 SQLite 文件。Go 控制器继续使用原有 schema version 1
和控制器独占锁。停掉旧控制面前，先排空旧 Worker 和在途任务。检查历史记录、输出路径和
新任务后再放量。切换步骤及算子适配方式见 [Go 迁移指南](docs/go-migration.md)。

## 验证

```sh
scripts/fetch-pdfium.sh /tmp/dataflow-pdfium
export DATAFLOW_PDFIUM_LIBRARY=/tmp/dataflow-pdfium/lib/libpdfium.so
go vet ./...
go test -race ./...
helm lint charts/dataflowcore
```

同规格对照及复现命令见 [流式入库性能](docs/streaming-performance.md)。

设置 `DATAFLOW_GO_TEST_POSTGRES` 后，进程级测试会在临时 schema 上验证真实
PostgreSQL。Go 流式行为、跨页聚合和图谱业务边界见迁移及入库文档。
