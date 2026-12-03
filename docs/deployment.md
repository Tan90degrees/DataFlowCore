# 部署 Go 运行时

控制面和 Worker 使用同一个 Linux 镜像。构建阶段编译 Go 二进制并按架构安装校验过的
PDFium 共享库，运行阶段包含二进制、共享库、证书和系统依赖。

```sh
docker build -t dataflowcore:go .
docker run --rm dataflowcore:go doctor
```

Compose 从 `.env` 读取 `DATAFLOW_DB_PASSWORD`，将本机 `data/` 挂载到 `/dataflow`。
准备输入、UID 10001 写权限后运行 `docker compose up --build -d`。

Helm 在同一路径为所有 Pod 挂载已有 RWX PVC，并从 Secret 的 `database-url` 读取
PostgreSQL DSN。控制面使用 Recreate 策略和数据库独占锁。Worker 默认健康端口为图表
配置的 8082，`/readyz` 随 pulse 和排空状态更新。

```sh
helm upgrade --install dataflowcore charts/dataflowcore \
  --set image.repository=REGISTRY/dataflowcore \
  --set image.tag=GO_IMAGE_TAG \
  --set existingSecret=DATAFLOW_SECRET \
  --set existingDataClaim=DATAFLOW_PVC
```

| 参数 | 含义 |
| --- | --- |
| `worker.slots` | 每 Worker 并行的文件数，auto 取 CPU 配额 |
| `worker.cpu`、`worker.memoryMB` | 节点内算子准入预算，容器资源限制另设 |
| `worker.ocrConcurrency`、`worker.embeddingConcurrency` | Worker 内各外部服务的请求并发 |
| `worker.ioConcurrency` | 可同时运行的 I/O DAG 算子数 |
| `worker.runtimeVersion` | 算子版本路由，Go 默认 `go-v1` |
| `leaseSeconds`、`worker.interval` | 任务租约和 pulse 周期，执行器自动在租约内缩短实际发送间隔 |

`DATAFLOW_OCR_API_KEY` 和 `DATAFLOW_EMBEDDING_API_KEY` 可以从部署环境注入到
Worker。迁移已存在的数据库和排队任务见 [Go 迁移指南](go-migration.md)。
