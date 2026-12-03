# 流式 PDF 入库

PDF 渲染、OCR、页内切块和向量微批写入在同一个常驻 Go Worker 内运行。PDFium 串行渲染，
OCR 由 goroutine 并发调用，受每文件和每 Worker 的额度约束，先返回的页先切块和入库。页号与字符偏移决定向量键，
到达顺序可以变化。页图只在进程内交接，并随 OCR 请求完成而释放。

任务在控制台显示 `index → receipt`。页级流水线在 `index` 内运行，实时进度显示
OCR 页数和已提交的块数。跨页表格合并和图谱写入需要对应的业务算子。

## 提交任务

在容器内已经安装原生 PDFium。Linux 开发环境可安装相同版本的共享库，再启动 Go Worker。

```bash
scripts/fetch-pdfium.sh /tmp/dataflow-pdfium
export DATAFLOW_PDFIUM_LIBRARY=/tmp/dataflow-pdfium/lib/libpdfium.so
dataflow submit examples/streaming_pdf_ingestion.json --key pdf-ingest-001
```

提交前把示例中的 `input_path` 改成共享数据根目录内的 PDF 绝对路径。OCR 和
Embedding 的 URL 应能从执行器访问。容器可以构建带 PDF 依赖的执行器镜像。

```bash
docker build -t dataflowcore:go .
```

- 设置 `ocr_model` 时，OCR 请求使用 OpenAI 兼容的 Chat Completions 格式，图像以 PNG
  data URL 发送。可以用 `ocr_prompt` 修改识别提示。省略 `ocr_model` 时，OCR 请求体是
  `image/png`，适配接口返回 `{"text": "..."}`。
- 向量服务使用 OpenAI 兼容的 Embeddings 格式。一次请求的 `input` 是文本数组，
  结果按响应中的 `index` 对齐。省略 `embedding_url` 会使用确定性测试向量。
- 有鉴权的服务可在执行器进程环境设置 `DATAFLOW_OCR_API_KEY` 和
  `DATAFLOW_EMBEDDING_API_KEY`。模型配置、提示词或其他影响结果的服务参数变化时，
  更新对应的 `ocr_profile` 或 `embedding_profile`。

执行器使用可复用的 HTTP 连接池，直连配置的 OCR 和向量端点。HTTPS 使用执行器的
系统证书，也支持通过 `SSL_CERT_FILE` 指定证书。

## 并发和内存参数

| 参数 | 默认 | 行为 |
| --- | ---: | --- |
| `pdf_dpi`、`max_page_pixels` | 144、800 万 | 渲染前校验页像素，超限任务永久失败 |
| `png_compression` | `fast` | 快速无损编码。可设为 `standard` 使用标准 PNG 压缩 |
| `inflight_pages` | 6 | 每文件待渲染至切块中的页数上限 |
| `page_buffer_mb` | 128 | 每文件页处理预算，单位 MiB。渲染前按像素和 OCR 响应上限预扣 |
| `ocr_workers` | 4 | 每文件 OCR 并发上限，受 Worker 全局 OCR 请求额度约束 |
| `chunk_size`、`overlap` | 512、32 | 页内字符窗口与重叠大小 |
| `batch_items`、`batch_bytes` | 16、128 KiB | 按块数或文本 UTF-8 字节数触发微批 |
| `batch_wait_ms` | 25 | 从首个待写块入批起计时，达到期限即就绪，前一批提交后继续派发 |

单文件最多保留一个写入中的批次和一个待写批次。在途页额度或页字节预算耗尽时，
执行器暂停渲染。每个文件的渲染 goroutine 复用同尺寸页的位图和 PNG 编码工作区，
位图保留期间始终计入页字节预算。Pod 侧仍用容器内存限制约束 PDFium、
Go 对象和网络缓冲等实际开销。多槽位共用一个推理端点时，应按槽位数量配置
单文件并发上限，以控制执行器总入流。OCR 和向量请求使用独立的 Worker 并发额度。

## 提交状态与恢复

验收索引默认写入共享根目录下的 `page-index.sqlite`，可用 `index_path` 指定。SQLite
验收使用本地文件系统，生产向量数据库通过业务写入适配接入。稳定键包括文档标识、版本、
页号与页内偏移。每个批次在同一事务中记录页 OCR 指纹和向量。任务重新领取后重新 OCR，
已提交的向量按稳定键复用。相同版本的页文本变化会使任务明确失败，防止不同内容混写。Go 实现使用独立的 PDF 索引版本标识，便于与旧 Python 结果并行核对。

写入过程中可能已经存在部分向量。引用任务成功后生成的 `receipt.json` 可选择正式版本。
回执包含首次提交耗时、峰值在途页和页预算、按原因统计的微批次数，以及按页数或字节额度
统计的渲染准入等待。回执的 `stream.stage_seconds` 记录 PDF 渲染、PNG 编码、OCR
请求及向量化与写入的累计耗时。各阶段并行，阶段总和可以大于文件耗时。任务取消或丢失租约后的已提交批次可供后续重试复用。

同规格对照、空队列 pulse 微基准和复现命令见 [流式入库性能](streaming-performance.md)。
