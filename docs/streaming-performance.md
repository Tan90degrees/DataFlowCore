# Go PDF 流式入库性能

## 同规格对照

在 Linux AMD EPYC 9V74 上限制为 4 个逻辑 CPU（本轮为 4–7），运行一个管控和一个 Worker。
每版配置 4 个文件槽位、1536 MiB 资源准入预算、144 DPI、每文件最多 4 个 OCR
请求、6 个在途页、128 MiB 页预算。管控元数据和参考向量索引都用独立的 SQLite。
三版用同一 PDFium 二进制、同一批 PDF 和同一模拟服务。

每轮 15 份文档、168 页，先提交 3 份 36 页文件，再提交 12 份 5 页文件。
PDF 含文字和矢量图元。常规场景的 OCR 和 Embedding 延迟都为 3 ms。
下游限速场景的 Embedding 延迟为 85 ms，大页 OCR 为 16 ms。每种场景每版 3 轮，
轮换运行顺序，表中为各轮指标的中位数。测试在空向量索引文件和已创建的输出根
目录上开始，避免旧 Go 版首次并发创建共享路径时的故障干扰吞吐比较。

| 场景 | 版本 | 页/秒 | 工作 CPU 秒 | 峰值 PSS MiB | 空闲 PSS MiB | 短文件 P95 秒 | 大文件 P95 秒 | 首块 P95 秒 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 常规 | Python 3.11.6 | 48.1 | 12.4 | 209.7 | 102.6 | 3.43 | 3.30 | 0.21 |
| 常规 | Go 迁移版 | 38.7 | 13.9 | 164.8 | 16.7 | 4.29 | 4.12 | 0.24 |
| 常规 | Go 优化版 | 56.9 | 9.4 | 99.3 | 16.2 | 2.89 | 2.79 | 0.22 |
| 下游限速 | Python 3.11.6 | 37.8 | 12.7 | 211.4 | 102.5 | 4.39 | 3.57 | 0.30 |
| 下游限速 | Go 迁移版 | 35.5 | 13.5 | 154.0 | 16.6 | 4.68 | 4.06 | 0.34 |
| 下游限速 | Go 优化版 | 44.8 | 9.9 | 101.7 | 16.2 | 3.70 | 3.05 | 0.27 |

每轮 OCR 请求体总量分别为 Python **69.4 MiB**、Go 迁移版 **69.4 MiB**、
Go 优化版 **72.5 MiB**。快速无损压缩的体积代价在这批文档上约为 **4.3%**。

首块 P95 从各文件进入流式阶段开始计时。短文件与长文件 P95 分别从任务提交到
成功记录提交。每约 50 ms 读取管控和 Worker 全部进程的 `smaps_rollup`，峰值
PSS 为采样和的最大值。空闲 PSS 与 CPU 使用相同的进程范围。各阶段累计时间
来自回执，包含调度等待，阶段间可以重叠。

测试夹具使用独立 HTTP 端点和参考 SQLite 索引。测值适用于这组本地文件、CPU 和
延迟设定，现网 OCR、网络带宽、PDF 分布和向量库仍需在相同资源下测量。

## 空队列控制面

本地 SQLite 下用 32 个领取 ID 对空队列执行 `Store.Pulse`。5 次微基准的中位数
从 **2.769 ms/op** 降到 **0.247 ms/op**。分配量从约 **222 KB/op** 降到
**22 KB/op**。1 个领取 ID 均约 0.175 ms/op。同一事务复用 Worker 容量，
遇到首个无可领取任务后停止查队列，仍逐项处理历史领取重放。

## 复现

构建当前 Go 和迁移前的 Go 二进制，另建 Python 3.11 基线环境。所有三个
Worker 在压测中使用 Python 基线环境的同一个 PDFium 库。Linux 上需要 Go 1.25+
和 C 编译器。

```sh
bench_dir=$(mktemp -d)
git worktree add --detach "$bench_dir/go-baseline" fbd4dea
git worktree add --detach "$bench_dir/python-baseline" 2895a2e
go -C "$bench_dir/go-baseline" build -o "$bench_dir/old-go" ./cmd/dataflow
go build -o "$bench_dir/current-go" ./cmd/dataflow
go build -o "$bench_dir/streambench" ./cmd/streambench

uv venv --python 3.11.6 "$bench_dir/py"
uv pip install --python "$bench_dir/py/bin/python" -e "$bench_dir/python-baseline[pdf]"
pdfium=$("$bench_dir/py/bin/python" -c 'import pathlib, pypdfium2_raw; print(pathlib.Path(pypdfium2_raw.__file__).with_name("libpdfium.so"))')

taskset -c 0-3 "$bench_dir/streambench" \
  --go-bin "$bench_dir/current-go" --baseline-go-bin "$bench_dir/old-go" \
  --python-bin "$bench_dir/py/bin/python" --pdfium "$pdfium" --repetitions 3 \
  > "$bench_dir/results.jsonl"
```

可用 `--scenario slow` 单独测慢写入，用 `--candidate-png-compression standard`
比较标准压缩。空队列微基准入口如下。

```sh
go test ./internal/meta -run '^$' -bench '^BenchmarkIdlePulse$' -benchtime=600ms -count=5
```

[三轮原始指标](benchmarks/streaming-go.jsonl)
