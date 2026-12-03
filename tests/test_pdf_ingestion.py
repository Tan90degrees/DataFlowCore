import base64
import json
import sqlite3
import threading
import time
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from dataflowcore.examples.pdf_ingestion import pipeline
from tests.test_e2e import until

pdfium = pytest.importorskip("pypdfium2")
pytest.importorskip("PIL")


class Model:
    def __init__(self):
        self.release_page = threading.Event()
        self.release_embedding = threading.Event()
        self.changed = False
        self.ocr_calls = []
        self.embed_calls = []
        self.lock = threading.Lock()

    def ocr(self, data):
        width = int.from_bytes(data[16:20], "big")
        with self.lock:
            self.ocr_calls.append(width)
        if width == 100:
            self.release_page.wait(15)
            return "first page"
        if width == 300:
            return "📄" * 20
        return "" if self.changed else "a" * 16 + "b"

    def embed(self, texts):
        with self.lock:
            self.embed_calls.append(texts)
        self.release_embedding.wait(15)
        return [
            {"index": index, "embedding": [len(text)]}
            for index, text in reversed(list(enumerate(texts)))
        ]


@pytest.fixture
def model():
    fixture = Model()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            if self.path == "/ocr":
                result = {"text": fixture.ocr(data)}
            elif self.path == "/chat/completions":
                image = json.loads(data)["messages"][0]["content"][1]["image_url"]["url"]
                text = fixture.ocr(base64.b64decode(image.split(",", 1)[1], validate=True))
                result = {"choices": [{"message": {"content": text}}]}
            elif self.path == "/embeddings":
                result = {"data": fixture.embed(json.loads(data)["input"])}
            else:
                self.send_error(404)
                return
            payload = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            try:
                self.wfile.write(payload)
            except (BrokenPipeError, ConnectionResetError):
                pass  # An intentionally killed worker may have closed its request.

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        fixture.url = f"http://127.0.0.1:{server.server_port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield fixture
        finally:
            fixture.release_page.set()
            fixture.release_embedding.set()
            server.shutdown()
            thread.join(timeout=3)


def pdf(path, widths):
    with closing(pdfium.PdfDocument.new()) as document:
        for width in widths:
            document.new_page(width, 100).close()
        document.save(path)
    return path


def submit(cluster, model, path, **parameters):
    flow = pipeline(
        retry_delay=0,
        timeout=25,
        parameters={
            "ocr_url": model.url + "/ocr",
            "ocr_profile": "test-ocr",
            "embedding_url": model.url + "/embeddings",
            "embedding_model": "test-vector",
            "pdf_dpi": 72,
            "chunk_size": 16,
            "overlap": 0,
            **parameters,
        },
    )
    return cluster.client.submit(flow.spec(path))


def vectors(root):
    path = root / "page-index.sqlite"
    if not path.exists():
        return []
    with closing(sqlite3.connect(path)) as conn:
        if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'page_vectors'"
        ).fetchone():
            return []
        return conn.execute(
            "SELECT page, offset, text, vector FROM page_vectors ORDER BY page, offset"
        ).fetchall()


def test_later_page_flushes_before_slow_first_page_and_survives_worker_loss(cluster, model):
    model.release_embedding.set()
    worker = cluster.worker(1, "--runner-io-map-workers", "3")
    path = pdf(cluster.root / "pages.pdf", [100, 200])
    parameters = {"ocr_url": model.url + "/chat/completions", "ocr_model": "test-vlm"}
    task = submit(cluster, model, path, **parameters)
    second_page = [(1, 0, "a" * 16, "[16]"), (1, 16, "b", "[1]")]
    until(lambda: vectors(cluster.root) == second_page)
    assert not model.release_page.is_set()
    assert cluster.client.get(task["id"])["state"] == "RUNNING"
    assert model.embed_calls == [["a" * 16, "b"]]

    worker.kill()
    worker.wait(timeout=3)
    model.release_page.set()
    cluster.worker()
    final = cluster.state(task["id"], "SUCCEEDED")
    assert [attempt["state"] for attempt in final["attempts"]] == ["LOST", "SUCCEEDED"]
    assert vectors(cluster.root) == [(0, 0, "first page", "[10]"), *second_page]
    stream = final["result"]["steps"]["receipt"]["stream"]
    assert stream["chunks_committed"] == 3
    assert stream["chunks_inserted"] == 1
    assert model.embed_calls == [["a" * 16, "b"], ["first page"]]

    model.changed = True
    changed = submit(cluster, model, path, **parameters)
    failed = cluster.state(changed["id"], "FAILED")
    assert failed["attempt_count"] == 1
    assert "OCR changed for an indexed page" in failed["error"]
    assert len(vectors(cluster.root)) == 3


def test_slow_sink_bounds_the_number_of_inflight_pages(cluster, model):
    cluster.worker()
    path = pdf(cluster.root / "many-pages.pdf", [200] * 12)
    task = submit(cluster, model, path, inflight_pages=2, batch_items=1, page_buffer_mb=16)
    until(lambda: model.embed_calls and len(model.ocr_calls) >= 2)
    time.sleep(0.25)
    assert len(model.ocr_calls) <= 4
    assert len(model.embed_calls) == 1
    model.release_embedding.set()
    final = cluster.state(task["id"], "SUCCEEDED")
    stream = final["result"]["steps"]["receipt"]["stream"]
    assert stream["peak_inflight_pages"] == 2
    assert 0 < stream["peak_reserved_page_bytes"] <= 16 * 1024 * 1024
    assert stream["batch_flushes"] == {"items": 24, "bytes": 0, "timeout": 0, "eof": 0}
    assert len(vectors(cluster.root)) == 24


def test_batch_bytes_count_utf8_and_flush_the_tail(cluster, model):
    model.release_embedding.set()
    cluster.worker()
    path = pdf(cluster.root / "unicode.pdf", [300])
    task = submit(cluster, model, path, batch_bytes=64, batch_wait_ms=10000)
    final = cluster.state(task["id"], "SUCCEEDED")
    stream = final["result"]["steps"]["receipt"]["stream"]
    assert stream["batch_flushes"] == {"items": 0, "bytes": 1, "timeout": 0, "eof": 1}
    assert model.embed_calls == [["📄" * 16], ["📄" * 4]]


@pytest.mark.parametrize("limits", [{"max_page_pixels": 100}, {"page_buffer_mb": 1}])
def test_page_limits_fail_before_render_and_ocr(cluster, model, limits):
    cluster.worker()
    task = submit(cluster, model, pdf(cluster.root / "oversized.pdf", [200]), **limits)
    failed = cluster.state(task["id"], "FAILED")
    assert failed["attempt_count"] == 1
    assert next(iter(limits)) in failed["error"]
    assert model.ocr_calls == []
