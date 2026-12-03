"""Bounded PDF page streaming with OCR, microbatched embeddings and a reference index."""

import base64
import hashlib
import json
import math
import os
import sqlite3
import ssl
import threading
import time
from concurrent.futures import wait
from contextlib import closing
from dataclasses import dataclass
from functools import partial
from io import BytesIO
from urllib.parse import urlsplit

from dataflowcore.contracts import Invalid, canonical, fingerprint, integer
from dataflowcore.examples.ingestion import fixture_vector, receipt
from dataflowcore.runtime import PermanentError, under_root
from dataflowcore.sdk import Pipeline

MIB = 1024 * 1024
OCR_RESPONSE_LIMIT = MIB
OCR_TEXT_RESERVATION = OCR_RESPONSE_LIMIT * 6
PDFIUM_LOCK = threading.Lock()


def pipeline(**defaults):
    return (
        Pipeline("streaming-pdf-ingestion", **defaults)
        .step("index", index_pdf, workload="cpu", resources={"cpu": 1, "memory_mb": 256})
        .step(
            "receipt",
            receipt,
            depends_on=["index"],
            workload="io",
            resources={"cpu": 0.1, "memory_mb": 32},
        )
    )


@dataclass(frozen=True)
class Limits:
    dpi: int
    max_page_pixels: int
    page_buffer_bytes: int
    inflight_pages: int
    ocr_workers: int
    chunk_size: int
    overlap: int
    batch_items: int
    batch_bytes: int
    batch_wait_seconds: float

    @classmethod
    def parse(cls, parameters):
        def number(name, default, low, high):
            return integer(parameters.get(name, default), name, low, high)

        chunk_size = number("chunk_size", 512, 16, 32768)
        inflight = number("inflight_pages", 6, 1, 64)
        return cls(
            dpi=number("pdf_dpi", 144, 36, 600),
            max_page_pixels=number("max_page_pixels", 8_000_000, 1, 50_000_000),
            page_buffer_bytes=number("page_buffer_mb", 128, 1, 4096) * MIB,
            inflight_pages=inflight,
            ocr_workers=min(inflight, number("ocr_workers", 4, 1, 64)),
            chunk_size=chunk_size,
            overlap=number("overlap", 32 if chunk_size > 32 else 0, 0, chunk_size - 1),
            batch_items=number("batch_items", 16, 1, 256),
            batch_bytes=number("batch_bytes", 128 * 1024, chunk_size * 4, 4 * MIB),
            batch_wait_seconds=number("batch_wait_ms", 25, 1, 10000) / 1000,
        )


class PdfPages:
    def __init__(self, path, dpi):
        from pypdfium2 import PdfDocument, PdfiumError

        self.scale = dpi / 72
        try:
            with PDFIUM_LOCK:
                self.document = PdfDocument(path)
                self.count = len(self.document)
        except PdfiumError as exc:
            raise PermanentError(f"cannot open input PDF: {exc}") from exc

    def measure(self, number):
        with PDFIUM_LOCK:
            width, height = self.document.get_page_size(number)
        if not all(math.isfinite(value) and value > 0 for value in (width, height)):
            raise PermanentError(f"invalid dimensions for PDF page {number + 1}")
        return math.ceil(width * self.scale) * math.ceil(height * self.scale)

    def render(self, number):
        with (
            PDFIUM_LOCK,
            closing(self.document[number]) as page,
            closing(page.render(scale=self.scale)) as bitmap,
            bitmap.to_pil() as image,
            BytesIO() as content,
        ):
            image.save(content, format="PNG")
            return content.getvalue()

    def close(self):
        with PDFIUM_LOCK:
            self.document.close()


def endpoint(parameters, key, *, required=False):
    value = parameters.get(key)
    if value is None and not required:
        return None
    if not isinstance(value, str):
        raise Invalid(f"{key} must be an HTTP(S) URL")
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError as exc:
        raise Invalid(f"{key} must be an HTTP(S) URL") from exc
    if (
        parsed.scheme not in ("http", "https")
        or not parsed.hostname
        or port == 0
        or parsed.username is not None
    ):
        raise Invalid(f"{key} must be an HTTP(S) URL without credentials")
    return value


def request_json(client, url, body, content_type, token, limit):
    headers = {"Content-Type": content_type, "Accept-Encoding": "identity"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    payload = bytearray()
    with client.stream("POST", url, content=body, headers=headers) as response:
        status = response.status_code
        if 300 <= status < 500 and status not in (408, 429):
            raise PermanentError(f"inference service rejected input: HTTP {status}")
        response.raise_for_status()
        for part in response.iter_raw(chunk_size=65536):
            if len(payload) + len(part) > limit:
                raise PermanentError("inference response exceeds the configured size limit")
            payload.extend(part)
    try:
        return json.loads(payload)
    except ValueError as exc:
        raise PermanentError("inference service returned invalid JSON") from exc


class Inference:
    def __init__(self, parameters):
        self.ocr_url = endpoint(parameters, "ocr_url", required=True)
        self.ocr_model = parameters.get("ocr_model")
        self.ocr_prompt = parameters.get("ocr_prompt", "OCR:")
        self.ocr_profile = parameters.get("ocr_profile")
        self.embedding_url = endpoint(parameters, "embedding_url")
        self.embedding_model = parameters.get("embedding_model")
        self.embedding_profile = parameters.get(
            "embedding_profile", self.embedding_model or "fixture-sha256-v1"
        )
        for key in ("ocr_profile", "ocr_prompt", "embedding_profile"):
            value = getattr(self, key)
            if not isinstance(value, str) or not value or len(value) > 4096:
                raise Invalid(f"{key} must be a nonempty string of at most 4096 characters")
        for key in ("ocr_model", "embedding_model"):
            value = getattr(self, key)
            if value is not None and (not isinstance(value, str) or not 1 <= len(value) <= 4096):
                raise Invalid(f"{key} must be a nonempty string of at most 4096 characters")
        if self.embedding_url and not self.embedding_model:
            raise Invalid("embedding_model is required with embedding_url")

    def ocr(self, client, image):
        token = os.environ.get("DATAFLOW_OCR_API_KEY")
        if self.ocr_model:
            image_url = "data:image/png;base64," + base64.b64encode(image).decode("ascii")
            body = canonical(
                {
                    "model": self.ocr_model,
                    "messages": [
                        {
                            "role": "user",
                            "content": [
                                {"type": "text", "text": self.ocr_prompt},
                                {"type": "image_url", "image_url": {"url": image_url}},
                            ],
                        }
                    ],
                }
            ).encode()
            result = request_json(
                client, self.ocr_url, body, "application/json", token, OCR_RESPONSE_LIMIT
            )
        else:
            result = request_json(
                client, self.ocr_url, image, "image/png", token, OCR_RESPONSE_LIMIT
            )
        try:
            text = result["choices"][0]["message"]["content"] if self.ocr_model else result["text"]
            if not isinstance(text, str):
                raise TypeError
            text.encode()
        except (IndexError, KeyError, TypeError, UnicodeError) as exc:
            raise PermanentError("invalid OCR text in response") from exc
        return text

    def embed(self, client, texts):
        if not self.embedding_url:
            return [fixture_vector(text) for text in texts]
        body = json.dumps(
            {"model": self.embedding_model, "input": texts},
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode()
        response = request_json(
            client,
            self.embedding_url,
            body,
            "application/json",
            os.environ.get("DATAFLOW_EMBEDDING_API_KEY"),
            2 * MIB,
        )
        vectors = [None] * len(texts)
        try:
            rows = response["data"]
            if not isinstance(rows, list) or len(rows) != len(vectors):
                raise ValueError
            for row in rows:
                index, vector = row["index"], row["embedding"]
                if (
                    type(index) is not int
                    or not 0 <= index < len(vectors)
                    or vectors[index] is not None
                    or not isinstance(vector, list)
                    or not 1 <= len(vector) <= 4096
                    or any(
                        type(value) not in (int, float) or not math.isfinite(value)
                        for value in vector
                    )
                ):
                    raise ValueError
                vectors[index] = vector
            if len({len(vector) for vector in vectors}) != 1:
                raise ValueError
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise PermanentError("invalid embedding batch response") from exc
        return vectors


@dataclass(frozen=True)
class Chunk:
    page: int
    offset: int
    text: str
    page_sha256: str


def page_chunks(page, text, size, overlap):
    digest = hashlib.sha256(text.encode()).hexdigest()
    if not text:
        yield Chunk(page, -1, "", digest)
        return
    for offset in range(0, len(text), size - overlap):
        yield Chunk(page, offset, text[offset : offset + size], digest)
        if offset + size >= len(text):
            break


class VectorIndex:
    def __init__(self, context, path, document, version, embed):
        self.context, self.path, self.embed = context, path, embed
        self.identity = (document, version)
        with closing(sqlite3.connect(path, timeout=15)) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS page_ocr (document TEXT, version TEXT, "
                "page INTEGER, sha256 TEXT NOT NULL, "
                "PRIMARY KEY(document, version, page)) WITHOUT ROWID"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS page_vectors (document TEXT, version TEXT, "
                "page INTEGER, offset INTEGER, text TEXT NOT NULL, vector TEXT NOT NULL, "
                "PRIMARY KEY(document, version, page, offset)) WITHOUT ROWID"
            )

    def missing(self, conn, chunk):
        return (
            conn.execute(
                "SELECT 1 FROM page_vectors WHERE document = ? AND version = ? "
                "AND page = ? AND offset = ?",
                (*self.identity, chunk.page, chunk.offset),
            ).fetchone()
            is None
        )

    def verify_page(self, conn, page, digest):
        old = conn.execute(
            "SELECT sha256 FROM page_ocr WHERE document = ? AND version = ? AND page = ?",
            (*self.identity, page),
        ).fetchone()
        if old is not None and old[0] != digest:
            raise PermanentError("OCR changed for an indexed page; use a new ocr_profile")
        return old is None

    def write(self, chunks):
        pages = {chunk.page: chunk.page_sha256 for chunk in chunks}
        with closing(sqlite3.connect(self.path, timeout=15)) as conn:
            new_pages = [
                page for page, digest in pages.items() if self.verify_page(conn, page, digest)
            ]
            missing = [chunk for chunk in chunks if chunk.offset >= 0 and self.missing(conn, chunk)]
            if not missing and not new_pages:
                return 0
            vectors = self.embed([chunk.text for chunk in missing]) if missing else []
            self.context.check_cancelled()
            written = 0
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                for page, digest in pages.items():
                    if self.verify_page(conn, page, digest):
                        conn.execute(
                            "INSERT INTO page_ocr VALUES (?, ?, ?, ?)",
                            (*self.identity, page, digest),
                        )
                for chunk, vector in zip(missing, vectors, strict=True):
                    if self.missing(conn, chunk):
                        conn.execute(
                            "INSERT INTO page_vectors VALUES (?, ?, ?, ?, ?, ?)",
                            (
                                *self.identity,
                                chunk.page,
                                chunk.offset,
                                chunk.text,
                                canonical(vector),
                            ),
                        )
                        written += 1
                self.context.check_cancelled()
            return written


class PageStream:
    def __init__(self, context, pages, recognize, write, limits):
        self.context, self.pages = context, pages
        self.recognize, self.write = recognize, write
        self.limits = limits
        self.ocr_workers = min(limits.ocr_workers, max(1, context.io_item_workers - 1))
        self.wakeup = threading.Event()
        self.next_page = 0
        self.next_reservation = None
        self.reserved_bytes = 0
        self.rendering = None
        self.ocr = {}
        self.current = None
        self.candidate = None
        self.batch = []
        self.batch_bytes = 0
        self.deadline = None
        self.flush_reason = None
        self.writing = None
        self.writing_chunks = 0
        self.started = time.monotonic()
        self.admission_wait = None
        self.metrics = {
            "pages_rendered": 0,
            "pages_recognized": 0,
            "chunks_committed": 0,
            "chunks_inserted": 0,
            "peak_inflight_pages": 0,
            "peak_reserved_page_bytes": 0,
            "first_commit_seconds": None,
            "batch_flushes": dict.fromkeys(("items", "bytes", "timeout", "eof"), 0),
            "page_admission_wait_seconds": dict.fromkeys(("inflight_pages", "page_bytes"), 0.0),
        }

    @property
    def page_count(self):
        return len(self.ocr) + (self.rendering is not None) + (self.current is not None)

    @property
    def input_done(self):
        return (
            self.next_page == self.pages.count and self.page_count == 0 and self.candidate is None
        )

    def submit(self, fn, item, *, workload):
        future = self.context.submit_item(fn, item, workload=workload)
        future.add_done_callback(lambda _: self.wakeup.set())
        return future

    def track_admission(self, reason=None):
        now = time.monotonic()
        if self.admission_wait is not None:
            previous, started = self.admission_wait
            if previous == reason:
                return
            self.metrics["page_admission_wait_seconds"][previous] += now - started
        self.admission_wait = (reason, now) if reason else None

    def start_render(self):
        if self.rendering is not None or self.next_page == self.pages.count:
            return False
        if self.page_count >= self.limits.inflight_pages:
            self.track_admission("inflight_pages")
            return False
        if self.next_reservation is None:
            pixels = self.pages.measure(self.next_page)
            if pixels > self.limits.max_page_pixels:
                raise PermanentError(f"PDF page {self.next_page + 1} exceeds max_page_pixels")
            # Charge for the bitmap, PNG and the optional base64/JSON request.
            # The fixed part covers the bounded OCR response and its decoded text.
            self.next_reservation = pixels * 24 + OCR_TEXT_RESERVATION
            if self.next_reservation > self.limits.page_buffer_bytes:
                raise PermanentError(f"PDF page {self.next_page + 1} exceeds page_buffer_mb")
        if self.reserved_bytes + self.next_reservation > self.limits.page_buffer_bytes:
            self.track_admission("page_bytes")
            return False
        self.track_admission()
        page, cost = self.next_page, self.next_reservation
        self.reserved_bytes += cost
        self.next_page += 1
        self.next_reservation = None
        future = self.submit(self.pages.render, page, workload="cpu")
        self.rendering = future, page, cost
        self.metrics["peak_inflight_pages"] = max(
            self.metrics["peak_inflight_pages"], self.page_count
        )
        self.metrics["peak_reserved_page_bytes"] = max(
            self.metrics["peak_reserved_page_bytes"], self.reserved_bytes
        )
        return True

    def start_ocr(self):
        if self.rendering is None or len(self.ocr) >= self.ocr_workers:
            return False
        future, page, cost = self.rendering
        if not future.done():
            return False
        request = self.submit(self.recognize, future.result(), workload="io")
        self.ocr[request] = page, cost
        self.rendering = None
        self.metrics["pages_rendered"] += 1
        return True

    def collect_page(self):
        future = next((item for item in self.ocr if item.done()), None)
        if future is None:
            return False
        page, cost = self.ocr.pop(future)
        chunks = page_chunks(page, future.result(), self.limits.chunk_size, self.limits.overlap)
        self.current = chunks
        self.reserved_bytes -= cost - OCR_TEXT_RESERVATION
        self.metrics["pages_recognized"] += 1
        self.report()
        return True

    def take_chunk(self):
        if self.flush_reason:
            return False
        if self.candidate is None:
            if self.current is None:
                return self.collect_page()
            chunk = next(self.current, None)
            if chunk is None:
                self.current = None
                self.reserved_bytes -= OCR_TEXT_RESERVATION
                return True
            self.candidate = chunk, len(chunk.text.encode())
        chunk, size = self.candidate
        if self.batch_bytes + size > self.limits.batch_bytes:
            self.flush_reason = "bytes"
            return True
        if not self.batch:
            self.deadline = time.monotonic() + self.limits.batch_wait_seconds
        self.batch.append(chunk)
        self.batch_bytes += size
        self.candidate = None
        if len(self.batch) >= self.limits.batch_items:
            self.flush_reason = "items"
        elif self.batch_bytes == self.limits.batch_bytes:
            self.flush_reason = "bytes"
        return True

    def flush(self):
        if not self.batch:
            return False
        if self.flush_reason is None:
            if self.input_done:
                self.flush_reason = "eof"
            elif time.monotonic() >= self.deadline:
                self.flush_reason = "timeout"
        if self.writing is not None or self.flush_reason is None:
            return False
        self.writing = self.submit(self.write, self.batch, workload="io")
        self.writing_chunks = sum(chunk.offset >= 0 for chunk in self.batch)
        self.metrics["batch_flushes"][self.flush_reason] += 1
        self.batch, self.batch_bytes = [], 0
        self.deadline = self.flush_reason = None
        return True

    def collect_write(self):
        if self.writing is None or not self.writing.done():
            return False
        self.metrics["chunks_inserted"] += self.writing.result()
        self.metrics["chunks_committed"] += self.writing_chunks
        if self.writing_chunks and self.metrics["first_commit_seconds"] is None:
            self.metrics["first_commit_seconds"] = time.monotonic() - self.started
        self.writing = None
        self.report()
        return True

    def report(self):
        metrics = self.metrics
        self.context.report(
            metrics["pages_recognized"],
            self.pages.count,
            message=f"OCR pages: {metrics['pages_recognized']}/{self.pages.count}; "
            f"committed chunks: {metrics['chunks_committed']}",
        )

    def run(self):
        self.report()
        try:
            while True:
                self.wakeup.clear()
                self.context.check_cancelled()
                if (
                    self.collect_write()
                    or self.flush()
                    or self.start_ocr()
                    or self.start_render()
                    or self.take_chunk()
                ):
                    continue
                if self.input_done and self.writing is None and not self.batch:
                    return self.metrics

                # Wake immediately on a completed stage or on the batch deadline.
                # The bounded wait also observes supervisor cancellation.
                delay = 0.1
                if self.deadline is not None and self.flush_reason is None:
                    delay = min(delay, max(0, self.deadline - time.monotonic()))
                self.wakeup.wait(delay)
        finally:
            for future in self.ocr:
                future.cancel()
            if self.writing is not None:
                self.writing.cancel()
            if self.rendering is not None:
                # The PDF handle is owned by the caller and must outlive render().
                future = self.rendering[0]
                if not future.cancel():
                    wait([future])


def index_pdf(context, inputs):
    import httpx

    params = context.parameters
    limits = Limits.parse(params)
    inference = Inference(params)
    if context.resources and limits.page_buffer_bytes >= context.resources["memory_mb"] * MIB:
        raise Invalid("page_buffer_mb must be below the index step memory reservation")
    document = params.get("document_id", str(context.input_path))
    if not isinstance(document, str) or not document or len(document) > 4096:
        raise Invalid("invalid document_id")
    root = context.output_dir.parents[2]
    path = under_root(params.get("index_path", root / "page-index.sqlite"), root)
    version = fingerprint(
        {
            "format": "pdf-page-v1",
            "input_sha256": context.input_sha256,
            "pdf_dpi": limits.dpi,
            "ocr_profile": inference.ocr_profile,
            "ocr_model": inference.ocr_model,
            "ocr_prompt": inference.ocr_prompt if inference.ocr_model else None,
            "chunk_size": limits.chunk_size,
            "overlap": limits.overlap,
            "embedding_profile": inference.embedding_profile,
            "embedding_model": inference.embedding_model if inference.embedding_url else None,
        }
    )
    with closing(PdfPages(context.input_path, limits.dpi)) as pages:
        if not pages.count:
            raise PermanentError("PDF has no pages")
        client = context.resource(
            "inference-http",
            lambda: httpx.Client(timeout=15, trust_env=False, verify=ssl.create_default_context()),
        )
        index = VectorIndex(context, path, document, version, partial(inference.embed, client))
        metrics = PageStream(
            context, pages, partial(inference.ocr, client), index.write, limits
        ).run()
    return {
        "document_id": document,
        "version": version,
        "input_sha256": context.input_sha256,
        "pages": metrics["pages_recognized"],
        "chunks": metrics["chunks_committed"],
        "stream": metrics,
    }
