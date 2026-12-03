"""A bounded local DAG engine, running entirely inside one task process."""

import asyncio
import copy
import hashlib
import importlib
import inspect
import json
import os
import signal
import sys
import sysconfig
import threading
import time
import traceback
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from .contracts import Invalid, TaskSpec, canonical, integer
from .runner_runtime import RunnerRuntime


class PermanentError(Exception):
    """Operator error which must not be automatically retried."""


class Cancelled(Exception):
    pass


def runtime_capabilities():
    available = sysconfig.get_config_var("Py_GIL_DISABLED") == 1
    enabled = getattr(sys, "_is_gil_enabled", lambda: True)()
    return {
        "python": sys.version,
        "python_version": ".".join(map(str, sys.version_info[:3])),
        "free_threaded_build": available,
        "gil_enabled": enabled,
        "execution_model": "gil_process_slots" if enabled else "free_threaded_threads",
    }


def check_runtime(allow_gil=None):
    info = runtime_capabilities()
    if sys.version_info < (3, 11):  # noqa: UP036 - doctor also validates standalone source checkouts
        raise PermanentError("Python 3.11 or newer is required")
    if allow_gil is False and (not info["free_threaded_build"] or info["gil_enabled"]):
        raise PermanentError("A free-threaded Python build with GIL disabled is required")
    return info


def require_free_threading(allow_gil=False):
    """Compatibility helper: explicit strict validation; auto mode uses check_runtime."""
    return check_runtime(allow_gil)


def under_root(path, root):
    resolved, base = Path(path).resolve(), Path(root).resolve()
    if not resolved.is_relative_to(base):
        raise Invalid("path is outside the configured data root")
    return resolved


def file_hash(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def atomic_json(path, value, *, durable=True):
    path = Path(path)
    temp = path.with_suffix(".tmp")
    with temp.open("w") as stream:
        stream.write(canonical(value))
        stream.flush()
        if durable:
            os.fsync(stream.fileno())
    os.replace(temp, path)


class Progress:
    def __init__(self, path, steps, flush_interval=0.1, runner=None, scheduler=None):
        self.path = path
        self.lock = threading.Lock()
        self.steps = {
            s["id"]: {
                "state": "PENDING",
                **{key: s[key] for key in ("workload", "resources") if key in s},
            }
            for s in steps
        }
        self.flush_interval, self.last_flush = flush_interval, 0.0
        self.started = time.monotonic()
        self.state, self.closed = "RUNNING", False
        self.first_running = True
        self.runner = runner
        self.scheduler = scheduler
        self.update()

    def update(self, sid=None, *, force=False, **values):
        with self.lock:
            if self.closed:
                return
            if sid:
                if values.get("state") == "RUNNING":
                    values["started_at"] = time.time()
                    if self.first_running:
                        force, self.first_running = True, False
                elif values.get("state") in ("SUCCEEDED", "FAILED", "CANCELLED"):
                    values["finished_at"] = time.time()
                    values["duration_seconds"] = max(
                        0, values["finished_at"] - self.steps[sid].get("started_at", time.time())
                    )
                self.steps[sid].update(values)
            if force or time.monotonic() - self.last_flush >= self.flush_interval:
                self.flush_locked()

    def flush_locked(self, *, durable=False):
        completed = sum(s["state"] == "SUCCEEDED" for s in self.steps.values())
        fractions = sum(
            1
            if s["state"] == "SUCCEEDED"
            else min(1, s.get("completed", 0) / s["total"])
            if s.get("total") and s["state"] == "RUNNING"
            else 0
            for s in self.steps.values()
        )
        snapshot = {
            "steps": self.steps,
            "completed_steps": completed,
            "total_steps": len(self.steps),
            "fraction": fractions / len(self.steps),
            "state": self.state,
            "updated_at": time.time(),
            "elapsed_seconds": time.monotonic() - self.started,
        }
        if self.runner:
            snapshot["runner"] = self.runner
        if self.scheduler:
            snapshot["scheduler"] = self.scheduler()
        if len(canonical(snapshot)) > 200_000:
            for step in self.steps.values():
                step.pop("message", None)
                step.pop("error", None)
        if len(canonical(snapshot)) > 200_000:
            # At the 1000-step contract limit, verbose counters/timestamps may
            # exceed the renewal budget. Preserve every step's lifecycle state.
            snapshot["steps"] = {sid: {"state": step["state"]} for sid, step in self.steps.items()}
        # Live progress is a replaceable workspace snapshot. The terminal
        # snapshot is fsynced once, then committed with the result by the worker.
        atomic_json(self.path, snapshot, durable=durable)
        self.last_flush = time.monotonic()

    def finish(self, state):
        with self.lock:
            self.state = state
            for step in self.steps.values():
                if step["state"] == "PENDING":
                    step["state"] = "SKIPPED"
                elif step["state"] in ("RUNNING", "WAITING_RESOURCES"):
                    step.update(state="CANCELLED", finished_at=time.time())
            self.flush_locked(durable=True)
            self.closed = True


@dataclass(frozen=True)
class Context:
    task_id: str
    attempt_id: str
    step_id: str
    input_path: Path
    output_dir: Path
    parameters: dict
    cancelled: threading.Event
    _progress: Progress
    _runtime: object = None
    _operator: str = ""
    workload: str = "cpu"
    resources: dict | None = None
    input_sha256: str | None = None

    def check_cancelled(self):
        if self.cancelled.is_set():
            raise Cancelled("task cancellation requested")

    def report(self, completed, total=None, message=""):
        self.check_cancelled()
        if type(completed) is not int or completed < 0:
            raise Invalid("completed must be a nonnegative integer")
        if total is not None and (type(total) is not int or total < completed):
            raise Invalid("total must be an integer >= completed")
        self._progress.update(
            self.step_id, completed=completed, total=total, message=str(message)[:2000]
        )

    def resource(self, key, factory):
        """Reuse an explicitly task-independent resource in this runner process.

        Keys are scoped to the operator reference. Include configuration/model identity
        in the key when it changes the resource. Factories must not capture task state.
        """
        self.check_cancelled()
        if self._runtime is None:
            raise Invalid("context.resource requires a managed runner runtime")
        return self._runtime.resource(self._operator, key, factory)

    def submit_item(self, fn, *args, workload):
        """Submit bounded page/chunk work to an existing runner pool.

        The operator owns admission and must drain its futures before returning.
        Item functions must cooperate with cancellation and avoid waiting on this pool.
        """
        self.check_cancelled()
        if self._runtime is None or workload not in ("cpu", "io"):
            raise Invalid("submit_item requires a managed runner and a cpu or io workload")

        def invoke(*values):
            self.check_cancelled()
            value = fn(*values)
            self.check_cancelled()
            return value

        return self._runtime.submit_item(
            invoke, args, workload, f"{self.attempt_id}:{self.step_id}"
        )

    @property
    def io_item_workers(self):
        return self._runtime.io_map_workers

    def map(self, fn, items, *, max_workers=4, max_pending=None):
        """Ordered streaming page/chunk parallelism, with bounded producer prefetch.

        The operator must consume or close the iterator. Running calls must cooperate
        with check_cancelled; the supervisor terminates uncooperative task processes.
        """
        integer(max_workers, "max_workers", 1, 256)
        pending = max_workers * 2 if max_pending is None else max_pending
        integer(pending, "max_pending", 1, 4096)

        def invoke(item):
            self.check_cancelled()
            result = fn(item)
            self.check_cancelled()
            return result

        if self._runtime is not None:
            yield from self._runtime.map(
                invoke,
                items,
                max_workers,
                pending,
                self.workload,
                self.resources,
                f"{self.attempt_id}:{self.step_id}",
            )
            return

        pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix=self.step_id)
        failed = False
        source, queued = iter(items), deque()
        try:
            for _ in range(pending):
                try:
                    queued.append(pool.submit(invoke, next(source)))
                except StopIteration:
                    break
            while queued:
                value = queued.popleft().result()
                self.check_cancelled()
                yield value
                try:
                    queued.append(pool.submit(invoke, next(source)))
                except StopIteration:
                    pass
        except BaseException as exc:
            failed = not isinstance(exc, GeneratorExit)
            raise
        finally:
            # Closing early is successful only after in-flight calls stop writing.
            # Failure/cancellation remains nonblocking so the supervisor can force-stop.
            for future in queued:
                future.cancel()
            pool.shutdown(wait=not failed, cancel_futures=True)


def resolve_symbol(reference):
    module, name = reference.split(":")
    fn = getattr(importlib.import_module(module), name)
    if not callable(fn):
        raise PermanentError(f"{reference} is not callable")
    # Classes create an instance per task/step, never shared between task processes.
    return fn() if inspect.isclass(fn) else fn


def run_dag(assignment, workspace, data_root, allow_gil=None, runtime=None):
    import resource

    before = resource.getrusage(resource.RUSAGE_SELF)
    owned = runtime is None
    runtime = runtime or RunnerRuntime()
    # Canonical operator assignments always carry scheduling. A missing field
    # is the legacy wire contract, including tasks issued before this upgrade.
    spec = TaskSpec.parse({"scheduling": "task", **assignment["spec"]})
    cancelled = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: cancelled.set())
    signal.signal(signal.SIGINT, lambda *_: cancelled.set())
    source = under_root(spec.input_path, data_root)
    if not source.is_file():
        raise PermanentError("input file is missing")
    actual_hash = file_hash(source)
    if spec.input_sha256 and actual_hash != spec.input_sha256:
        raise PermanentError("input file changed since submission")
    output = under_root(
        Path(data_root) / "outputs" / assignment["task_id"] / assignment["attempt_id"], data_root
    )
    output.mkdir(parents=True, exist_ok=False)
    runtime.budget.begin_attempt(runtime.owner)
    if allow_gil is None:
        allow_gil = runtime_capabilities()["gil_enabled"]
    runtime_info = check_runtime(allow_gil)
    runtime_info["runner"] = {
        "pid": os.getpid(),
        "generation": runtime.owner,
        "tasks_before": runtime.completed_tasks,
        "dag_workers": runtime.dag_workers,
        "map_workers": runtime.map_workers,
        "io_workers": runtime.io_workers,
        "io_map_workers": runtime.io_map_workers,
    }
    progress = Progress(
        Path(workspace) / "progress.json",
        spec.steps,
        runner=runtime_info["runner"],
        scheduler=runtime.budget.snapshot,
    )
    results, running, waiting = {}, {}, {}
    by_id = {step["id"]: step for step in spec.steps}
    dependents = {sid: [] for sid in by_id}
    remaining = {step["id"]: len(step.get("depends_on", [])) for step in spec.steps}
    for step in spec.steps:
        for dependency in step.get("depends_on", []):
            dependents[dependency].append(step["id"])
    ready_steps = {sid: by_id[sid] for sid, count in remaining.items() if count == 0}
    new_requests = list(ready_steps.values())
    active_counts = {"cpu": 0, "io": 0}
    limits = {"cpu": runtime.dag_workers, "io": runtime.io_workers}
    if spec.scheduling == "task":
        limits["cpu"] = min(spec.dag_workers, runtime.dag_workers)
    task_key = f"{assignment['attempt_id']}:task"

    def waiting_for(step, reasons):
        sid = step["id"]
        transition = {}
        if sid not in waiting:
            waiting[sid] = time.monotonic()
            transition["state"] = "WAITING_RESOURCES"
        progress.update(
            sid,
            **transition,
            wait_reasons=reasons,
            resource_wait_seconds=max(0, time.monotonic() - waiting[sid]),
        )
        return bool(transition)

    def ready(step):
        sid = step["id"]
        progress.update(
            sid,
            resource_wait_seconds=max(0, time.monotonic() - waiting.pop(sid, time.monotonic())),
            message="",
            wait_reasons=[],
        )

    def execute(step, inputs):
        sid = step["id"]
        context = Context(
            assignment["task_id"],
            assignment["attempt_id"],
            sid,
            source,
            output,
            copy.deepcopy({**spec.parameters, **step.get("parameters", {})}),
            cancelled,
            progress,
            runtime,
            step["callable"],
            step.get("workload", "cpu"),
            step.get("resources"),
            actual_hash,
        )
        context.check_cancelled()
        progress.update(sid, state="RUNNING")
        try:
            # Operators must treat dependency results as read-only.
            # Import/construct only after admission: large model initialization
            # belongs to the operator's memory reservation too.
            fn = resolve_symbol(step["callable"])
            check_runtime(allow_gil)
            value = fn(context, MappingProxyType(inputs))
            if inspect.isawaitable(value):
                value = asyncio.run(value)
            check_runtime(allow_gil)
            context.check_cancelled()
            encoded = canonical(value)
            if len(encoded) > 262144:
                raise PermanentError("step result too large; return a file reference instead")
            if not runtime.maps_idle(f"{assignment['attempt_id']}:{sid}"):
                raise PermanentError("operator left unfinished context.map or submit_item work")
            progress.update(sid, state="SUCCEEDED")
            return value
        except Exception as exc:
            progress.update(
                sid, state="CANCELLED" if cancelled.is_set() else "FAILED", error=str(exc)[:4000]
            )
            raise

    try:
        if spec.scheduling == "task":
            while not runtime.budget.acquire(
                runtime.owner,
                task_key,
                "cpu",
                {
                    "cpu": spec.cpu,
                    "memory_mb": spec.memory_mb,
                },
            ):
                for step in spec.steps:
                    if not step.get("depends_on"):
                        waiting_for(step, ["legacy_task_resources"])
                progress.update(force=True)
                runtime.budget.wait()
                if cancelled.is_set():
                    raise Cancelled("task cancellation requested")
        while len(results) < len(spec.steps):
            if cancelled.is_set():
                raise Cancelled("task cancellation requested")
            grants = set()
            reasons = {}
            if spec.scheduling == "operator" and ready_steps:
                admission = runtime.budget.admit(
                    runtime.owner,
                    [
                        (f"{assignment['attempt_id']}:{s['id']}", s["workload"], s["resources"])
                        for s in new_requests
                    ],
                )
                grants, reasons = admission["granted"], admission["waiting"]
            new_requests.clear()
            wait_changed = False
            for step in list(ready_steps.values()):
                deps = step.get("depends_on", [])
                kind = step.get("workload", "cpu")
                key = f"{assignment['attempt_id']}:{step['id']}"
                if active_counts[kind] >= limits[kind]:
                    wait_changed = (
                        waiting_for(step, reasons.get(key) or [kind + "_pool"]) or wait_changed
                    )
                    continue
                if spec.scheduling == "operator" and key not in grants:
                    wait_changed = waiting_for(step, reasons.get(key, [])) or wait_changed
                    continue
                ready(step)
                pool = runtime.io if kind == "io" else runtime.dag
                future = pool.submit(execute, step, {d: results[d] for d in deps})
                future.add_done_callback(lambda _: runtime.budget.wake())
                running[future] = step
                active_counts[kind] += 1
                ready_steps.pop(step["id"])
            if wait_changed:
                progress.update(force=True)
            if not running:
                runtime.budget.wait()
                progress.update()
                continue
            done, _ = wait(running, timeout=0, return_when=FIRST_COMPLETED)
            if not done:
                runtime.budget.wait()
                done, _ = wait(running, timeout=0, return_when=FIRST_COMPLETED)
            released = []
            for future in done:
                step = running.pop(future)
                results[step["id"]] = future.result()
                active_counts[step.get("workload", "cpu")] -= 1
                if spec.scheduling == "operator":
                    released.append(f"{assignment['attempt_id']}:{step['id']}")
                for sid in dependents[step["id"]]:
                    remaining[sid] -= 1
                    if remaining[sid] == 0:
                        ready_steps[sid] = by_id[sid]
                        new_requests.append(by_id[sid])
            if released:
                runtime.budget.release_many(runtime.owner, released)
            progress.update()
        if not runtime.idle():
            raise PermanentError("operator left unfinished context.map or submit_item work")
        if file_hash(source) != actual_hash:
            raise PermanentError("input file changed during execution")
        manifest = []
        for path in sorted(output.rglob("*")):
            if path.is_symlink():
                raise PermanentError("output symlinks are not supported")
            if path.is_file():
                manifest.append(
                    {
                        "path": str(path.relative_to(output)),
                        "bytes": path.stat().st_size,
                        "sha256": file_hash(path),
                    }
                )
        # A failed/cancelled runner deliberately keeps its reservations until the
        # supervisor kills its whole group. Success is safe to release and reuse.
        if spec.scheduling == "task":
            runtime.budget.release(runtime.owner, task_key)
        runtime_info["scheduling"] = spec.scheduling
        runtime_info["peak_resources"] = runtime.budget.attempt_peak(runtime.owner)
        runtime_info["scheduler"] = runtime.budget.snapshot()
        runtime_info.update(check_runtime(allow_gil))
        progress.finish("SUCCEEDED")
        usage = resource.getrusage(resource.RUSAGE_SELF)
        return {
            "steps": results,
            "output_dir": str(output),
            "files": manifest,
            "input_sha256": actual_hash,
            "runtime": runtime_info,
            "usage": {
                "cpu_seconds": usage.ru_utime + usage.ru_stime - before.ru_utime - before.ru_stime,
                "peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
                "rss_scope": "runner_lifetime",
            },
        }
    except BaseException as exc:
        progress.finish("CANCELLED" if isinstance(exc, Cancelled) else "FAILED")
        raise
    finally:
        cancelled.set()
        if owned:
            runtime.close()


def child_main(assignment_path, workspace, data_root, allow_gil=None, runtime=None):
    assignment = json.loads(Path(assignment_path).read_text())
    try:
        result = run_dag(assignment, workspace, data_root, allow_gil, runtime)
        payload = {"state": "SUCCEEDED", "result": result, "error": None, "retryable": False}
        if len(canonical(payload)) > 900_000:
            raise PermanentError("combined result too large; return fewer file references")
    except Cancelled as exc:
        payload = {"state": "CANCELLED", "error": str(exc), "retryable": False}
    except Exception as exc:
        traceback.print_exc()
        payload = {
            "state": "FAILED",
            "error": f"{type(exc).__name__}: {exc}"[:8000],
            "retryable": not isinstance(
                exc, (PermanentError, Invalid, ImportError, AttributeError)
            ),
        }
    atomic_json(Path(workspace) / "result.json", payload)
    return payload


def sleep_cooperatively(context, seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        context.check_cancelled()
        time.sleep(min(0.05, max(0, end - time.monotonic())))
