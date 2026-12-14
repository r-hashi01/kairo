"""A worker: pulls tasks from the runtime and runs a handler for each."""

from __future__ import annotations

import logging
import os
import socket
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

from .protocol import (
    CAPABILITY_ASYNC_ACTION_CALLBACK,
    CAPABILITY_GRACEFUL_DRAIN,
    Cancel,
    Chunk,
    Credit,
    Hello,
    MsgType,
    ProtocolError,
    Result,
    read_frame,
    write_frame,
)

logger = logging.getLogger(__name__)


@dataclass
class Task:
    """A task as the runtime sends it (task/task.go)."""

    run_id: str = ""
    step_id: str = ""
    act: int = 0
    attempt: int = 0
    idempotency_key: str = ""
    action: str = ""
    destination: str = ""
    tenant: str = ""
    effect: str = ""
    input: Any = None
    params: Any = None
    seq: int = 0
    depth: int = 0
    callback: dict[str, Any] | None = None
    extra: dict[str, Any] = field(default_factory=dict)
    # The embedded runtime's, not kairod's: the generation of the run the
    # step is of (ADR 0097); its outcome applies to that run only.
    generation: str = ""

    @classmethod
    def from_body(cls, b: dict[str, Any]) -> Task:
        known = {f for f in cls.__dataclass_fields__ if f not in ("extra", "generation")}
        t = cls(**{k: v for k, v in b.items() if k in known})
        t.extra = {k: v for k, v in b.items() if k not in known}
        return t

    @property
    def node_id(self) -> str:
        """The plan node of the step: its step id without the iteration path."""
        return self.step_id.split("[", 1)[0]


class Flag(threading.Event):
    """A threading.Event that also tells hooks when it is set: a step
    waiting for a slot on the event loop stops then (ADR 0059)."""

    def __init__(self) -> None:
        super().__init__()
        self._hooks: list[Callable[[], None]] = []
        self._hlock = threading.Lock()

    def set(self) -> None:
        super().set()
        with self._hlock:
            hooks, self._hooks = self._hooks, []
        for h in hooks:
            try:
                h()
            except Exception:
                logger.exception("a hook of a cancelled flag failed")

    def on_set(self, hook: Callable[[], None]) -> Callable[[], None]:
        """Calls hook once when the flag is set (now, if it is); returns how to stop."""
        with self._hlock:
            if not self.is_set():
                self._hooks.append(hook)

                def off() -> None:
                    with self._hlock:
                        if hook in self._hooks:
                            self._hooks.remove(hook)

                return off
        hook()
        return lambda: None


class TaskContext:
    """What a handler gets besides the task: whether the step was abandoned
    (timeout, run cancelled; ADR 0026) and a way to stream output."""

    def __init__(self, emit: Callable[[bytes], None]) -> None:
        self.cancelled = Flag()
        self._emit = emit
        self._weight = 0

    def emit(self, data: bytes | str) -> None:
        self._emit(data.encode() if isinstance(data, str) else data)

    def set_weight(self, weight: int) -> None:
        """Reports this attempt's non-negative admission weight (ADR 0077)."""
        if not isinstance(weight, int) or isinstance(weight, bool) or weight < 0:
            raise ValueError("step weight must be a non-negative integer")
        self._weight = weight


Handler = Callable[[Task, TaskContext], Result]


class DrainUnsupportedError(RuntimeError):
    """The connected kairod did not negotiate graceful worker Drain."""


CAPABILITY_NEGOTIATION_TIMEOUT = 1.0


# What one IO task is assumed to hold in memory (a thread, its buffers).
IO_TASK_BYTES = 2 << 20


def _memory_limit() -> int:
    """The memory the process may use: its cgroup's limit, else the machine's."""
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            with open(path) as f:
                v = f.read().strip()
            if v.isdigit() and int(v) < 1 << 60:
                return int(v)
        except OSError:
            pass
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError, AttributeError):
        return 4 << 30


def default_concurrency(resource: str = "io") -> int:
    """How many tasks a worker takes at once when not told (kairo ADR
    0039): CPU tasks one per CPU; IO tasks (waiting for the outside) as many
    as half the open file limit and a quarter of the memory allow."""
    cpus = os.cpu_count() or 1
    if resource == "cpu":
        return cpus
    try:
        import resource as rlimit

        soft, _ = rlimit.getrlimit(rlimit.RLIMIT_NOFILE)
        if soft == rlimit.RLIM_INFINITY:
            soft = 1 << 16
    except (ImportError, ValueError, OSError):
        soft = 1024
    by_files = max(soft // 2, 1)
    by_memory = max(_memory_limit() // 4 // IO_TASK_BYTES, 1)
    return max(min(by_files, by_memory), cpus)


class Worker:
    """Serves actions with handler, concurrency tasks at a time.

    ``run`` connects (a UNIX socket path, or (host, port)), says hello and
    serves until the connection closes or ``stop`` is called. The handler
    must return a Result, also when cancelled: that releases the task's
    concurrency slot and credit at the runtime.
    """

    def __init__(
        self,
        name: str,
        actions: list[str],
        handler: Handler,
        concurrency: int | None = None,
        *,
        token: str = "",
        resource: str = "io",
        callback_actions: list[str] | None = None,
    ) -> None:
        self.name = name
        self.token = token
        if not concurrency:
            concurrency = default_concurrency(resource)
        self.actions = actions
        self.callback_actions = callback_actions or []
        self.handler = handler
        self.concurrency = max(concurrency, 1)
        self._wlock = threading.Lock()
        self._sock: socket.socket | None = None
        self._writer: Any | None = None
        self._cancels: dict[int, TaskContext] = {}
        self._clock = threading.Lock()
        self._state = threading.Condition()
        self._draining = False
        self._drain_ack = False
        self._negotiated = False
        self._drain_cap = False
        self._inflight = 0
        self._pending_acks = 0
        self._failed: Exception | None = None

    def _send(self, w: Any, t: MsgType, body: dict[str, Any]) -> None:
        with self._wlock:
            write_frame(w, t, body)
            w.flush()

    def _fail_session(self, error: Exception) -> None:
        with self._state:
            if self._failed is None:
                self._failed = error
            self._state.notify_all()
        sock = self._sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def run(self, addr: str | tuple[str, int]) -> None:
        if isinstance(addr, str):
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        else:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect(addr)
        self._sock = sock
        try:
            self._run_on(sock.makefile("rb"), sock.makefile("wb"))
        finally:
            sock.close()

    def _run_on(self, r: Any, w: Any) -> None:
        with self._state:
            self._writer = w
            self._failed = None
            self._negotiated = False
            self._drain_cap = False
        capabilities = [CAPABILITY_GRACEFUL_DRAIN]
        if self.callback_actions:
            capabilities.append(CAPABILITY_ASYNC_ACTION_CALLBACK)
        self._send(
            w,
            MsgType.HELLO,
            Hello(
                self.name,
                self.actions,
                self.concurrency,
                self.token,
                capabilities,
                self.callback_actions,
            ).body(),
        )
        with ThreadPoolExecutor(max_workers=self.concurrency, thread_name_prefix=self.name) as pool:
            try:
                while True:
                    try:
                        typ, body = read_frame(r)
                    except (EOFError, OSError):
                        break
                    except Exception as e:
                        self._fail_session(e)
                        break
                    if typ != MsgType.HELLO:
                        with self._state:
                            if not self._negotiated:
                                self._negotiated = True
                                self._state.notify_all()
                    if typ == MsgType.HELLO:
                        if not isinstance(body, dict):
                            self._fail_session(ProtocolError("Hello body is not an object"))
                            break
                        capabilities = body.get("capabilities", [])
                        if not isinstance(capabilities, list) or not all(
                            isinstance(capability, str) for capability in capabilities
                        ):
                            self._fail_session(ProtocolError("Hello capabilities is not a string list"))
                            break
                        with self._state:
                            self._negotiated = True
                            self._drain_cap = CAPABILITY_GRACEFUL_DRAIN in capabilities
                            self._state.notify_all()
                    elif typ == MsgType.TASK:
                        if (
                            not isinstance(body, dict)
                            or not isinstance(body.get("seq"), int)
                            or isinstance(body.get("seq"), bool)
                            or body["seq"] <= 0
                        ):
                            self._fail_session(ProtocolError("Task body has no valid sequence"))
                            break
                        task = Task.from_body(body)
                        ctx = TaskContext(lambda d, s=task.seq: self._send(w, MsgType.CHUNK, Chunk(s, d).body()))
                        with self._clock:
                            self._cancels[task.seq] = ctx
                        with self._state:
                            self._inflight += 1
                            self._state.notify_all()
                        pool.submit(self._serve, w, task, ctx)
                    elif typ == MsgType.CANCEL:
                        if (
                            not isinstance(body, dict)
                            or not isinstance(body.get("seq"), int)
                            or isinstance(body.get("seq"), bool)
                            or body["seq"] <= 0
                        ):
                            self._fail_session(ProtocolError("Cancel body has no valid sequence"))
                            break
                        c = Cancel(body["seq"])
                        with self._clock:
                            ctx = self._cancels.get(c.seq)
                        if ctx is not None:
                            ctx.cancelled.set()
                    elif typ == MsgType.CREDIT:
                        if (
                            not isinstance(body, dict)
                            or not isinstance(body.get("n"), int)
                            or isinstance(body.get("n"), bool)
                        ):
                            self._fail_session(ProtocolError("Credit body has no valid count"))
                            break
                        with self._state:
                            n = body["n"]
                            if self._draining and n == 0:
                                self._drain_ack = True
                            elif self._draining and n > 0:
                                self._pending_acks = max(self._pending_acks - n, 0)
                            self._state.notify_all()
                    # Unknown types are skipped.
            finally:
                with self._clock:
                    for ctx in self._cancels.values():
                        ctx.cancelled.set()
                with self._state:
                    if self._failed is None and self._draining and not (self._drain_ack and self._inflight == 0 and self._pending_acks == 0):
                        self._failed = ConnectionError("worker connection closed while draining")
                    self._writer = None
                    self._state.notify_all()

    def _serve(self, w: Any, task: Task, ctx: TaskContext) -> None:
        try:
            res = self.handler(task, ctx)
        except Exception as e:  # a handler bug must not lose the task's slot
            logger.exception("task %s failed", task.step_id)
            res = Result(error=f"{type(e).__name__}: {e}", error_type=type(e).__name__, retryable=False)
        if not res.weight and ctx._weight:
            res.weight = ctx._weight
        res.seq = task.seq
        with self._clock:
            self._cancels.pop(task.seq, None)
        with self._wlock:
            with self._state:
                needs_ack = self._draining
                if needs_ack:
                    self._pending_acks += 1
            try:
                write_frame(w, MsgType.RESULT, res.body())
                w.flush()
            except Exception as e:
                with self._state:
                    if needs_ack:
                        self._pending_acks -= 1
                self._fail_session(e)
            finally:
                with self._state:
                    self._inflight -= 1
                    self._state.notify_all()

    def drain(self) -> None:
        """Stops new delivery and waits for accepted results (ADR 0073).

        Raises DrainUnsupportedError when kairod did not negotiate this
        capability (ADR 0075).
        """
        deadline = time.monotonic() + CAPABILITY_NEGOTIATION_TIMEOUT
        with self._state:
            while self._writer is not None and not self._negotiated:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._state.wait(remaining)
        with self._wlock:
            with self._state:
                w = self._writer
                if w is None:
                    raise ConnectionError("worker is not connected")
                if not self._drain_cap:
                    raise DrainUnsupportedError("kairod does not support graceful worker drain")
                if not self._draining:
                    self._draining = True
                    write_frame(w, MsgType.CREDIT, Credit(-1).body())
                    w.flush()
                    self._state.notify_all()
        with self._state:
            while True:
                if self._failed is not None:
                    raise self._failed
                if self._drain_ack and self._inflight == 0 and self._pending_acks == 0:
                    return
                self._state.wait()

    @property
    def inflight(self) -> int:
        with self._state:
            return self._inflight

    def stop(self) -> None:
        if self._sock is not None:
            try:
                self._sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
