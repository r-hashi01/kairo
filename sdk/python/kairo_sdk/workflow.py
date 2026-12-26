"""Workflows written as code (ADR 0049).

A workflow is an ``async`` function that runs in this process; each call it
makes (an action, a wait, a clock read) is a run of its own in kairo, whose
id comes from the call: running the function again with the same workflow
id returns the calls that finished, and runs nothing twice.

The calls run on kairod (HttpBackend, the default) or on the runtime
embedded in this process with a database (EmbeddedBackend, ADR 0051).
With either backend, mode="suspend" serves hosts that do not stay up
(serverless): a workflow goes as far as it can now, and tick() and signal()
drive it on.

The process that drives a workflow holds a lease on it (ADR 0059, 0069):
if the process stops, another one that has the workflow takes it up once
the lease expires. The same behaviour as the TypeScript and Go SDKs
(sdk/ts/src/workflow.ts, sdk/go).
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import datetime
import decimal
import hashlib
import hmac
import inspect
import json
import logging
import math
import random
import re
import time
import urllib.parse
import uuid
import warnings
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from typing import Any

from .backend import Backend, HttpBackend
from .callrule import CALL_ID_RULE, CALL_ID_RULE_KEY, CallIdRuleError, check_call_id_rule
from .client import KairoError, finished
from .divergence import QUIET_TURNS, DivergedError, Divergence
from .embedded import DONE, EffectWeakenedError, Embedded, ParentGenerationNeeded, externally_attached, info as run_info, new_token
from .http import SignatureError, check_url, normalize_max_body, post, sign, verify
from .identity import (
    REQUEST_WORKFLOW,
    Drive,
    ReachMark,
    Request,
    RequestMismatchError,
    RequestRefusedError,
    RequestUnverifiableError,
    ResultLostError,
    ResumeExpiredError,
    call_request,
    json_once,
    new_request,
    verify_request,
)
from .metrics import (
    DRAIN,
    DRAIN_DURATION,
    DRAIN_STARTING_DRIVES,
    DRAIN_STARTING_TASKS,
    Metric,
    MetricEmitter,
    MetricSink,
)
from .observe import LOGGER, RUN_STUCK, STEP_FINISHED, STEP_STARTED, Observation, Observer, observe, step_status
from .progress import RunProgress, progress_run
from .protocol import Result
from .store import (
    ChildrenUnsettledError,
    LeaseRow,
    ParentUnavailableError,
    SharedRateRequest,
    SharedRateSettlement,
    StaleRunError,
    WorkflowRetryError,
    is_workflow_retry,
)
from .worker import Task, TaskContext

PLAN_CALL = "kairo.call/"
PLAN_WAIT = "kairo.wait/"
PLAN_WORKFLOW = "kairo.workflow"
NOW, RANDOM, SLEEP = "kairo.now", "kairo.random", "kairo.sleep"
BUILTIN = (NOW, RANDOM, SLEEP)


def _lost_workflow_result(id: str, why: str) -> ResultLostError:
    """The result of workflow id itself is lost."""
    err = ResultLostError(f"workflow {id}: its own result is lost: {why}", id)
    err._why = why  # type: ignore[attr-defined]  # told again as a child's (_run_child_as)
    return err


def _lost_call_result(run_id: str, workflow: str, what: str, why: str) -> ResultLostError:
    """The result of call run_id (what: "call", "wait" or "child workflow")
    of workflow is lost: the workflow is not failed for it, and the call is
    not made again."""
    return ResultLostError(
        f"{what} {run_id} of workflow {workflow}: its result is lost: {why}; "
        "the workflow is not failed for it and the call is not made again (it may have taken effect)",
        run_id,
        workflow,
    )


CODE_RUN_ABANDONED = "run_abandoned"
"""kairod's error_code of a run an operator abandoned (ADR 0094)."""


class RunAbandonedError(Exception):
    """An operator abandoned the run because kairod could not restore its
    state (ADR 0094). It is neither a ResultLostError nor an ordinary
    failure, though kairod reports it trimmed and failed: real steps it had
    started may or may not have taken effect, and must be checked in the
    systems they act on. Nothing retries it. A call raises it as a
    CallError too, a child workflow as a WorkflowError too."""


class Cancelled(Exception):
    """The workflow was cancelled. A workflow function that ends with an
    exception that is, or whose __cause__ chain reaches, a Cancelled (a
    cancelled call, wait or child workflow it did not catch) ends
    cancelled, not failed (ADR 0089)."""


class RunSettledError(Exception):
    """Cancel did not change the workflow because it completed or failed."""


class Suspended(Exception):
    """The workflow waits (a timer, a signal): tick() or signal() drives it on."""


class _SuspendedMismatch(Suspended, RequestMismatchError):
    """Suspend mode: the drive stopped at a call or a child workflow made for
    another request (ADR 0099). Both a Suspended and the
    RequestMismatchError it stopped for (its run_id and differs)."""

    def __init__(self, cause: RequestMismatchError) -> None:
        RequestMismatchError.__init__(self, cause.run_id, cause.differs)


class _SuspendedUnverifiable(Suspended, RequestUnverifiableError):
    """Suspend mode: the drive stopped at a call or a child workflow whose
    request cannot be checked (ADR 0099). Both a Suspended and the
    RequestUnverifiableError it stopped for."""

    def __init__(self, cause: RequestUnverifiableError) -> None:
        RequestUnverifiableError.__init__(self, cause.run_id, cause.reason)


class _SuspendedCallIdRule(Suspended, CallIdRuleError):
    """Suspend mode: the drive stopped at a workflow (it, or a child workflow
    it reached) of a call-id rule version this SDK does not know (ADR 0101).
    Both a Suspended and the CallIdRuleError it stopped for."""

    def __init__(self, cause: CallIdRuleError) -> None:
        CallIdRuleError.__init__(self, cause.run_id, cause.kind, cause.reason)


class _SuspendedResultLost(Suspended, ResultLostError):
    """Suspend mode: the drive stopped at a call whose result is lost. Both a
    Suspended and the ResultLostError it stopped for."""

    def __init__(self, cause: ResultLostError) -> None:
        ResultLostError.__init__(self, str(cause), cause.run_id, cause.workflow)


class _SuspendedResumeExpired(Suspended, ResumeExpiredError):
    """Suspend mode: the drive stopped as the workflow, or a child workflow
    it reached, is past kairod's retention (ADR 0105). Both a Suspended and
    the ResumeExpiredError it stopped for."""

    def __init__(self, cause: ResumeExpiredError) -> None:
        ResumeExpiredError.__init__(self, cause.workflow or "", cause._why)


def _resume_expired_of(e: BaseException | None) -> ResumeExpiredError | None:
    """The ResumeExpiredError e is, or was raised from (None: none)."""
    while e is not None:
        if isinstance(e, ResumeExpiredError):
            return ResumeExpiredError(e.workflow or "", e._why)
        e = e.__cause__
    return None


def _drive_stop_of(e: BaseException | None) -> Exception | None:
    """What stopped a drive for good, in e or its causes: a refused request
    (ADR 0099), a call-id rule version this SDK does not know (ADR 0101), or
    a call's lost result. None: none of them."""
    seen: set[int] = set()
    while e is not None and id(e) not in seen:
        if isinstance(e, (RequestRefusedError, CallIdRuleError)) or (isinstance(e, ResultLostError) and e.of_call):
            return e  # type: ignore[return-value]
        seen.add(id(e))
        e = e.__cause__ or e.__context__
    return None


def _stops_drive(e: BaseException | None) -> bool:
    """Whether e, or one of its causes, stopped a drive for good: what
    _drive_stop_of finds, or a replay that left its record (ADR 0084). Over
    kairod such a drive is released not to be claimed again until something
    happens to the workflow (a call or child settles, a signal, a submission
    of its id): claimed again at once, it would only stop again (ADR 0063,
    decision 4; ADR 0084, decision 3)."""
    if _drive_stop_of(e) is not None:
        return True
    seen: set[int] = set()
    while e is not None and id(e) not in seen:
        if isinstance(e, DivergedError):
            return True
        seen.add(id(e))
        e = e.__cause__ or e.__context__
    return False


def _suspended_for(cause: Exception) -> Suspended:
    """The Suspended of a drive that stopped for cause (what _drive_stop_of
    finds): the caller can tell both that it stopped and why."""
    if isinstance(cause, RequestMismatchError):
        return _SuspendedMismatch(cause)
    if isinstance(cause, CallIdRuleError):
        return _SuspendedCallIdRule(cause)
    if isinstance(cause, ResumeExpiredError):  # a ResultLostError too
        return _SuspendedResumeExpired(cause)
    if isinstance(cause, ResultLostError):
        return _SuspendedResultLost(cause)
    assert isinstance(cause, RequestUnverifiableError)
    return _SuspendedUnverifiable(cause)


def _of_kairod_gen(id: str, info: dict[str, Any], gen: str) -> None:
    """On kairod: ResultLostError unless info is of the run of id of
    generation gen ("": any), the run kairod made or checked the request
    with (ADR 0103, decision 2): another run of the id, made once that one
    finished and its id was free again, is not it."""
    if gen and (info.get("generation") or "") != gen:
        raise _lost_workflow_result(id, "the run the request was made or checked with finished, and another run of its id was made since")


def _lost_run(id: str, e: StaleRunError) -> ResultLostError:
    """The run a request made or was checked with (the run run() went on
    with) is no longer the run of its id: it finished, and its tree was
    removed. Its result is lost: no other run's is returned for it (ADR
    0099)."""
    err = _lost_workflow_result(id, "the run finished, but its result is no longer kept")
    err.__cause__ = e
    return err


class StoppedError(Exception):
    """The caller stopped waiting (its task was cancelled, or it timed out),
    or the process is closing. The workflow is not cancelled: it goes on
    (ADR 0059)."""


class NotWaitingError(Exception):
    """send_signal(only_if_waiting=True) found no current wait (ADR 0064)."""


class TimedOutError(Exception):
    """A wait's timeout came before its signal (wait_for's timeout, ADR 0059)."""


@dataclass(frozen=True)
class ReplayCall:
    """One call reached while evaluating a workflow from saved records.
    status is the record's, or why the replay stopped at it: "missing",
    "trimmed", or (ADR 0099) "mismatch" (it was made for another request)
    and "unverifiable" (its request cannot be checked). The workflow
    replayed is the boundary, of kind "workflow", when its call-id rule
    version is unknown here (ADR 0101): status is the CallIdRuleError's
    kind, and nothing of it is evaluated."""

    run_id: str
    kind: str  # "call", "wait", or "workflow"
    name: str
    status: str
    input: Any
    output: Any = None
    error: str = ""


@dataclass(frozen=True)
class ReplayResult:
    """A read-only diagnostic evaluation; run is the authoritative durable root."""

    run: dict[str, Any]
    calls: list[ReplayCall]
    outcome: str  # "completed", "failed", or "boundary"
    output: Any = None
    error: BaseException | None = None
    boundary: ReplayCall | None = None


class ReplayBoundaryError(RuntimeError):
    """The replay reached a call that has no saved terminal result. cause, if
    set (also its __cause__), is why: a RequestMismatchError or a
    RequestUnverifiableError (ADR 0099)."""

    def __init__(self, call: ReplayCall, cause: RequestRefusedError | None = None) -> None:
        msg = f"record-only replay stopped at {call.run_id} ({call.kind}: {call.status})"
        super().__init__(f"{msg}: {cause}" if cause is not None else msg)
        self.call = call
        self.cause = cause
        self.__cause__ = cause


@dataclass(frozen=True)
class SignalReceipt:
    """The wait that atomically accepted a signal (ADR 0064)."""

    run_id: str
    index: int  # zero-based occurrence of wait_for with this signal name
    early: bool  # this send made the wait before the workflow reached it


class RetryableError(Exception):
    """Raised by an action's handler: a failure that may be retried (it did
    not take effect)."""


class RetryAfterError(RetryableError):
    """A definite retryable refusal that asks the destination to wait."""

    def __init__(self, message: str, retry_after: float) -> None:
        super().__init__(message)
        self.retry_after = max(0.0, retry_after)


@dataclass(frozen=True)
class DestinationLimits:
    concurrency: int | None = None
    requests_per_minute: float | None = None
    weight_per_minute: float | None = None
    shared: bool = False


class UnknownOutcomeError(Exception):
    """Raised by an action's handler: its outcome is unknown (it may have
    taken effect). Never taken for success (invariant 5): a real step stops
    for review, an unprotected one is retried."""


class CallError(RuntimeError):
    """A call that did not complete: it failed (its action's failure, after
    its retries) or was cancelled (then it is a Cancelled too).

    run_id: the call's run. action: the action called ("" for a wait).
    status: "failed" or "cancelled". message: the failure as recorded."""

    def __init__(self, run_id: str, action: str, status: str, message: str = "", code: str = "") -> None:
        what = f"{run_id} ({action})" if action else run_id
        super().__init__(f"call {what} {status}: {message}" if message else f"call {what} {status}")
        self.run_id = run_id
        self.action = action
        self.status = status
        self.message = message
        # kairod's error_code: CODE_RUN_ABANDONED for an abandoned run.
        self.code = code


class _CancelledCall(CallError, Cancelled):
    """A call that was cancelled: caught as CallError or as Cancelled."""


class _AbandonedCall(CallError, RunAbandonedError):
    """A call whose run was abandoned: caught as CallError or as
    RunAbandonedError."""


def _caused_by_cancellation(e: BaseException | None) -> bool:
    """Whether a function ended with a cancellation it did not catch: what
    it raised, or its __cause__ chain, is a Cancelled (ADR 0089)."""
    for _ in range(64):
        if e is None:
            return False
        if isinstance(e, Cancelled):
            return True
        e = e.__cause__
    return False


def _call_error(run_id: str, plan: str, status: str, message: str = "", code: str = "") -> CallError:
    # The action a call's plan calls ("" for a wait).
    action = plan[len(PLAN_CALL) :] if plan.startswith(PLAN_CALL) else ""
    if code == CODE_RUN_ABANDONED:
        return _AbandonedCall(run_id, action, status, message, code)
    if status == "cancelled":
        return _CancelledCall(run_id, action, status, message)
    return CallError(run_id, action, status, message)


class WorkflowError(RuntimeError):
    """A workflow that failed: its function raised (__cause__: what it
    raised, when it failed in this process). message: what is recorded."""

    def __init__(self, id: str, message: str) -> None:
        super().__init__(f"workflow {id} failed: {message}")
        self.id = id
        self.message = message


class _AbandonedWorkflow(WorkflowError, RunAbandonedError):
    """A child workflow whose run was abandoned: caught as WorkflowError or
    as RunAbandonedError."""


def _abandoned(info: dict[str, Any]) -> bool:
    return info.get("error_code") == CODE_RUN_ABANDONED


def _now_ms() -> int:
    return int(time.time() * 1000)


def _failure(e: BaseException) -> Result:
    """The result of a handler that raised."""
    error = f"{type(e).__name__}: {e}"
    if isinstance(e, UnknownOutcomeError):
        return Result(error=error, unknown=True, retryable=True, error_type=type(e).__name__)
    retry_after = round(e.retry_after * 1000) if isinstance(e, RetryAfterError) else 0
    return Result(error=error, retryable=isinstance(e, RetryableError), retry_after_ms=retry_after,
                  rate_limited=retry_after > 0, error_type=type(e).__name__)


def _to_wire(r: Result) -> tuple[dict[str, Any], bool]:
    """A result as an action over HTTP(S) answers it (ADR 0052), and whether
    it is unknown: an unknown outcome has no 200 body."""
    usage = {"weight": r.weight} if r.weight else {}
    if r.unknown:
        return {"error": r.error, **usage, **({"error_type": r.error_type} if r.error_type else {})}, True
    if r.error:
        w: dict[str, Any] = {"error": r.error}
        if r.retryable:
            w["retryable"] = True
        if r.retryable and r.retry_after_ms > 0:
            w["retry_after_ms"] = r.retry_after_ms
        w.update(usage)
        if r.error_type:
            w["error_type"] = r.error_type
        return w, False
    return {"output": r.output, **usage}, False


class _NotHere(KairoError):
    """A workflow run whose version this process does not have (another
    process's to drive, ADR 0060)."""

    def __init__(self, name: str, version: str) -> None:
        super().__init__(404, f"workflow {name} version {json.dumps(version)} is not registered here")


class _WorkflowDef:
    """A workflow's versions (ADR 0060): the current one starts new runs; the
    others only finish the runs they started."""

    def __init__(self) -> None:
        self.versions: dict[str, Callable[..., Awaitable[Any]]] = {}
        self.current = ""
        self.currents = 0


def _workflow_input(name: str, version: str, input: Any, external_parent: bool = False) -> dict[str, Any]:
    """A workflow run's input (its start record): the workflow, its version
    (when it has one), the input it was given, and the call-id rule version
    it runs with to its end (ADR 0101): every run starts with CALL_ID_RULE."""
    w: dict[str, Any] = {"workflow": name, "input": input}
    if version:
        w["version"] = version
    if external_parent:
        w["external_parent"] = True
    w[CALL_ID_RULE_KEY] = CALL_ID_RULE
    return w


_CALL_ID = re.compile(r"[0-9a-f]{24}\.")


def _workflow_of(input: Any) -> tuple[str, str, Any] | None:
    """Reads a workflow run's input, its start record: its workflow, version
    and input. Every start record holds its input, None when there is none:
    one without is not read (ADR 0102, decision 4). A version missing is
    none."""
    if (
        not isinstance(input, dict)
        or not isinstance(input.get("workflow"), str)
        or not input["workflow"]
        or "input" not in input
    ):
        return None
    v = input.get("version")
    return input["workflow"], v if isinstance(v, str) else "", input.get("input")


class _DrivenElsewhere(Exception):
    """Another process holds the workflow's drive lease (ADR 0059)."""


class _StepStopped(Exception):
    """A step stopped waiting for a slot (ADR 0059)."""


class _ReplayDrive:
    def __init__(self, store: Any, root: str, root_gen: str) -> None:
        self.store = store
        self.root = root
        # The generation of the run of root read first: the records used are
        # of that run only, not of one of the id made since (ADR 0097, 0099).
        self.root_gen = root_gen
        self.calls: list[ReplayCall] = []
        self.boundary: ReplayCall | None = None
        self.cause: RequestRefusedError | None = None  # why it stopped at boundary, if refused (ADR 0099)
        self.fatal: BaseException | None = None
        # Reads started and not yet answered: the replay's outcome is given
        # once they are, so the calls the workflow reached in parallel are
        # all in it, whichever answered first.
        self._reading = 0
        self._idle = asyncio.Event()
        self._idle.set()

    async def settled(self) -> None:
        """Returns once every read started has been answered."""
        await self._idle.wait()

    async def read(self, run_id: str, kind: str, name: str, q: Request, input: Any) -> Any:
        """Reaches the record of call run_id, made for request q with input
        (the value of its JSON text). A record made for another request, or
        that cannot be checked, is not used: the evaluation stops at it (ADR
        0099). Nothing is written."""
        if self.boundary is not None:
            raise ReplayBoundaryError(self.boundary, self.cause)
        self._reading += 1
        self._idle.clear()
        try:
            return await self._read(run_id, kind, name, q, input)
        finally:
            self._reading -= 1
            if self._reading == 0:
                self._idle.set()

    async def _read(self, run_id: str, kind: str, name: str, q: Request, input: Any) -> Any:
        try:
            row = await self.store.get(run_id)
        except BaseException as e:
            self.fatal = e
            raise
        if row is None:
            return self._stop(ReplayCall(run_id, kind, name, "missing", input))
        info = run_info(row)
        if row.parent != self.root or row.parent_generation != self.root_gen:
            # Not a record of the run replayed: of another parent, or made
            # under another run of its id (one made again since it was read).
            return self._stop(ReplayCall(run_id, kind, name, "missing", input))
        try:
            verify_request(run_id, row, q)
        except RequestRefusedError as e:
            status = "unverifiable" if isinstance(e, RequestUnverifiableError) else "mismatch"
            return self._stop(ReplayCall(run_id, kind, name, status, input, None, str(e)), e)
        call = ReplayCall(
            run_id,
            kind,
            name,
            str(info.get("status", "")),
            input,
            info.get("output"),
            str(info.get("error") or ""),
        )
        if info.get("trimmed"):
            return self._stop(ReplayCall(run_id, kind, name, "trimmed", input))
        if not finished(info):
            return self._stop(call)
        self.calls.append(call)
        if kind == "workflow":
            return _done(run_id, info)
        if info.get("status") != "completed":
            plan = PLAN_CALL + name if kind == "call" else PLAN_WAIT + name
            raise _call_error(run_id, plan, str(info.get("status")), str(info.get("error") or ""))
        return info.get("output")

    def _stop(self, call: ReplayCall, cause: RequestRefusedError | None = None) -> Any:
        self.calls.append(call)
        if self.boundary is None:
            self.boundary = call
            self.cause = cause
        raise ReplayBoundaryError(call, cause)


@dataclass
class _Action:
    handler: Callable[..., Any]
    effect: str
    timeout: str | None
    destination: str | None
    url: str | None = None
    async_: bool = False
    limit: int | None = None
    rate: float | None = None
    weight_rate: float | None = None
    shared_limits: bool = False
    max_attempts: int | None = None
    backoff: str | None = None


def _canonical(v: Any) -> str:
    """JSON with object keys sorted: equal values, equal text, byte for byte
    what the TypeScript SDK's canonical (JSON.stringify of each leaf, keys in
    JavaScript's sort order) and the Go SDK's make of the same value, so that
    call ids agree across SDKs (ADR 0049, 0058)."""
    out: list[str] = []
    _write_canonical(out, v)
    return "".join(out)


def _signal_meta(signal_id: str, early: bool, only_if_waiting: bool) -> dict[str, Any]:
    """The "_kairo_signal" a wait's outcome keeps, so a retry with the same
    ID finds it (ADR 0071; issue #102)."""
    return {"id": signal_id, "early": early, "only_if_waiting": only_if_waiting}


def _recorded_signal(output: Any, payload: Any, signal_id: str, only_if_waiting: bool) -> bool | None:
    if not isinstance(output, dict) or not isinstance(output.get("_kairo_signal"), dict):
        return None
    meta = output["_kairo_signal"]
    if meta.get("id") != signal_id:
        return None
    if _canonical(output.get("payload")) != _canonical(payload) or bool(meta.get("only_if_waiting")) != only_if_waiting:
        raise ValueError(f"logical signal id {signal_id!r} conflicts with its recorded outcome")
    return bool(meta.get("early"))


_SURROGATE = re.compile("[\ud800-\udfff]")


def _write_canonical(out: list[str], v: Any) -> None:
    if v is None:
        out.append("null")
    elif v is True:
        out.append("true")
    elif v is False:
        out.append("false")
    elif isinstance(v, int):
        # A JavaScript number: exact up to 2**53, rounded beyond.
        if abs(v) <= 2**53:
            out.append(str(v))
        else:
            try:
                out.append(_js_number(float(v)))
            except OverflowError:
                out.append("null")
    elif isinstance(v, float):
        out.append(_js_number(v))
    elif isinstance(v, str):
        out.append(_js_string(v))
    elif isinstance(v, (list, tuple)):
        out.append("[")
        for i, e in enumerate(v):
            if i:
                out.append(",")
            _write_canonical(out, e)
        out.append("]")
    elif isinstance(v, dict):
        keys = {_js_key(k): x for k, x in v.items()}
        out.append("{")
        # JavaScript's default sort: by UTF-16 code units.
        for i, k in enumerate(sorted(keys, key=lambda k: k.encode("utf-16-be", "surrogatepass"))):
            if i:
                out.append(",")
            out.append(_js_string(k))
            out.append(":")
            _write_canonical(out, keys[k])
        out.append("}")
    else:
        raise TypeError(f"canonical: {type(v).__name__} is not JSON")


def _js_key(k: Any) -> str:
    """A dict key as json.dumps makes it a string."""
    if isinstance(k, str):
        return k
    if k is None or isinstance(k, (bool, int, float)):
        return _canonical(k)
    raise TypeError(f"canonical: a key of {type(k).__name__}")


def _js_string(s: str) -> str:
    """s as JSON.stringify writes it: ", \\ and control characters escaped
    (as json.dumps does), and lone surrogates as \\uXXXX."""
    return _SURROGATE.sub(lambda m: f"\\u{ord(m.group()):04x}", json.dumps(s, ensure_ascii=False))


def _js_number(x: float) -> str:
    """x as JavaScript writes a number (Number::toString): the shortest
    digits that round-trip (Python's repr has the same), placed as
    JavaScript places them; NaN and the infinities are null, -0 is 0."""
    if math.isnan(x) or math.isinf(x):
        return "null"
    if x == 0:
        return "0"
    sign = "-" if x < 0 else ""
    t = decimal.Decimal(repr(abs(x))).normalize().as_tuple()
    s = "".join(map(str, t.digits))
    k = len(s)
    n = int(t.exponent) + k  # x = 0.s * 10**n
    if k <= n <= 21:
        return sign + s + "0" * (n - k)
    if 0 < n <= 21:
        return sign + s[:n] + "." + s[n:]
    if -6 < n <= 0:
        return sign + "0." + "0" * -n + s
    e = n - 1
    return sign + (s if k == 1 else s[0] + "." + s[1:]) + "e" + ("+" if e >= 0 else "-") + str(abs(e))


def _call_id(workflow: str, kind: str, input: Any, n: int) -> str:
    h = hashlib.sha256((kind + "\0" + _canonical(input)).encode()).hexdigest()[:24]
    return f"{workflow}/{h}.{n}"


def _wait_root(name: str, timeout_ms: int = 0) -> dict[str, Any]:
    """The plan of a wait for signal name, with a timeout (ms; 0: none)."""
    root: dict[str, Any] = {"kind": "wait", "id": "w", "signal": name}
    if timeout_ms > 0:
        root["timeout"] = f"{timeout_ms}ms"
    return root


def _wait_plan(name: str) -> dict[str, Any] | None:
    """A wait's plan from its name (kairo.wait/<signal>[@<ms>]): one made by another process (ADR 0059)."""
    if not name.startswith(PLAN_WAIT):
        return None
    rest = name[len(PLAN_WAIT) :]
    signal, at, ms = rest.rpartition("@")
    if at and ms.isdigit() and int(ms) > 0:
        return {"name": name, "root": _wait_root(signal, int(ms))}
    return {"name": name, "root": _wait_root(rest)}


def _set(f: asyncio.Future[Any]) -> None:
    if not f.done():
        f.set_result(None)


#: The callback URL's query parameter that carries the generation of the
#: step's run (ADR 0097).
CALLBACK_GENERATION_PARAM = "kairo_generation"


def _callback_with_generation(url: str, gen: str) -> str:
    """url with gen as its generation parameter, its other parameters kept."""
    u = urllib.parse.urlsplit(url)
    q = [(k, v) for k, v in urllib.parse.parse_qsl(u.query, keep_blank_values=True) if k != CALLBACK_GENERATION_PARAM]
    q.append((CALLBACK_GENERATION_PARAM, gen))
    return urllib.parse.urlunsplit(u._replace(query=urllib.parse.urlencode(q)))


def _drive_key(id: str, gen: str) -> str:
    """Keys what this process keeps of a drive of the run of id of
    generation gen (ADR 0097): a run of the id made again is another."""
    return id + "\0" + gen


#: Ids tried for a run whose id is generated, each found taken (ADR 0099).
_GENERATED_ID_ATTEMPTS = 16


def _gen_kw(**kw: str) -> dict[str, str]:
    """The generations given (ADR 0097), as a backend's keywords: those not
    empty. On kairod, only the parent's generation (kairod's, ADR 0103) is
    given: kairod tells the runs of an id apart itself (ADR 0092)."""
    return {k: v for k, v in kw.items() if v}


def _ms(t: int | float | datetime.datetime | None) -> int | None:
    if isinstance(t, datetime.datetime):
        return round(t.timestamp() * 1000)
    return None if t is None else int(t)


class Kairo:
    """Actions served here, and workflows driven here."""

    def __init__(
        self,
        url: str = "http://127.0.0.1:8420",
        *,
        worker: str | tuple[str, int] | None = None,
        token: str = "",
        tenant: str = "default",
        idempotency_ttl: float | None = None,
        concurrency: int | None = None,
        destination_limits: Callable[[str], DestinationLimits] | None = None,
        request_timeout: float = 90.0,
        backend: Backend | None = None,
        mode: str = "wait",
        secret: str | None = None,
        callback_url: str | None = None,
        ca: str | None = None,
        allow_insecure: bool = False,
        max_body_bytes: int | None = None,
        wait_until: Callable[[Awaitable[Any]], None] | None = None,
        tick_secret: str | None = None,
        wake: Callable[[int], Awaitable[None]] | None = None,
        logger: logging.Logger | None = None,
        observe: Observer | None = None,
        metrics: MetricSink | None = None,
    ) -> None:
        """idempotency_ttl: deprecated, no effect: kairod itself refuses, by
        its own -idempotency-ttl and clock, to resume a workflow past its
        retention (ResumeExpiredError, ADR 0105).

        concurrency: steps at once in this process, on kairod's worker or
        in the embedded runtime (ADR 0059; kairo.now, kairo.random and
        kairo.sleep are not counted). Steps over it wait, leased, for a slot.
        Default: no limit.

        Actions over HTTP(S) (ADR 0052): secret signs the calls and the
        callbacks; callback_url is where this process takes outcomes (the
        ASGI app's /callback); ca, certificates to trust (PEM) besides the
        system's; allow_insecure allows plain http to other machines;
        max_body_bytes bounds action and callback requests and responses
        (default 16 MiB, maximum 512 MiB); wait_until keeps the host running
        async actions after the answer.

        Suspend mode (ADR 0053): tick_secret is the bearer token a scheduler
        calls the ASGI app's /tick with (without it, /tick is not served);
        wake is told, before run, tick, signal and callbacks return, when
        something is next to do (unix ms): schedule a one-off tick then,
        instead of polling.

        logger takes what goes wrong in the runtime's background work: lease
        renewals, sweeps, timers, steps' outcomes, workflows driven in the
        background, callbacks (default: logging.getLogger("kairo_sdk")).
        observe, if given, is given each Observation as it happens: runs that
        start and settle, steps' attempts that start and finish (to count,
        time and trace them). It is called in the runtime, as it works (on
        the event loop; with kairod, on the worker's threads, and only for
        the steps it runs here): it must not block."""
        self._metrics = MetricEmitter(metrics) if metrics is not None else None
        self.backend: Any = backend or HttpBackend(
            url,
            worker=worker,
            token=token,
            tenant=tenant,
            concurrency=concurrency,
            request_timeout=request_timeout,
            metrics=self._metrics,
        )
        if isinstance(self.backend, HttpBackend) and self._metrics is not None:
            self.backend.metrics = self._metrics
        if idempotency_ttl is not None:
            warnings.warn("kairo: idempotency_ttl has no effect: kairod judges by its own -idempotency-ttl (ADR 0105)", DeprecationWarning, stacklevel=2)
        self._concurrency = concurrency
        self._destination_limits = destination_limits
        self._actions: dict[str, _Action] = {}
        self._workflows: dict[str, _WorkflowDef] = {}
        self._planned: set[str] = set()
        # The stops of the workflows driven here: set when the process closes.
        self._stops: set[asyncio.Future[None]] = set()
        self._stops_by_id: dict[str, asyncio.Future[None]] = {}
        # The calls workflow functions are making here, and the task each is made in.
        self._calls: dict[asyncio.Future[None], asyncio.Task[Any] | None] = {}
        self._cancel_requests: dict[str, asyncio.Future[bool]] = {}
        self._tree_cancellations: dict[str, int] = {}
        # Closing: calls interrupted now go on in kairo, to be resumed (not cancelled).
        self._closing = False
        # Draining (drain): no new call starts here.
        self._draining = False
        if mode not in ("wait", "suspend"):
            raise ValueError(f"mode {mode}: wait or suspend")
        self.suspend = mode == "suspend"
        if self.suspend and not (hasattr(self.backend, "idle") or isinstance(self.backend, HttpBackend)):
            raise ValueError("suspend mode needs the embedded backend or kairod")
        # The drives here of each run (_drive_key).
        self._driving_ids: collections.Counter[str] = collections.Counter()
        # Suspend mode: workflows being driven on here, and those to drive again after.
        self._redriving: set[str] = set()
        self._again: set[str] = set()
        self._redrives: set[asyncio.Future[Any]] = set()
        self._stop_hook: Callable[[], None] | None = None
        self._secret = secret
        self._callback_url = callback_url
        self._ca = ca
        self._allow_insecure = allow_insecure
        self._max_body_bytes = normalize_max_body(max_body_bytes)
        self._wait_until = wait_until
        self._tick_secret = tick_secret
        self._wake = wake
        self._background: set[asyncio.Future[Any]] = set()
        self._tick_lock = asyncio.Lock()
        # The embedded runtime, when that is the backend (drive leases, ADR 0059).
        rt = getattr(self.backend, "runtime", None)
        self._rt: Embedded | None = rt if isinstance(rt, Embedded) else None
        if self._rt is not None:
            if logger is not None:
                self._rt.logger = logger
            if observe is not None:
                self._rt.observer = observe
            # A process that lost its liveness mark may have had its work taken
            # up already: it stops, as a process that stops (ADR 0086).
            self._rt.on_lost = self._lost_mark
            self._rt.lease_parents = self.suspend  # not of start: a workflow may run before it
        self._logger = logger or (self._rt.logger if self._rt is not None else LOGGER)
        # The clock (unix ms): the embedded runtime's (its now), or the system's.
        self._now: Callable[[], int] = self._rt.now if self._rt is not None else _now_ms
        # With kairod, the steps its worker runs here are observed here (the
        # embedded runtime observes its own).
        self._observer = observe if self._rt is None else None
        # Wait mode: workflows driven in the background here (by id), and their drives.
        self._owned: set[str] = set()
        self._drives: set[asyncio.Future[Any]] = set()
        self._drives_idle = asyncio.Event()
        self._drives_idle.set()
        # Ends with the process (close): what waits in it stops.
        self._life: asyncio.Future[None] | None = None
        # Wait mode: the sweep, once a lease period, of what stopped processes left (ADR 0059).
        self._sweeper: asyncio.Future[None] | None = None
        self._owner_watch: asyncio.Future[None] | None = None
        # Limits (ADR 0059): steps at once in this process (embedded), and by destination.
        self._slots: _Slots | None = None
        self._limits: dict[str, _Limiter] = {}
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def metric_stats(self) -> tuple[int, int]:
        """Measurements dropped before delivery, and sink failures."""
        if self._metrics is None:
            return 0, 0
        return self._metrics.dropped, self._metrics.failed

    def action(
        self,
        name: str,
        *,
        effect: str = "real",
        timeout: str | None = None,
        destination: str | None = None,
        url: str | None = None,
        async_: bool = False,
        allow_insecure: bool | None = None,
        limit: int | None = None,
        rate: float | None = None,
        weight_rate: float | None = None,
        shared_limits: bool = False,
        max_attempts: int | None = None,
        backoff: str | None = None,
    ):
        """Declares an action: "real" (the default) acts outside and never runs
        twice; "unprotected" may run again. The handler takes the input and a
        TaskContext; it may be a plain or an async function.

        destination: the rate-limit key (default: the action). limit: at most
        this many of its steps run in this process at once; rate: at most
        this many start in this process a minute, spaced evenly (ADR 0059).
        Actions of one destination share limit and rate: the strictest.
        shared_limits shares rate, actual-weight debt and Retry-After through
        an embedded SQLite or PostgreSQL Store; concurrency stays local.

        max_attempts: a step of the action is tried at most this many times
        when it fails retryably (RetryableError; default 3, or 1 for a real
        action: such a step is retried only when it did not take effect).
        backoff: the wait before a step's second attempt, doubled for each
        one after (e.g. "10ms"; default "200ms").

        url (ADR 0052): the action's steps are called over HTTP(S) there, and
        the handler runs there (asgi_app). async_: where the URL serves it,
        it answers at once (202) and sends the outcome to the callback."""
        if name.startswith("kairo."):
            raise ValueError(f'action {name}: names beginning with "kairo." are kairo\'s')
        if url:
            check_url(url, self._allow_insecure if allow_insecure is None else allow_insecure)

        def register(fn: Callable[..., Any]) -> Callable[..., Any]:
            self._actions[name] = _Action(fn, effect, timeout, destination, url, async_, limit, rate, weight_rate, shared_limits, max_attempts, backoff)
            return fn

        return register

    def workflow(self, name: str, *, version: str = "", draining: bool = False):
        """Declares a workflow: ``async def fn(ctx, input)``; or one of its
        versions (ADR 0060). A run is driven by the version it started with,
        to its end: a process drives only the runs whose version it has.
        draining: this version only finishes the runs that started with it;
        new runs start with the current one (the one not draining)."""

        def register(fn: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
            d = self._workflows.setdefault(name, _WorkflowDef())
            if not draining:
                d.current = version
                d.currents += 1
            d.versions[version] = fn
            return fn

        return register

    def _fn_for(self, name: str, version: str) -> Callable[..., Awaitable[Any]] | None:
        """Workflow name's function at version (None: not here)."""
        d = self._workflows.get(name)
        return d.versions.get(version) if d is not None else None

    def _current_version(self, name: str) -> str | None:
        """The version new runs of workflow name start with (None: no such workflow)."""
        d = self._workflows.get(name)
        return d.current if d is not None and d.currents > 0 else None

    async def start(self) -> None:
        """Registers the actions and their plans, and starts running the actions' steps."""
        for name, d in self._workflows.items():
            if d.currents != 1:
                raise ValueError(f"workflow {name}: {d.currents} current versions (one, the others draining)")
        for name, a in self._actions.items():
            if a.shared_limits and a.async_:
                raise ValueError(f"action {name}: shared_limits does not support asynchronous URL actions")
            if a.shared_limits and (self._rt is None or not self._rt.supports_shared_rates):
                raise ValueError(f"action {name}: shared_limits needs an embedded runtime with a shared-rate Store")
            if a.shared_limits:
                for label, value in (("rate", a.rate), ("weight_rate", a.weight_rate)):
                    if value is not None and (not float(value).is_integer() or value < 0):
                        raise ValueError(f"action {name}: shared {label} must be a non-negative integer")
        self._loop = asyncio.get_running_loop()
        self._life_future()
        specs: list[dict[str, Any]] = []
        for name, a in self._actions.items():
            s: dict[str, Any] = {"action": name, "effect": a.effect, "destination_from": "$kairo_destination"}
            if a.timeout:
                s["timeout"] = a.timeout
            if a.destination:
                s["destination"] = a.destination
            if a.max_attempts:
                s["max_attempts"] = a.max_attempts
            if a.backoff:
                s["backoff"] = a.backoff
            specs.append(s)
        for name in BUILTIN:
            specs.append({"action": name, "effect": "unprotected"})
        if any(a.url for a in self._actions.values()):
            if not self._secret:
                raise ValueError("actions with a url need secret")
            if isinstance(self.backend, HttpBackend):
                self.backend.callback_actions = [name for name, a in self._actions.items() if a.url]
            else:
                if not self._callback_url:
                    raise ValueError("actions with a url need callback_url with the embedded backend")
                check_url(self._callback_url, self._allow_insecure)
                if not hasattr(self.backend, "complete"):
                    raise ValueError("actions with a url need the embedded backend or kairod")
        for name, a in self._actions.items():
            if not a.limit and not a.rate and not a.weight_rate and not a.shared_limits:
                continue
            # Actions of one destination share its limits: the strictest.
            key = a.destination or name
            self._limits.setdefault(key, _Limiter()).declare(DestinationLimits(a.limit, a.rate, a.weight_rate, a.shared_limits))
        rt = self._rt
        # kairod's worker limits its own tasks.
        if rt is not None and self._concurrency:
            self._slots = _Slots(self._concurrency)
        if rt is not None and (self._slots or self._limits or self._destination_limits or any(a.shared_limits for a in self._actions.values())):
            # Steps wait for their slots on the event loop, before their thread.
            rt.admit = self._admit_step
            # A real step's intent goes with its dispatch only if it passes its
            # limits at once; one that waits records it once it passes (ADR 0085).
            rt.admit_now = self._admit_now
        await self.backend.start(specs, self._serve_observed if self._observer is not None else self._serve)
        for s in specs:
            await self._plan(PLAN_CALL + s["action"], {"kind": "step", "id": "call", "action": s["action"],
                                                         "input": {"in": "$input.in", "$kairo_destination": "$input.destination"}})
        await self._plan_workflow()
        if rt is not None:
            rt.lost_drive = self._lost_drive
            # In wait mode the root's drive reaches the child: driving its parent
            # (or it) on its own would mark it reached without its parent's
            # replay (issue #193). In suspend mode each workflow is driven on
            # its own.
            rt.wake_tree = lambda parent, root: self._redrive(parent if self.suspend else root)
            rt.plan_for = _wait_plan
        if self.suspend and rt is not None:
            # A call that settles drives its workflow on (its id is the
            # workflow's id, "/", the call's key).
            def settled(r: dict[str, Any]) -> None:
                rid = r["run_id"]
                i = rid.rfind("/")
                if i > 0 and not r["_read"]:
                    self._redrive(rid[:i])

            self._stop_hook = self.backend.on_settled(settled)
        elif rt is not None:
            # Wait mode: a resident process takes up, once a lease period, what
            # processes that stopped left (ADR 0059): their workflows, steps and
            # timers. One task for the process, not one for each run.
            self._sweeper = asyncio.ensure_future(self._sweep(rt))
            # Between sweeps: owners whose mark is gone have their work taken
            # up at once, without waiting for their leases (ADR 0086).
            self._owner_watch = asyncio.ensure_future(self._watch_owners(rt))

    def _lost_mark(self) -> None:
        if self._closing:
            return
        self._logger.warning("kairo: this process lost its liveness mark; it stops")
        fut = asyncio.ensure_future(self.close())
        self._background.add(fut)
        fut.add_done_callback(self._background.discard)

    async def _watch_owners(self, rt: Embedded) -> None:
        life = self._life_future()
        while not self._closing:
            try:
                if not self._draining and await rt.check_owners():
                    await rt.tick()
            except Exception as e:
                if not self._closing:
                    self._logger.warning("kairo: checking owners: %s", e)
            if self._closing:
                return
            await asyncio.wait({life}, timeout=rt.owner_check_ms / 1000)

    async def _sweep(self, rt: Embedded) -> None:
        life = self._life_future()
        while not self._closing:
            try:
                if not self._draining:  # draining: left to other processes
                    await rt.tick()
                await rt.recheck()
            except Exception as e:
                # Again next time.
                if not self._closing:
                    self._logger.warning("kairo: sweeping: %s", e)
            if self._closing:
                return
            await asyncio.wait({life}, timeout=rt.lease / 1000)

    def _life_future(self) -> asyncio.Future[None]:
        if self._life is None:
            self._life = asyncio.get_running_loop().create_future()
            if self._closing:
                _set(self._life)
        return self._life

    async def drain(self) -> None:
        started = time.monotonic() if self._metrics is not None else 0.0
        if self._metrics is not None:
            self._metrics.emit(
                Metric(DRAIN_STARTING_TASKS, "histogram", "{task}", float(getattr(self.backend, "inflight", 0)))
            )
            self._metrics.emit(Metric(DRAIN_STARTING_DRIVES, "histogram", "{drive}", float(len(self._stops))))
        outcome = "failed"
        try:
            await self._drain()
            outcome = "completed"
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        except Exception as error:
            if type(error).__name__ == "DrainUnsupportedError":
                outcome = "unsupported"
            raise
        finally:
            if self._metrics is not None:
                labels = {"outcome": outcome}
                self._metrics.emit(Metric(DRAIN, "counter", "{event}", 1, labels))
                self._metrics.emit(Metric(DRAIN_DURATION, "histogram", "s", time.monotonic() - started, labels))

    async def _drain(self) -> None:
        """Stops this process at the edges of its steps, before close: no new
        step starts here (a workflow driven here stops at its next call, to go
        on where it is driven next; timers and sweeps are left to a tick here
        or elsewhere), and the steps already running run to their end and
        have their outcomes recorded. Returns once they have; a caller that
        stops waiting first (its task cancelled, or timed out: asyncio.timeout)
        leaves them running, and close then stops what still runs, as a
        process that stops (a real step then waits for review in the next
        process). After drain, close."""
        rt = self._rt
        self._draining = True
        if rt is not None:
            rt.drain()
        for stop in list(self._stops):
            _set(stop)  # stops at its next call; its drive lease is handed over
        if rt is not None:
            await rt.wait_idle()
        else:
            self._logger.info(
                "kairo: draining kairod worker: worker_tasks=%d workflow_drives=%d",
                getattr(self.backend, "inflight", 0),
                len(self._stops),
            )
            try:
                await self.backend.drain()
                await self._drives_idle.wait()
            except asyncio.CancelledError:
                self._logger.warning("kairo: kairod worker drain stopped")
                raise
            self._logger.info("kairo: kairod worker drained")

    async def close(self) -> None:
        """Stops serving actions and driving workflows, as a process that stops
        does: the workflows it drove stay unfinished in kairo, to be resumed.
        A real step that started and is cut off waits for review in the next
        process (drain first to avoid it); one that did not start is started
        there. A workflow function or a handler that does not end is not
        waited for: it is told to stop and left behind, and nothing is
        written for it any more. Not to be awaited by a workflow function,
        which it cancels. A run, signal or tick of the application's own
        under way is stopped, not waited for."""
        self._closing = True
        if self._rt is not None:
            self._rt.stop()
        if self._stop_hook is not None:
            self._stop_hook()
        if self._life is not None:
            _set(self._life)
        for stop in list(self._stops):
            _set(stop)
        # The drives here end; their leases are left expired, for another
        # process to take up (ADR 0059).
        waits = [*self._drives, *self._redrives] + [f for f in (self._sweeper, self._owner_watch) if f is not None]
        await asyncio.gather(*waits, return_exceptions=True)
        # A function that does not end is left behind; a call it still has
        # under way is not, so that nothing is written for it after.
        while self._rt is not None and self._calls:
            for task in self._calls.values():
                if task is not None:
                    task.cancel()
            await asyncio.wait(list(self._calls))
        await self.backend.close()
        if self._metrics is not None:
            self._metrics.close()

    async def tick(self) -> int | None:
        """Suspend mode: takes up due timers and steps whose process stopped,
        drives on the workflows whose calls settle, and returns once that is
        done (call it from a scheduler). Returns when something is next to
        do (unix ms), or None."""
        async with self._tick_lock:
            return await self._tick()

    async def _tick(self) -> int | None:
        if isinstance(self.backend, HttpBackend):
            self.backend.clear_due(self._now())
            while True:
                claim = await self.backend.claim(self._supported_workflows())
                if claim is None:
                    break
                run = claim["run"]
                w = _workflow_of(run.get("input"))
                if w is None:
                    await self.backend.release(claim)
                    continue
                try:
                    await self._run_as(w[0], w[2], run["run_id"], run.get("parent"), driven=run.get("generation") or "")
                except (Suspended, _NotHere):
                    await self.backend.release(claim)
                except BaseException as e:
                    # One that stopped for good is not claimed again in this
                    # tick: what happens to it next makes it ready again.
                    await self.backend.release(claim, is_workflow_retry(e) and not _stops_drive(e))
                    if not is_workflow_retry(e):
                        raise
                else:
                    await self.backend.release(claim)
        else:
            await self.backend.tick()
        await self._settle()
        return await self._wake_up()

    def _supported_workflows(self) -> dict[str, list[str]]:
        return {name: sorted(d.versions) for name, d in self._workflows.items()}

    async def _wake_up(self) -> int | None:
        """Suspend mode: tells wake when something is next to do (ADR 0053); returns it."""
        if not self.suspend or not hasattr(self.backend, "next_wake"):
            return None
        at = await self.backend.next_wake()
        if at is not None and self._wake is not None:
            await self._wake(at)
        return at

    async def _settle(self) -> None:
        """Returns once the work started here and the workflows driven on are done."""
        if not hasattr(self.backend, "idle"):
            return
        while True:
            await self.backend.idle()
            # Finished ones are dropped here, whether or not their done
            # callbacks ran yet.
            self._redrives.difference_update([f for f in self._redrives if f.done()])
            if not self._redrives:
                await self.backend.idle()
                self._redrives.difference_update([f for f in self._redrives if f.done()])
                if not self._redrives:
                    return
            await asyncio.gather(*list(self._redrives), return_exceptions=True)

    @contextlib.contextmanager
    def _calling(self) -> Iterator[None]:
        """Around a call a workflow function makes, for close to end it."""
        ended: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._calls[ended] = asyncio.current_task()
        try:
            yield
        finally:
            del self._calls[ended]
            _set(ended)

    def _redrive(self, id: str) -> None:
        """Drives workflow id on (again, if it is being driven now): in suspend
        mode, and for the root a child's lost step wakes in wait mode."""
        if self._closing:
            return  # nothing more is driven here (issue #116)
        if id in self._redriving:
            self._again.add(id)
            return

        self._redriving.add(id)

        async def drive() -> None:
            try:
                while True:
                    self._again.discard(id)
                    here = await self._drive_on(id)
                    # Ended, or asked again meanwhile, with no await between:
                    # no request is lost (issue #286). Driven here already, it
                    # goes on as that drive ends (_let_drive_go).
                    if here:
                        self._again.add(id)
                    if here or id not in self._again or self._closing:
                        return
            finally:
                self._redriving.discard(id)

        fut = asyncio.ensure_future(drive())
        self._redrives.add(fut)
        fut.add_done_callback(self._redrives.discard)

    def _redrive_later(self, id: str) -> None:
        """Drives on workflow id, a child started from outside, once the lease
        a transient error left has expired: a tick would leave it to who
        started it (ADR 0065)."""
        assert self._rt is not None
        self._rt.later(self._rt.lease + 50, lambda: self._redrive(id))

    async def _drive_on(self, id: str) -> bool:
        """Drives workflow id on, for _redrive; not if a drive of its run is
        here already: whether one is."""
        rt = self._rt
        try:
            info, gen, _ = await self._read(id)
            w = _workflow_of(info.get("input"))
            # Closed while it read: close stops what it drives, not what
            # starts after (issue #193 review).
            if self._closing or info.get("plan") != PLAN_WORKFLOW or finished(info) or w is None:
                return False
            if rt is not None and not gen:
                gen = await rt.ensure_generation(id)
            # Driven here already: by this run's drive, not an earlier run's
            # of the id (ADR 0097).
            if self._driving_ids[_drive_key(id, gen)]:
                return True
            await self._drive(id, w[0], w[2], info.get("parent"), 0, gen)
        except Exception:
            # Suspended again, failed (recorded), cancelled, of a version not
            # here, or driven elsewhere (that process sees that a run
            # settled). What settled is in the store: a tick takes it up
            # (ADR 0107).
            pass
        return False

    def _let_drive_go(self, id: str, gen: str) -> None:
        """A drive here of the run of id of generation gen ended. Asked
        meanwhile, the workflow is driven on."""
        key = _drive_key(id, gen)
        self._driving_ids[key] -= 1
        if self._driving_ids[key] == 0:
            del self._driving_ids[key]
            if id in self._again and id not in self._redriving:
                self._redrive(id)

    async def _plan(self, name: str, root: dict[str, Any], vars: dict[str, Any] | None = None) -> None:
        if name in self._planned:
            return
        d: dict[str, Any] = {"name": name, "root": root}
        if vars:
            d["vars"] = vars
        await self.backend.register_plan(d)
        self._planned.add(name)

    async def _plan_workflow(self) -> None:
        await self._plan(PLAN_WORKFLOW, {"kind": "wait", "id": "done", "signal": "done"}, {"started_at": {"type": "integer", "value": 0}})

    async def _admit(self, action: str, destination: str, ctx: TaskContext) -> Callable[[Result], None]:
        """Waits, on the event loop, for a step of action to be let run (ADR
        0059): its destination's slot and turn, then the process's slot.
        Returns what gives the slots back (on the event loop). Raises
        _StepStopped if the step is cancelled first."""
        a = self._actions.get(action)
        lim: _Limiter | None = None
        slots = self._slots if a is not None and action not in BUILTIN else None
        held: list[_Slots] = []

        def release_slots() -> None:
            while held:
                held.pop().give()

        if a is not None and action not in BUILTIN:
            limits = DestinationLimits(a.limit, a.rate, a.weight_rate, a.shared_limits)
            if self._destination_limits is not None:
                dynamic = self._destination_limits(destination)
                limits = DestinationLimits(
                    _stricter(limits.concurrency, dynamic.concurrency),
                    _stricter(limits.requests_per_minute, dynamic.requests_per_minute),
                    _stricter(limits.weight_per_minute, dynamic.weight_per_minute),
                    a.shared_limits or dynamic.shared,
                )
            lim = self._limits.setdefault(destination, _Limiter())
            lim.declare(DestinationLimits(a.limit, a.rate, a.weight_rate, a.shared_limits))
            limits = lim.resolve(limits)
            shared = limits
            if limits.shared:
                if self._rt is None or not self._rt.supports_shared_rates:
                    raise ValueError("shared destination limits need an embedded runtime with a shared-rate Store")
                for value, label in ((limits.requests_per_minute, "requests_per_minute"), (limits.weight_per_minute, "weight_per_minute")):
                    if value is not None and (not float(value).is_integer() or value < 0):
                        raise ValueError(f"shared {label} must be a non-negative integer")
                shared_stop: asyncio.Future[None] = asyncio.get_running_loop().create_future()
                shared_loop = asyncio.get_running_loop()

                def shared_stopped() -> None:
                    try:
                        shared_loop.call_soon_threadsafe(_set, shared_stop)
                    except RuntimeError:
                        pass

                shared_off = ctx.cancelled.on_set(shared_stopped) if hasattr(ctx.cancelled, "on_set") else (lambda: None)
                try:
                    while True:
                        wait = await self._rt.admit_destination(SharedRateRequest(destination, int(limits.requests_per_minute or 0), int(limits.weight_per_minute or 0)))
                        if wait <= 0:
                            break
                        try:
                            await asyncio.wait_for(asyncio.shield(shared_stop), wait / 1000)
                            raise _StepStopped()
                        except TimeoutError:
                            pass
                finally:
                    shared_off()
                limits = DestinationLimits(concurrency=limits.concurrency, shared=True)
        if lim is None and slots is None:
            return lambda _result: release_slots()
        stop: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        loop = asyncio.get_running_loop()

        def stopped() -> None:
            try:
                loop.call_soon_threadsafe(_set, stop)
            except RuntimeError:
                pass  # the loop is closed: nothing waits on it any more

        off = ctx.cancelled.on_set(stopped) if hasattr(ctx.cancelled, "on_set") else (lambda: None)
        admitted = False
        try:
            if lim is not None:
                await lim.admit(limits, stop)
                admitted = True
            if slots is not None:
                await slots.take(stop)
                held.append(slots)
            def finish(result: Result) -> None:
                release_slots()
                if lim is not None:
                    if limits.shared:
                        lim.finish(0, 0)
                        actual_weight = result.weight or result.tokens
                        result.shared_rate = SharedRateSettlement(
                            destination, int(shared.requests_per_minute or 0), int(shared.weight_per_minute or 0),
                            actual_weight if isinstance(actual_weight, int) and not isinstance(actual_weight, bool) and actual_weight >= 0 else 0,
                            max(0, int(result.retry_after_ms)) if result.retryable and not result.unknown else 0,
                        )
                    else:
                        retry_after = result.retry_after_ms if result.retryable and not result.unknown else 0
                        lim.finish(result.weight or result.tokens, retry_after)
                    self._retire_limiter(destination, lim)
            return finish
        except BaseException:
            release_slots()
            if admitted and lim is not None:
                lim.finish(0, 0)
            raise
        finally:
            off()

    def _retire_limiter(self, destination: str, limiter: _Limiter) -> None:
        after = limiter.idle_after()
        if after is None:
            return
        if after <= 0:
            if self._limits.get(destination) is limiter and limiter.idle_after() == 0:
                self._limits.pop(destination, None)
            return
        asyncio.get_running_loop().call_later(after + 0.001, self._retire_limiter, destination, limiter)

    def _admit_now(self, run_id: str, c: dict[str, Any]) -> Callable[[Result], None] | None:
        """_admit, without waiting: what gives back the slots of a real step
        that passes its limits at once, or None. Limits shared through the
        store are read there, so a step with them never passes at once."""
        action = c.get("action", "")
        destination = c.get("destination") or action
        a = self._actions.get(action)
        if a is None or action in BUILTIN:
            return lambda _result: None
        limits = DestinationLimits(a.limit, a.rate, a.weight_rate, a.shared_limits)
        if self._destination_limits is not None:
            dynamic = self._destination_limits(destination)
            limits = DestinationLimits(
                _stricter(limits.concurrency, dynamic.concurrency),
                _stricter(limits.requests_per_minute, dynamic.requests_per_minute),
                _stricter(limits.weight_per_minute, dynamic.weight_per_minute),
                a.shared_limits or dynamic.shared,
            )
        lim = self._limits.setdefault(destination, _Limiter())
        lim.declare(DestinationLimits(a.limit, a.rate, a.weight_rate, a.shared_limits))
        limits = lim.resolve(limits)
        if limits.shared or not lim.try_admit(limits):
            return None
        slots = self._slots
        if slots is not None and not slots.try_take():
            lim.finish(0, 0)
            self._retire_limiter(destination, lim)
            return None

        def finish(result: Result) -> None:
            if slots is not None:
                slots.give()
            retry_after = result.retry_after_ms if result.retryable and not result.unknown else 0
            lim.finish(result.weight or result.tokens, retry_after)
            self._retire_limiter(destination, lim)

        return finish

    async def _admit_step(self, task: Task, ctx: TaskContext) -> Callable[[], None] | Result:
        """The embedded runtime's admission of a dispatched step (ADR 0059)."""
        try:
            return await self._admit(task.action, task.destination or task.action, ctx)
        except _StepStopped:
            return _stopped_waiting(task.action)

    def _serve_observed(self, task: Task, ctx: TaskContext) -> Result:
        """_serve, observed (kairod's worker; on its thread)."""
        step = {"run_id": task.run_id, "action": task.action, "step_id": task.step_id, "attempt": task.attempt}
        observe(self._observer, self._logger, self._now, Observation(STEP_STARTED, **step))
        began = time.monotonic()
        res = self._serve(task, ctx)
        duration = time.monotonic() - began
        observe(self._observer, self._logger, self._now, Observation(STEP_FINISHED, **step, status=step_status(res), error=res.error, duration=duration))
        return res

    def _serve(self, task: Task, ctx: TaskContext) -> Result:
        input = (task.input or {}).get("in") if isinstance(task.input, dict) else None
        if task.action == NOW:
            return Result(output=self._now())
        if task.action == RANDOM:
            return Result(output=random.random())
        if task.action == SLEEP:
            # Waits in kairo, not here (ADR 0045).
            return Result(wait={"until": int(self._now() + float(input["ms"])), "output": None})
        a = self._actions.get(task.action)
        if a is None:
            return Result(error=f"no action {task.action} here")
        # On kairod's worker (a thread of its own), over a limit, the step
        # waits here for a slot (ADR 0059); the embedded runtime admits it
        # before its thread.
        finish: Callable[[Result], None] | None = None
        if self._rt is None and (self._limits or self._destination_limits) and self._loop is not None:
            try:
                finish = asyncio.run_coroutine_threadsafe(
                    self._admit(task.action, task.destination or a.destination or task.action, ctx), self._loop
                ).result()
            except _StepStopped:
                return _stopped_waiting(task.action)
        result: Result
        try:
            if a.url:
                result = self._call_remote(task, a, input)
            else:
                out = a.handler(input, ctx)
                if inspect.isawaitable(out):
                    out = asyncio.run(_await(out))
                result = Result(output=out)
        except Exception as e:  # the handler's failure, of the kind it says
            result = _failure(e)
        if not result.weight and ctx._weight:
            result.weight = ctx._weight
        if finish is not None:
            self._loop.call_soon_threadsafe(finish, result)  # type: ignore[union-attr]
        return result

    def _call_remote(self, task: Task, a: _Action, input: Any) -> Result:
        """Calls an action over HTTP(S) (ADR 0052); on the step's thread."""
        assert a.url and self._secret
        callback = task.callback.get("url") if task.callback else None
        if callback is None and self._rt is not None and self._callback_url:
            # The generation of the step's run goes in the URL, which the
            # action posts to as given (ADR 0097): an outcome applies to that
            # run only.
            try:
                callback = _callback_with_generation(self._callback_url, task.generation)
            except ValueError as e:
                return Result(error=f"callback url: {e}", error_type="config")
        body = json.dumps(
            {
                "run_id": task.run_id,
                "step_id": task.step_id,
                "act": task.act,
                "attempt": task.attempt,
                "action": task.action,
                "input": input,
                "idempotency_key": task.idempotency_key,
                "destination": task.destination,
                "callback": callback,
            },
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode()
        lease_ms = _duration_ms(a.timeout) or 15 * 60 * 1000
        try:
            r = post(
                a.url,
                body,
                ca=self._ca,
                timeout=min(lease_ms, 60_000) / 1000,
                headers={"Idempotency-Key": task.idempotency_key, "Kairo-Signature": sign(self._secret, body)},
                max_body_bytes=self._max_body_bytes,
            )
        except OSError as e:
            # It may have run: unknown (invariant 5).
            return Result(error=f"calling {a.url}: {e}", unknown=True, retryable=True, error_type="http")
        if r.status == 202:
            if not callback:
                return Result(
                    error="the async action did not receive a callback",
                    unknown=True,
                    retryable=True,
                    error_type="unsupported",
                )
            return Result(pending={"owner": f"remote:{a.url}", "lease_ms": lease_ms})
        if 200 <= r.status < 300:
            try:
                return _from_wire(json.loads(r.body))
            except (ValueError, TypeError):
                return Result(error=f"{a.url}: the answer is not JSON", unknown=True, retryable=True, error_type="http")
        if 400 <= r.status < 500:
            return Result(error=f"{a.url}: {r.status} {r.body[:200].decode(errors='replace')}", error_type=f"http_{r.status}")
        return Result(error=f"{a.url}: {r.status}", unknown=True, retryable=True, error_type=f"http_{r.status}")

    def asgi_app(self) -> Callable[..., Awaitable[None]]:
        """Serves actions called over HTTP(S) and takes their outcomes (ADR
        0052), as an ASGI app: POST <base>/action runs an action's handler
        here; POST <base>/callback applies an outcome to its run. Both are
        signed with secret. GET or POST <base>/tick, with "Authorization:
        Bearer <tick_secret>", is a scheduler's tick (ADR 0053): it answers
        {"next": <unix ms> | null}."""

        async def app(scope: dict[str, Any], receive: Callable[[], Awaitable[dict[str, Any]]], send: Callable[[dict[str, Any]], Awaitable[None]]) -> None:
            if scope["type"] != "http":
                return
            headers = {k.decode().lower(): v.decode() for k, v in scope.get("headers", [])}
            try:
                declared = int(headers.get("content-length", ""))
            except ValueError:
                declared = -1
            if declared > self._max_body_bytes:
                status, out = 413, {"error": f"request body exceeds {self._max_body_bytes} bytes"}
            else:
                chunks: list[bytes] = []
                size = 0
                while True:
                    m = await receive()
                    chunk = m.get("body", b"")
                    size += len(chunk)
                    if size > self._max_body_bytes:
                        chunks = []
                        break
                    chunks.append(chunk)
                    if not m.get("more_body"):
                        break
                if size > self._max_body_bytes:
                    status, out = 413, {"error": f"request body exceeds {self._max_body_bytes} bytes"}
                else:
                    body = b"".join(chunks)
                    try:
                        if scope["path"].endswith("/tick"):
                            status, out = await self._handle_tick(scope["method"], headers.get("authorization"))
                        else:
                            status, out = await self._handle(
                                scope["method"], scope["path"], headers.get("kairo-signature"), body, scope.get("query_string", b"")
                            )
                    except Exception:
                        if not self._closing:
                            raise
                        # Closed while it was answered (its store too): as before it.
                        status, out = 503, {"error": "closing"}
            data = json.dumps(out).encode()
            if len(data) > self._max_body_bytes:
                status, data = 502, b'{"error":"response body too large"}'
            await send({"type": "http.response.start", "status": status, "headers": [(b"content-type", b"application/json")]})
            await send({"type": "http.response.body", "body": data})

        return app

    async def _handle_tick(self, method: str, authorization: str | None) -> tuple[int, Any]:
        if self._closing:
            return 503, {"error": "closing"}
        if not self._tick_secret or not self.suspend:
            return 404, {"error": "no such path"}
        if method not in ("GET", "POST"):
            return 405, {"error": "GET or POST"}
        if not hmac.compare_digest((authorization or "").encode(), f"Bearer {self._tick_secret}".encode()):
            return 401, {"error": "bad token"}
        return 200, {"next": await self.tick()}

    async def _handle(self, method: str, path: str, signature: str | None, body: bytes, query: bytes | str = b"") -> tuple[int, Any]:
        if self._closing:
            # Closed (its store too): the caller tries again, or another
            # process takes the step up when its lease expires.
            return 503, {"error": "closing"}
        if method != "POST":
            return 405, {"error": "POST only"}
        if not self._secret:
            return 500, {"error": "no secret configured"}
        try:
            verify(self._secret, body, signature)
        except SignatureError as e:
            return 401, {"error": str(e)}
        m = json.loads(body)
        if path.endswith("/callback"):
            if not hasattr(self.backend, "complete"):
                return 501, {"error": "no embedded runtime here"}
            # A callback without the generation (made before them) applies to
            # no run: its step's lease expires, and it is taken up (ADR 0097).
            q = urllib.parse.parse_qs(query.decode() if isinstance(query, bytes) else query)
            gen = (q.get(CALLBACK_GENERATION_PARAM) or [""])[0]
            try:
                await self.backend.complete(m["run_id"], m["act"], m["attempt"], _from_wire(m["result"]), **_gen_kw(generation=gen))
            except StaleRunError:
                return 404, {"error": "no such run: the outcome is for an earlier run of the id, or for none known"}
            if self.suspend:
                await self._settle()
                await self._wake_up()
            return 200, {"ok": True}
        if not path.endswith("/action"):
            return 404, {"error": "no such path"}
        a = self._actions.get(m.get("action", ""))
        if a is None:
            return 404, {"error": f"no action {m.get('action')} here"}

        async def run() -> tuple[dict[str, Any], bool]:
            ctx = TaskContext(lambda _d: None)
            try:
                out = await asyncio.to_thread(a.handler, m.get("input"), ctx)
                if inspect.isawaitable(out):
                    out = await out
                return _to_wire(Result(output=out, weight=ctx._weight))
            except Exception as e:
                result = _failure(e)
                result.weight = ctx._weight
                return _to_wire(result)

        if not a.async_:
            # An unknown outcome: 502, which the caller takes as unknown.
            result, unknown = await run()
            return (502 if unknown else 200), result

        # Answer now; run after, and send the outcome to the callback.
        async def work() -> None:
            result, unknown = await run()
            if unknown:
                return  # no callback: the lease expires and the step is taken up
            cb = json.dumps({"run_id": m["run_id"], "act": m["act"], "attempt": m["attempt"], "result": result}).encode()
            try:
                check_url(m["callback"], self._allow_insecure)
                await asyncio.to_thread(
                    post,
                    m["callback"],
                    cb,
                    ca=self._ca,
                    headers={"Kairo-Signature": sign(self._secret or "", cb)},
                    max_body_bytes=self._max_body_bytes,
                )
            except (OSError, ValueError) as e:
                # A lost callback: the lease expires and the step is taken up.
                self._logger.warning("kairo: action %s: its callback: %s", m.get("action"), e)

        fut = asyncio.ensure_future(work())
        self._background.add(fut)
        fut.add_done_callback(self._background.discard)
        if self._wait_until is not None:
            self._wait_until(fut)
        return 202, {"accepted": True}

    async def run(
        self,
        name: str,
        input: Any = None,
        *,
        id: str | None = None,
        meta: dict[str, Any] | None = None,
        parent: str | None = None,
    ) -> Any:
        """Runs workflow name as execution id, or resumes it: calls that
        finished return their recorded results. Returns its result.

        In wait mode, with the embedded runtime, the workflow is driven in
        the background, by this process or by whichever process drives it
        now (ADR 0059). In wait mode, a caller that stops waiting (its task
        cancelled, or timed out: asyncio.timeout, asyncio.wait_for) gets
        StoppedError, as does one waiting when the process closes; the
        workflow is not cancelled and goes on. In suspend mode it is driven
        here until it waits: Suspended. meta is kept with a new workflow
        (its info's "meta", list).

        A run of id that exists is checked with this request first (ADR
        0099): of another workflow or input, RequestMismatchError; one that
        cannot be checked, RequestUnverifiableError; nothing of it changes.
        Joined, it goes on with its own version and input; its result is that
        run's, or (its tree removed meanwhile, another run of the id there)
        none: ResultLostError. One that has not finished, of a call-id rule
        version this SDK does not know (ADR 0101), is not joined:
        CallIdRuleError at once, in either mode (result still waits for it).
        An input that is not JSON, or has no canonical form (NaN, a key
        twice, ...), is not submitted."""
        generated = not id
        id = id or ""
        try:
            id, token, actual_parent, gen, value = await self._begin(name, input, id, meta, parent, generated)
            if self.suspend:
                try:
                    return await self._drive(id, name, value, actual_parent, token, gen)
                except _DrivenElsewhere as e:
                    raise Suspended(str(e)) from None
                except StaleRunError as e:
                    raise _lost_run(id, e) from None
            # kairod: driven here, as the caller waits.
            if self._rt is None:
                return await self._drive(id, name, value, actual_parent, 0, gen)
            self._drive_background(id, name, value, actual_parent, token, gen)
            return await self._run_result(id, gen)
        except asyncio.CancelledError:
            if self.suspend:
                raise
            raise StoppedError(f"workflow {id}: stopped waiting for it") from None
        finally:
            await self._wake_up()

    async def submit(
        self,
        name: str,
        input: Any = None,
        *,
        id: str | None = None,
        meta: dict[str, Any] | None = None,
        parent: str | None = None,
    ) -> str:
        """Starts workflow name and returns its id once the start is recorded,
        without waiting for it (ADR 0059): result(id) gives its result, from
        any process. In wait mode it is driven in the background; in suspend
        mode it is driven here until it waits (what it comes to is recorded:
        nothing is raised). The id is an idempotency key, as in run, and a
        run of it is checked with this request (ADR 0099) and its call-id
        rule version (ADR 0101) as in run."""
        id, token, actual_parent, gen, value = await self._begin(name, input, id or "", meta, parent, not id)
        if not self.suspend:
            self._drive_background(id, name, value, actual_parent, token, gen)
            return id
        try:
            await self._drive(id, name, value, actual_parent, token, gen)
        except Exception:
            pass
        await self._wake_up()
        return id

    async def result(self, id: str) -> Any:
        """Workflow id's result once it has finished. In wait mode it waits;
        a caller that stops waiting (its task cancelled, or timed out), or
        the process closing, gets StoppedError (the workflow goes on). In
        suspend mode it does not wait: Suspended while the workflow has not
        finished."""
        return await self._result_of(id, "")

    async def _run_result(self, id: str, gen: str) -> Any:
        """What run gives in wait mode, of the run its start made or checked
        the request with (gen, embedded): its result, not that of a run of
        the id made after it (ADR 0097, 0099): ResultLostError then."""
        try:
            return await self._result_of(id, gen)
        except StaleRunError as e:
            raise _lost_run(id, e) from None

    async def _result_of(self, id: str, gen: str) -> Any:
        """result of the run of id of generation gen (embedded; "": the run
        of id now): StaleRunError if it is no longer there."""
        rt = self._rt if gen else None
        if self.suspend:
            info = await (rt.get_gen(id, gen) if rt is not None else self.backend.get(id))
            if not finished(info):
                raise Suspended(f"workflow {id} has not finished")
            return _done(id, info)
        life = self._life_future()
        waiter = asyncio.ensure_future(rt.wait(id, gen=gen) if rt is not None else self.backend.wait(id))
        try:
            await asyncio.wait({waiter, life}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            waiter.cancel()
            raise StoppedError(f"workflow {id}: stopped waiting for it") from None
        if not waiter.done():
            waiter.cancel()
            raise StoppedError(f"workflow {id}: stopped waiting for it (the process closes)")
        return _done(id, waiter.result())

    async def list(
        self,
        *,
        workflow: str | None = None,
        status: str | None = None,
        since: int | datetime.datetime | None = None,
        until: int | datetime.datetime | None = None,
        after: str | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """Workflows started here or elsewhere (root runs: not child
        workflows, not calls), in the order they were created (ADR 0059): of
        workflow, in status, created in [since, until) (unix ms or datetime),
        after the run after, at most limit. Each with its "meta",
        "created_at" and "updated_at" (unix ms)."""
        return await self.backend.list(workflow=workflow, status=status, since=_ms(since), until=_ms(until), after=after, limit=limit)

    async def children(self, id: str) -> list[dict[str, Any]]:
        """Runs made directly by id: calls, waits and child workflows."""
        return await self.backend.children(id)

    async def progress(self, id: str) -> RunProgress:
        """Workflow id's tree (it and every run under it: its calls, waits and
        child workflows), each run with its recorded events (ADR 0088): the
        attempts, their outcomes, steps whose process stopped. Only what was
        recorded; it changes nothing. The embedded runtime only; KairoError
        404 if there is no such run."""
        if self._rt is None:
            raise RuntimeError("reading progress needs the embedded runtime")
        tree = await self._rt.tree(id)
        if tree is None:
            raise KairoError(404, f"no run {id}")
        return RunProgress(id, [progress_run(info, events) for info, events in tree])

    async def replay(self, id: str) -> ReplayResult:
        """Evaluates an existing embedded code workflow using saved terminal
        call records only. It does not run actions or child workflows,
        advance waits, acquire a drive, or change any run."""
        if self._rt is None:
            raise RuntimeError("record-only replay needs the embedded runtime")
        root = await self._rt.row(id)
        run = run_info(root)
        if run.get("plan") != PLAN_WORKFLOW:
            raise ValueError(f"run {id} is not a code workflow")
        saved = _workflow_of(run.get("input"))
        if saved is None:
            raise ValueError(f"workflow {id} has no saved workflow input")
        fn = self._fn_for(saved[0], saved[1])
        if fn is None:
            raise _NotHere(saved[0], saved[1])
        try:
            # Evaluated with the call-id rule version the run started with
            # (ADR 0101): one unknown here, not at all.
            check_call_id_rule(id, run.get("input"))
        except CallIdRuleError as e:
            at = ReplayCall(id, "workflow", saved[0], e.kind, saved[2], None, str(e))
            return ReplayResult(run, [], "boundary", error=e, boundary=at)
        drive = _ReplayDrive(self._rt.store, id, root.generation)
        ctx = Context(self, id, replay=drive)
        output: Any = None
        error: BaseException | None = None
        try:
            output = await _call(fn, ctx, saved[2])
        except asyncio.CancelledError:
            raise
        except BaseException as e:
            error = e
        # A call reached in parallel with the one the evaluation stopped at
        # (asyncio.gather) may still be read: its record is in the outcome.
        await drive.settled()
        if drive.fatal is not None:
            raise drive.fatal
        if drive.boundary is not None:
            return ReplayResult(
                run,
                list(drive.calls),
                "boundary",
                error=ReplayBoundaryError(drive.boundary, drive.cause),
                boundary=drive.boundary,
            )
        if error is not None:
            return ReplayResult(run, list(drive.calls), "failed", error=error)
        return ReplayResult(run, list(drive.calls), "completed", output=output)

    async def _begin(
        self, name: str, input: Any, id: str, meta: dict[str, Any] | None, requested_parent: str | None = None,
        generated: bool = False,
    ) -> tuple[str, int, str | None, str, Any]:
        """Makes workflow name's run as id (or finds it; generated: a new id
        for it, tried again while one is found taken). A new one is leased to
        this process to drive, in the same transaction: its token (0: it
        existed, or no leases here). Returns the id, the token, its parent,
        its generation (embedded, ADR 0097; "" on kairod) and the input as
        made JSON once (ADR 0099).

        Embedded, a run of the id found is checked with this request first,
        in the transaction that finds it (ADR 0099): refused, nothing of it
        changes. It is driven with its own input, not this one (_run_as reads
        it from its row)."""
        version = self._current_version(name)
        if version is None:
            raise KeyError(f"no workflow {name}")
        # Made JSON once: the request a run of the id was started for is
        # checked with this text (ADR 0099), not the call ids' rounded form.
        # An input with no canonical form is not submitted.
        text, value = json_once(input)
        rt = self._rt
        q = new_request(REQUEST_WORKFLOW, name, None, text) if rt is not None else None
        await self._plan_workflow()
        workflow_in = _workflow_input(name, version, value, requested_parent is not None)
        # Made under the parent's run now, and only under it (ADR 0097): a
        # drive lease set on the parent as this one settles is that run's.
        # Read only: a parent made before generations is given one only if a
        # run is to be made under it, not for a request a run there now
        # refuses (ADR 0099).
        parent_gen, need_parent_gen = await self._parent_generation(requested_parent) if requested_parent is not None else ("", False)
        for _ in range(_GENERATED_ID_ATTEMPTS if generated else 1):
            if generated:
                id = str(uuid.uuid4())
            token = new_token() if rt is not None or isinstance(self.backend, HttpBackend) else 0
            # A generated id found taken is another's: tried again, not checked.
            identity: dict[str, Any] = (
                {"request": q, "check": not generated, "submitted": True, "need_parent_gen": need_parent_gen} if rt is not None else {}
            )

            async def start(identity: dict[str, Any], parent_gen: str) -> dict[str, Any]:
                return await self.backend.run(
                    PLAN_WORKFLOW,
                    workflow_in,
                    run_id=id,
                    vars={"started_at": self._now()},
                    parent=requested_parent,
                    guard_parent=requested_parent is not None,
                    workflow=name,
                    meta=meta,
                    drive=token,
                    **identity,
                    **_gen_kw(parent_gen=parent_gen),
                )

            try:
                try:
                    started = await start(identity, parent_gen)
                except ParentGenerationNeeded:
                    # No run of the id: the parent is given its generation,
                    # and the run made under it.
                    assert rt is not None and requested_parent is not None
                    parent_gen = await rt.ensure_generation(requested_parent)
                    need_parent_gen = False
                    started = await start(dict(identity, need_parent_gen=False), parent_gen)
            except StaleRunError:
                if requested_parent is None:
                    raise
                # The parent's id is another run's now.
                raise ParentUnavailableError(f"parent {requested_parent}: it is another run of its id now") from None
            # Of the run made or found: the embedded runtime's (ADR 0097), or
            # kairod's (ADR 0103). Its result is that run's, not a later
            # run's of the id.
            gen = started.get("generation") or ""
            if generated and started.get("existing"):
                continue
            if not started.get("existing"):
                return id, token, requested_parent, gen, value
            if rt is not None:
                try:
                    info = await rt.get_gen(id, gen)
                except StaleRunError as e:
                    raise _lost_run(id, e) from None
            else:
                info = await self.backend.get(id, input=True)
                _of_kairod_gen(id, info, gen)
            if not finished(info):
                # Joined to drive it: a run of a call-id rule version unknown
                # here is refused at once, and nothing of it changes (ADR
                # 0101). A finished one's result is taken as it is.
                check_call_id_rule(id, info.get("input"))
            actual_parent = info.get("parent")
            if requested_parent is not None and requested_parent != actual_parent:
                raise ParentUnavailableError(
                    f"parent {requested_parent}: run {id} already belongs to parent {actual_parent!r}"
                )
            if actual_parent is not None and not finished(info):
                try:
                    p = await self.backend.get(actual_parent)
                except KairoError as e:
                    if e.status == 404:
                        raise ParentUnavailableError(f"parent {actual_parent}: it does not exist") from None
                    raise
                if p.get("plan") != PLAN_WORKFLOW or not p.get("workflow"):
                    raise ParentUnavailableError(f"parent {actual_parent}: it is not a workflow")
                if finished(p):
                    raise ParentUnavailableError(f"parent {actual_parent}: it has finished")
            return id, 0, actual_parent, gen, value
        raise RuntimeError(f"kairo: generating id: {_GENERATED_ID_ATTEMPTS} consecutive collisions")

    async def _parent_generation(self, id: str) -> tuple[str, bool]:
        """The generation of parent run id now, read only ("": none), and
        whether it has none yet: one made before generations is given one
        only if a run is to be made under it (ADR 0097, 0099). On kairod,
        kairod's: a run attached under it from outside is made or reached
        under the parent run of now (ADR 0103)."""
        rt = self._rt
        if rt is None:
            if not isinstance(self.backend, HttpBackend):
                return "", False
            try:
                p = await self.backend.get(id)
            except KairoError as e:
                if e.status != 404:
                    raise
                return "", False  # a parent that is not there is refused by kairod
            return p.get("generation") or "", False
        row = await rt.store.get(id)
        if row is None:
            return "", False
        return row.generation, not row.generation

    async def _current_gen(self, id: str) -> str:
        """The generation of the run of id now ("": none, or on kairod), given
        one first if it was made before generations (ADR 0097)."""
        rt = self._rt
        if rt is None:
            return ""
        row = await rt.store.get(id)
        if row is None:
            return ""
        return row.generation or await rt.ensure_generation(id)

    async def _read(self, id: str, input: bool = False) -> tuple[dict[str, Any], str, str]:
        """Run id as the backend gives it, and, embedded, its generation and
        its parent's (ADR 0097)."""
        if self._rt is None:
            return await self.backend.get(id, input=input), "", ""
        row = await self._rt.row(id)
        return run_info(row), row.generation, row.parent_generation

    async def _drive(self, id: str, name: str, input: Any, parent: str | None, token: int, gen: str = "") -> Any:
        """Runs workflow id's function here, holding its drive lease (ADR
        0059): token is the lease set with its start, or 0 to claim it now.
        What it leaves: nothing when it finished (the lease ends with it), no
        lease when it waits (suspend mode: what it waits for drives it on),
        an expired lease when it stopped otherwise (a tick takes it up).

        Embedded, gen is the generation of the run of id to drive ("": the run
        of id now; ADR 0097): what the drive changes, it changes of that run
        only. On kairod, gen is the generation kairod gave ("": any): neither
        the result nor the drive of a later run of the id is this one's (ADR
        0103)."""
        rt = self._rt
        if rt is None:
            return await self._drive_held(id, name, input, parent, token, gen)
        if not gen:
            gen = await self._current_gen(id)
        # A request to drive it on meanwhile is kept for its end.
        self._driving_ids[_drive_key(id, gen)] += 1
        rt.driving(id, True)
        try:
            return await self._drive_held(id, name, input, parent, token, gen)
        finally:
            rt.driving(id, False)
            self._let_drive_go(id, gen)

    async def _drive_held(self, id: str, name: str, input: Any, parent: str | None, token: int, gen: str) -> Any:
        rt = self._rt
        remote = self.backend if isinstance(self.backend, HttpBackend) else None
        claim: dict[str, Any] | None = None
        if remote is not None:
            info = await self.backend.get(id, input=True)
            _of_kairod_gen(id, info, gen)
            if finished(info):
                return _done(id, info)
            try:
                claim = await remote.claim(self._supported_workflows(), id, 0 if self.suspend else 60_000)
            except ResumeExpiredError as e:
                # Past kairod's retention: not driven, nothing failed (ADR
                # 0105). Reported as a stuck drive is; the caller can tell why.
                self._report_stuck(id, e)
                if self.suspend:
                    raise _suspended_for(e) from e
                raise StoppedError(f"workflow {id}: stopped: {e}") from e
            if claim is None:
                raise _DrivenElsewhere(f"workflow {id} is driven by another process")
            if gen and (claim["run"].get("generation") or "") != gen:
                # Not the run kairod made or checked the request with: handed
                # back. That run gone, its result is lost; there still, the
                # claim is the stale one.
                await remote.release(claim, True)
                _of_kairod_gen(id, await self.backend.get(id), gen)
                raise StaleRunError(f"workflow {id}: the work is for an earlier run of the same id")
        external = self.suspend and parent is not None  # unless its row tells otherwise
        if rt is not None and token == 0:
            info = await rt.get_gen(id, gen)  # the run driven, not one of the id after it
            if finished(info):
                return _done(id, info)
            w = _workflow_of(info.get("input"))
            if w is not None and self._fn_for(w[0], w[1]) is None:
                raise _NotHere(w[0], w[1])  # not claimed: another process's
            external = external and externally_attached(info.get("input"))
            token = new_token()
            try:
                claimed = await rt.claim_drive(id, token, gen)
            except BaseException:
                # Claimed all the same, maybe: that lease expires, not renewed.
                if external:
                    self._redrive_later(id)
                raise
            if not claimed:
                raise _DrivenElsewhere(f"workflow {id} is driven by another process")
        drive: Drive | None = None
        if rt is not None:
            drive = Drive(id, gen, child=parent is not None)
        try:
            # The embedded generation of the run driven; on kairod, the run
            # claimed (driven) is checked with what it reads.
            return await self._run_as(name, input, id, parent, gen=gen if rt is not None else "", driven=(claim["run"].get("generation") or "") if claim is not None else "", drive=drive)
        except BaseException as e:
            if (self._draining or self._closing) and remote is not None and claim is not None:
                await remote.release(claim, True)
                claim = None
                raise StoppedError(f"workflow {id}: not driven here any more") from e
            if drive is not None and drive.failed is not None and isinstance(e, Suspended):
                e = drive.failed  # the function gave the end of another branch
            if is_workflow_retry(e):
                if remote is not None:
                    # Ready again at once after a transient error; after a
                    # stop for good, once something happens to the workflow.
                    retry = not _stops_drive(e)
                    await remote.release(claim, retry)
                    claim = None
                    # A drive that stopped for good was reported (run.stuck):
                    # it is not retried, and is not logged as if it were.
                    if retry:
                        self._logger.warning("kairo: workflow %s: retrying after a transient error: %s", id, e)
                    stopped = _drive_stop_of(e)
                    if self.suspend:
                        if stopped is not None:
                            raise _suspended_for(stopped) from e
                        raise Suspended(f"workflow {id}: suspended after a transient error") from e
                    if not retry:
                        raise StoppedError(f"workflow {id}: stopped: {e}") from e
                    raise StoppedError(f"workflow {id}: stopped for a transient error") from e
                retry_at = self._now() + rt.lease
                try:
                    retry_at = await rt.retry_drive(id, token, gen)
                except Exception as ee:
                    self._logger.warning("kairo: workflow %s: handing it over for retry: %s", id, ee)
                if not _stops_drive(e):
                    self._logger.warning("kairo: workflow %s: retrying after a transient error at %s: %s", id, retry_at, e)
                if self.suspend:
                    if external and not _stops_drive(e):
                        self._redrive_later(id)
                    stopped = _drive_stop_of(e)
                    if stopped is not None:
                        # Stopped at a call or child made for another request
                        # (ADR 0099), at a workflow of a call-id rule version
                        # unknown here (ADR 0101), or at a call whose result
                        # is lost: the caller can tell why.
                        raise _suspended_for(stopped) from e
                    raise Suspended(f"workflow {id}: suspended after a transient error") from e
                raise
            if drive is not None:
                # Another drive of it here has the lease from now on, or had
                # it: the token tells what settled during the later one only.
                beside = self._driving_ids[_drive_key(id, gen)] > 1
                resume = not isinstance(e, Suspended) or drive.unread or drive.cut or beside
                await rt.leave_drive(id, token, resume, gen)
                if drive.unread:
                    self._redrive(id)
            if remote is not None and claim is not None:
                await remote.release(claim, isinstance(e, StoppedError))
                claim = None
            raise
        finally:
            if remote is not None and claim is not None:
                await remote.release(claim)

    def _drive_background(self, id: str, name: str, input: Any, parent: str | None, token: int, gen: str = "") -> None:
        """Wait mode: drives workflow id in the background, unless this process
        drives it already. gen: the generation of the run of id (ADR 0097): a
        drive here of an earlier run of the id does not keep it from being
        driven."""
        key = _drive_key(id, gen)
        if key in self._owned or self._closing:
            return
        self._owned.add(key)

        async def go() -> None:
            try:
                await self._drive(id, name, input, parent, token, gen)
            except (_DrivenElsewhere, StoppedError, Cancelled, _NotHere):
                pass  # stopped, cancelled, driven elsewhere, or of a version not here: nothing to do here
            except Exception as e:
                if not is_workflow_retry(e):
                    self._logger.warning("kairo: workflow %s: %s", id, e)
            finally:
                self._owned.discard(key)

        fut = asyncio.ensure_future(go())
        self._drives.add(fut)
        fut.add_done_callback(self._drives.discard)

    async def _lost_drive(self, lease: LeaseRow) -> None:
        """Takes up workflow lease.run, whose driver stopped: its drive lease expired (ADR 0059)."""
        rt = self._rt
        assert rt is not None
        row = await rt.store.get(lease.run)
        if row is None or row.plan != PLAN_WORKFLOW or row.status in DONE or row.generation != lease.generation:
            # Nothing left to drive; or the lease is an earlier run's of the id
            # (ADR 0097).
            await rt.end_drive(lease.run, lease.attempt, False, lease.owner, lease.generation)
            return
        info = run_info(row)
        w = _workflow_of(info.get("input"))
        if w is None:
            return
        if externally_attached(info.get("input")) and (lease.owner or lease.attempt):
            # An external re-submission is this workflow's replay reach. A
            # lease left for a run that settled is not that: the process it
            # settled in would have driven the workflow on (ADR 0107).
            await rt.end_drive(lease.run, lease.attempt, False, lease.owner, lease.generation)
            return
        if self._fn_for(w[0], w[1]) is None:
            raise _NotHere(w[0], w[1])  # another process's
        if self.suspend:
            self._redrive(lease.run)
            return
        self._drive_background(lease.run, w[0], w[2], info.get("parent"), 0, lease.generation)

    async def signal(self, id: str, name: str, payload: Any = None) -> None:
        """Sends a signal to the first wait for it in workflow id that has not
        received one. A wait the workflow has not reached yet receives it when
        it does (ADR 0059, 0071): signals of one name go to its waits in order.
        LookupError: no such workflow."""
        await self.send_signal(id, name, payload)

    async def send_signal(
        self,
        id: str,
        name: str,
        payload: Any = None,
        *,
        only_if_waiting: bool = False,
        signal_id: str | None = None,
    ) -> SignalReceipt:
        """Atomically sends a signal and reports which wait accepted it.
        only_if_waiting refuses to keep an early signal (ADR 0064, 0071)."""
        rt = self._rt
        if rt is None and not hasattr(self.backend, "apply_signal"):
            raise RuntimeError("kairod does not support durable signal receipts")
        if signal_id is None:
            signal_id = str(uuid.uuid4())
        elif not signal_id or len(signal_id.encode()) > 256:
            raise ValueError("signal_id must be non-empty and at most 256 bytes")
        await self._plan(PLAN_WAIT + name, _wait_root(name))
        n = 0
        receipt: SignalReceipt | None = None
        while True:
            run_id = _call_id(id, PLAN_WAIT + name, None, n)
            try:
                row = await self.backend.get(run_id)
            except KairoError as e:
                if e.status != 404:
                    raise
                row = None
            if row is None:
                # This no-op transaction is the linearization point for
                # "not present now". A wait created first accepts it here.
                applied = (
                    {"applied": await rt.signal_applied(run_id, name, payload, _signal_meta(signal_id, False, only_if_waiting)), "early": False}
                    if rt is not None
                    else await self.backend.apply_signal(
                        run_id, name, payload, signal_id=signal_id, only_if_waiting=only_if_waiting
                    )
                )
                if applied.get("applied"):
                    receipt = SignalReceipt(run_id, n, bool(applied.get("early")))
                    break
                if only_if_waiting:
                    try:
                        workflow = await self.backend.get(id)
                    except KairoError as e:
                        if e.status == 404:
                            raise LookupError(f"no workflow {id}") from None
                        raise
                    if workflow.get("plan") != PLAN_WORKFLOW:
                        raise LookupError(f"no workflow {id}")
                    raise NotWaitingError(f"workflow {id} is not waiting for {name}")
                if not await self._signal_ahead(id, name, run_id, payload, signal_id):
                    continue  # a concurrent wait or signal made this number
                receipt = SignalReceipt(run_id, n, True)
                break
            if finished(row):
                early = _recorded_signal(row.get("output"), payload, signal_id, only_if_waiting)
                if early is not None:
                    receipt = SignalReceipt(run_id, n, early)
                    break
                n += 1
                continue
            applied = (
                {"applied": await rt.signal_applied(run_id, name, payload, _signal_meta(signal_id, False, only_if_waiting)), "early": False}
                if rt is not None
                else await self.backend.apply_signal(
                    run_id, name, payload, signal_id=signal_id, only_if_waiting=only_if_waiting
                )
            )
            if applied.get("applied"):
                receipt = SignalReceipt(run_id, n, bool(applied.get("early")))
                break
            n += 1  # a concurrent signal, timeout or cancellation won
        if self.suspend:
            if self._rt is None:
                await self.backend.wait(receipt.run_id)
                await self.tick()
            else:
                await self._settle()
                await self._wake_up()
        assert receipt is not None
        return receipt

    async def _signal_ahead(self, id: str, name: str, run_id: str, payload: Any, signal_id: str) -> bool:
        """Makes wait run_id of workflow id, as the workflow will when it
        reaches it, with the signal applied in the same transaction."""
        try:
            wf = await self.backend.get(id)
        except KairoError as e:
            if e.status == 404:
                raise LookupError(f"no workflow {id}") from None
            raise
        if wf.get("plan") != PLAN_WORKFLOW:
            raise LookupError(f"no workflow {id}")
        if finished(wf):
            raise LookupError(f"workflow {id} has finished")
        # Made under the run of id now, and only under it (ADR 0097; on
        # kairod, ADR 0103).
        parent_gen = await self._rt.ensure_generation(id) if self._rt is not None else (wf.get("generation") or "")
        if self._rt is not None and not parent_gen:
            raise LookupError(f"no workflow {id}")  # removed meanwhile
        # Embedded, made with the request the wait's own is (ADR 0099); one
        # there is the wait's to check when the workflow reaches it.
        kw = (
            {"then": [{"kind": "signal", "name": name, "data": payload, "meta": _signal_meta(signal_id, True, False)}],
             "request": call_request(PLAN_WAIT + name, "null")}
            if self._rt is not None
            else {"initial_signal": {"name": name, "payload": payload, "signal_id": signal_id}}
        )
        r = await self.backend.run(PLAN_WAIT + name, {"in": None}, run_id=run_id, parent=id, **kw, **_gen_kw(parent_gen=parent_gen))
        return not r.get("existing")

    async def cancel(self, id: str) -> None:
        """Cancels workflow id: the calls it is waiting for are cancelled with it
        (suspend mode: it stops when it is driven next). Waits for the durable
        outcome; an already cancelled workflow is an idempotent success, while
        one already completed or failed raises RunSettledError (ADR 0061)."""
        # Stop this process's replay first, so a child cancellation cannot
        # make the function record a failure before the durable parent one.
        stop = self._stops_by_id.get(id)
        request = self._cancel_requests.get(id)
        created = request is None
        if request is None:
            request = asyncio.get_running_loop().create_future()
            self._cancel_requests[id] = request
        if stop is not None:
            _set(stop)
        settled = False
        try:
            await self._cancel_tree(id, "")
            info = await self.backend.wait(id)
            settled = True
            if info.get("status") != "cancelled":
                raise RunSettledError(f"workflow {id} is {info.get('status')}")
        finally:
            if created and not request.done():
                request.set_result(settled)
                if self._cancel_requests.get(id) is request:
                    self._cancel_requests.pop(id, None)

    async def resolve(self, call_id: str, output: Any = None) -> None:
        """Settles call call_id, stopped for review (blocked: a real step whose
        outcome was unknown) or with a real attempt out that cannot go on (its
        action is no longer real, ADR 0060), with the output it had: it did
        take effect. A normal review can also be settled over kairod."""
        await self._settle_call(call_id, output, None)

    async def resolve_failed(self, call_id: str, message: str = "resolved as failed") -> None:
        """Settles call call_id as resolve does, as not done: it failed with message."""
        await self._settle_call(call_id, None, message or "resolved as failed")

    async def _settle_call(self, call_id: str, output: Any, error: str | None) -> None:
        resolve = getattr(self.backend, "resolve", None)
        if resolve is None:
            raise RuntimeError("resolve is not supported by this backend")
        await resolve(call_id, output, error)
        if self.suspend:
            if isinstance(self.backend, HttpBackend):
                await self.tick()
            else:
                await self._settle()
                await self._wake_up()

    async def _run_as(self, name: str, input: Any, id: str, parent: str | None = None, up: Context | None = None,
                      gen: str = "", parent_gen: str = "", text: str | None = None, driven: str = "", drive: Drive | None = None) -> Any:
        """Drives workflow id here. parent: the workflow that made it, if any;
        up, its context when it runs inside it (a child workflow). Embedded,
        gen is the generation of the run of id to drive ("": the run of id
        now), and parent_gen that of the parent run driven, for a child
        workflow it reaches (ADR 0097).

        driven, on kairod: the generation of the run kairod gave this process
        to drive (its claim). That run is found as it is, not submitted
        again: a submission naming the parent without its generation would
        reach it by the parent's id, were it unreached again by a restart
        (ADR 0103).

        drive, embedded: the drive lease it is driven under, unless up's is
        (ADR 0107)."""
        # What _run_as_reached marked reached: (id, the parent run's
        # generation); and the reach its start publishes, once committed.
        reached: list[tuple[str, str]] = []
        marks: list[ReachMark] = []
        try:
            return await self._run_as_reached(name, input, id, parent, up, gen, parent_gen, reached, marks, text, driven, up._drive if up is not None else drive)
        finally:
            if self._rt is not None:
                for run_id, made_under in reached:
                    self._rt.reach(run_id, made_under, False)
                for m in marks:
                    self._rt.reads_now(m)
                    if m.on:
                        self._rt.reach(m.run_id, m.gen, False)

    def _action_has_effect(self, action: str) -> bool:
        """Whether action acts outside: not unprotected, or not declared here (ADR 0084)."""
        if action in BUILTIN:
            return False
        a = self._actions.get(action)
        return a is None or a.effect != "unprotected"

    def _has_effect(self, workflow: str, r: dict[str, Any]) -> bool:
        """Whether recorded child r of workflow is a call with an effect (ADR 0084, decision 4)."""
        rid = r.get("run_id", "")
        # Only runs the workflow's calls made: <workflow>/<24 hex>.…
        if not rid.startswith(workflow + "/") or not _CALL_ID.match(rid[len(workflow) + 1 :]):
            return False
        plan = r.get("plan") or ""
        if plan == PLAN_WORKFLOW:
            return not externally_attached(r.get("input"))
        if not plan.startswith(PLAN_CALL):
            return False
        return self._action_has_effect(plan[len(PLAN_CALL) :])

    def _report_stuck(self, run_id: str, error: Exception) -> None:
        """Logs and observes a workflow that cannot go on now."""
        if self._rt is not None:
            self._rt._record_stuck(run_id, error)
            return
        self._logger.warning("kairo: run %s cannot go on: %s", run_id, error)
        if self._observer is not None:
            observe(self._observer, self._logger, self._now, Observation(RUN_STUCK, run_id=run_id, error=str(error)))

    async def _run_child_as(self, name: str, input: Any, id: str, parent: str, up: Context, text: str = "") -> Any:
        """Child workflow id of up's: input, the value of JSON text text (made
        once, ADR 0099)."""
        if not isinstance(self.backend, HttpBackend):
            return await self._run_as(name, input, id, parent, up, parent_gen=up.gen, text=text)
        current = self._current_version(name)
        if current is None:
            raise KeyError(f"no workflow {name}")
        await self._plan_workflow()
        started = await self.backend.run(
            PLAN_WORKFLOW,
            _workflow_input(name, current, input),
            run_id=id,
            vars={"started_at": self._now()},
            parent=parent,
            drive=new_token(),
            **_gen_kw(parent_gen=up.kairod_gen),
        )
        try:
            # Of the child run kairod made or checked: not a later run of its
            # id (ADR 0103).
            return await self._drive(id, name, input, parent, 0, started.get("generation") or "")
        except ResultLostError as e:
            if e.of_call or e.run_id != id:
                raise
            # The child's own result is lost: to its parent, a call's (ADR
            # 0099): the parent is not failed, and the child not run again.
            raise _lost_call_result(id, parent, "child workflow", getattr(e, "_why", "") or "it finished, but kairo no longer keeps its result") from e

    async def _run_as_reached(self, name: str, input: Any, id: str, parent: str | None = None, up: Context | None = None,
                              gen: str = "", parent_gen: str = "", reached: list[tuple[str, str]] | None = None,
                              marks: list[ReachMark] | None = None, text: str | None = None, driven: str = "",
                              drive: Drive | None = None) -> Any:
        current = self._current_version(name)
        if current is None:
            raise KeyError(f"no workflow {name}")
        await self._plan_workflow()
        rt = self._rt
        # A child workflow the parent's replay reaches (embedded, gen not
        # given) is made for this request, or found and checked with it: one
        # started for another is neither driven nor its result used (ADR
        # 0099). Reached by the parent's replay once checked, or made: its
        # reach is published once that transaction committed (ADR 0062).
        identity: dict[str, Any] = {}
        mark: ReachMark | None = None
        if rt is not None and not gen:
            if text is None:
                text, input = json_once(input)
            identity = {"request": new_request(REQUEST_WORKFLOW, name, None, text), "check": True}
            if parent is not None:
                mark = up._mark(id, parent_gen) if up is not None else ReachMark(id, parent_gen)
                identity["reach"] = mark
                if marks is not None:
                    marks.append(mark)
        # A new run starts with the current version; one that exists goes on
        # with the version it started with (ADR 0060). On kairod, a run given
        # to drive here exists, and is not submitted again (ADR 0103).
        started: dict[str, Any] = {"run_id": id, "existing": True}
        if rt is not None or not driven:
            started = await self.backend.run(
                PLAN_WORKFLOW,
                _workflow_input(name, current, input),
                run_id=id,
                vars={"started_at": self._now()},
                parent=parent,
                workflow=name,
                **identity,
                # Of a run of the id (gen given): found only if it is still
                # there, as that run; none is made for it (ADR 0097).
                **_gen_kw(parent_gen=parent_gen, existing_gen=gen),
            )
        if rt is not None and not gen:
            # Made, or checked (and, made before generations, given one in
            # the same transaction).
            gen = started.get("generation") or ""
        info, run_gen, run_parent_gen = await self._read(id, input=True)
        if rt is not None and (run_gen != gen or (parent_gen and run_parent_gen != parent_gen)):
            raise StaleRunError(f"workflow {id}: the work is for an earlier run of the same id")
        # On kairod, the run of id now is the run given to drive here, or the
        # drive is for an earlier run of the id.
        if rt is None and driven and (info.get("generation") or "") != driven:
            raise StaleRunError(f"workflow {id}: the work is for an earlier run of the same id")
        if rt is not None and parent is not None and reached is not None and mark is None:
            # A drive of a child run: reached, as a child of the parent run it
            # was made under (ADR 0062, 0097). One the parent's replay reached
            # was published as it was checked.
            rt.reach(id, run_parent_gen, True)
            reached.append((id, run_parent_gen))
        if finished(info):
            return _done(id, info)
        # Driven with the workflow, version and input it started with, whoever
        # drives it, embedded or on kairod: not the input of a submission that
        # found it, even when the saved one cannot be read (ADR 0099, decision 1).
        w = _workflow_of(info.get("input")) if "input" in info else None
        if w is None:
            raise RuntimeError(f"kairo: workflow {id} has no saved workflow input")
        name, version, input = w
        fn =self._fn_for(name, version)
        if fn is None:
            raise _NotHere(name, version)
        try:
            # Driven with the call-id rule version it started with, read from
            # its own start record (a child's, not its parent's), before
            # anything of it is made (ADR 0101).
            check_call_id_rule(id, info.get("input"))
        except CallIdRuleError as e:
            if up is not None:
                raise  # stops the drive of the parent that reached it (Context.workflow)
            # Nothing is made, and the workflow is not failed: the drive is
            # given up, as one that left its record (ADR 0063, 0084).
            self._report_stuck(id, e)
            raise WorkflowRetryError(str(e)) from e
        if rt is not None and mark is not None and self.suspend:
            # A drive lease of its own, expired, asked for a replay to reach
            # it: this one, which has read nothing yet (ADR 0107).
            lease = rt.take_unreached(id)
            if lease is not None:
                await rt.end_drive(lease.run, lease.attempt, False, lease.owner, lease.generation)
        # (Whether its calls' records may be gone is kairod's to judge, by its
        # own retention and clock, as it gives the drive and makes each call:
        # ADR 0105. The embedded runtime keeps them while it runs, ADR 0054.)
        # Set when the workflow stops being driven here: cancelled in kairo
        # (its run, or a workflow above it), or the process closes. Only when
        # cancelled are its calls cancelled; otherwise the workflow goes on
        # later.
        stop: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._stops.add(stop)
        self._drives_idle.clear()
        self._stops_by_id[id] = stop
        if id in self._cancel_requests or self._tree_cancellations.get(id, 0) > 0:
            _set(stop)
        if self._closing:
            _set(stop)
        unlink: Callable[[], None] | None = None
        if up is not None:
            if up._stop.done():
                _set(stop)
            else:

                def follow(_: Any) -> None:
                    _set(stop)

                up._stop.add_done_callback(follow)
                unlink = lambda: up._stop.remove_done_callback(follow)  # noqa: E731
        me = {"cancelled": False}

        def cancelled() -> bool:
            return (
                me["cancelled"]
                or id in self._cancel_requests
                or self._tree_cancellations.get(id, 0) > 0
                or (up is not None and up.cancelled())
            )

        watcher: asyncio.Future[None] | None = None
        if not self.suspend:
            # The workflow's own run ends when it is cancelled: stop the calls.
            # (Suspended, a cancelled workflow stops when it is driven next.)
            async def watch() -> None:
                try:
                    r = await self.backend.wait(id)
                except Exception:
                    return
                if r.get("status") == "cancelled":
                    me["cancelled"] = True
                    _set(stop)

            watcher = asyncio.ensure_future(watch())
        self._driving_ids[_drive_key(id, gen)] += 1
        div = Divergence(id, lambda: self.backend.children(id), lambda r: self._has_effect(id, r))
        # On kairod, the generation of the run driven: its calls and children
        # are made and reached under it (ADR 0103).
        ctx = Context(self, id, stop, cancelled, div=div, gen=gen, kairod_gen=(info.get("generation") or "") if rt is None else "",
                      drive=drive)
        # A function that raises, at once or later, fails the workflow
        # (unless what it raises comes from a cancellation, ADR 0089); one
        # that does not stop when the workflow is cancelled or the process
        # closes is left behind.
        body = asyncio.ensure_future(_call(fn, ctx, input))
        body.add_done_callback(_quiet)
        try:
            try:
                await asyncio.wait({body, stop}, return_when=asyncio.FIRST_COMPLETED)
            except asyncio.CancelledError:
                # The caller stopped waiting: not driven here any more.
                _set(stop)
            if not body.done():
                body.cancel()
                request = self._cancel_requests.get(id)
                if request is not None:
                    if await request:
                        return await self._workflow_outcome(id, gen)
                    raise StoppedError(f"workflow {id}: not driven here any more")
                if cancelled():
                    # Cancelled with the workflow above it: so is its run.
                    if not me["cancelled"]:
                        try:
                            await self.backend.cancel(id, **_gen_kw(generation=gen))
                        except Exception:
                            pass
                    raise Cancelled(f"workflow {id} cancelled")
                raise StoppedError(f"workflow {id}: not driven here any more")
            if div.err is not None:
                # Left its record (ADR 0084), or reached a call or child made
                # for another request (ADR 0099): nothing more was made, and
                # no outcome is recorded, even if the workflow caught the
                # error. The drive is given up for a lease period, as for a
                # transient error (ADR 0063).
                _set(stop)
                self._report_stuck(id, div.err)
                raise WorkflowRetryError(str(div.err)) from div.err
            failed = False
            cause: BaseException | None = None
            value: Any = None
            try:
                value = body.result()
            except Suspended:
                raise  # goes on later
            except _NotHere:
                # A child workflow whose version is not here: this one is left
                # to another process, not failed (ADR 0060).
                raise
            except EffectWeakenedError:
                raise
            except StaleRunError:
                # Driven for an earlier run of the id: it changes nothing of
                # the run of the id now (ADR 0097).
                raise
            except (Exception, asyncio.CancelledError) as e:
                if is_workflow_retry(e):
                    raise
                if stop.done():
                    request = self._cancel_requests.get(id)
                    if request is not None:
                        if await request:
                            return await self._workflow_outcome(id, gen, e)
                        raise StoppedError(f"workflow {id}: not driven here any more") from e
                    # Stopped (the process closes, the caller stopped waiting)
                    # or cancelled, at the same time as the function ended:
                    # with that, not with the error it ended with (a child
                    # stopped by the same close raises StoppedError into it).
                    if cancelled():
                        if not me["cancelled"]:
                            try:
                                await self.backend.cancel(id, **_gen_kw(generation=gen))
                            except Exception:
                                pass
                        raise Cancelled(f"workflow {id} cancelled") from e
                    raise StoppedError(f"workflow {id}: not driven here any more") from e
                # (A CancelledError here is not this driver's: the function's own.)
                failed, cause = True, e
            if failed:
                assert cause is not None
                _set(stop)
                if _caused_by_cancellation(cause):
                    # A cancellation the function did not catch cancels the
                    # workflow, from whichever process it came (ADR 0089).
                    await self._cancel_tree(id, gen)
                    return await self._workflow_outcome(id, gen, cause)
                error = str(cause) or type(cause).__name__
                await self._finish_workflow(id, gen, {"ok": False, "error": error}, mark)
                return await self._workflow_outcome(id, gen, cause, mark)
            _set(stop)
            await self._finish_workflow(id, gen, {"ok": True, "value": value}, mark)
            return await self._workflow_outcome(id, gen, mark=mark)
        finally:
            self._stops.discard(stop)
            if not self._stops:
                self._drives_idle.set()
            if self._stops_by_id.get(id) is stop:
                del self._stops_by_id[id]
            ctx._end()
            self._let_drive_go(id, gen)
            if unlink is not None:
                unlink()
            if watcher is not None:
                watcher.cancel()
            _set(stop)

    async def _cancel_tree(self, id: str, gen: str) -> None:
        """Cancels workflow id as a tree: its unfinished descendants deepest
        first, then it, then what was made meanwhile (ADR 0062). Idempotent.
        gen: the generation of the run of id driven ("": the run of id now;
        ADR 0097)."""
        while True:
            await self._settle_descendants(id, gen)
            try:
                await self.backend.cancel(id, **_gen_kw(generation=gen))
                break
            except ChildrenUnsettledError:
                pass
        await self._settle_descendants(id, gen)

    async def _finish_workflow(self, id: str, gen: str, payload: Any, mark: ReachMark | None = None) -> None:
        """Atomically finishes after the last descendant scan (ADR 0065). gen:
        the generation of the run of id driven (ADR 0097). mark: of the
        replay of its parent that drives it, and reads how it finished (None:
        driven on its own)."""
        if mark is not None and self._rt is not None:
            self._rt.reads(mark, settles=True)
        while True:
            await self._settle_descendants(id, gen)
            try:
                await self.backend.finish(id, payload, **_gen_kw(generation=gen))
                return
            except ChildrenUnsettledError:
                pass

    async def _workflow_outcome(
        self,
        id: str,
        gen: str = "",
        cause: BaseException | None = None,
        mark: ReachMark | None = None,
    ) -> Any:
        """Returns the durable outcome, even when cancellation beat the local
        workflow function (ADR 0061). Embedded, gen is the generation of the
        run of id driven: its outcome, not that of a run of the id made after
        it (ADR 0097): StaleRunError then."""
        try:
            info = await (self._rt.wait(id, gen=gen) if self._rt is not None and gen else self.backend.wait(id))
        except asyncio.CancelledError:
            raise StoppedError(f"workflow {id}: not driven here any more") from None
        if mark is not None:
            mark.unread = False
        return _done(id, info, cause)

    async def _children(self, parent: str) -> list[tuple[dict[str, Any], str, str]]:
        """Runs made by parent, each with its generation and its parent's
        (embedded, ADR 0097; "" on kairod)."""
        if self._rt is None:
            return [(c, "", "") for c in await self.backend.children(parent)]
        return [(run_info(r), r.generation, r.parent_generation) for r in await self._rt.store.children(parent)]

    async def _settle_descendants(self, id: str, gen: str = "") -> None:
        """Cancels unfinished descendants deepest first before their parent
        settles. Embedded, with gen (the generation of the run of id driven),
        only the runs made under that run (ADR 0097)."""
        while True:
            rows: list[dict[str, Any]] = []
            parent_gens: dict[str, str] = {}

            async def walk(parent: str, parent_gen: str) -> None:
                for child, child_gen, made_under in await self._children(parent):
                    if parent_gen and made_under != parent_gen:
                        continue  # made under an earlier run of the parent's id
                    await walk(child["run_id"], child_gen)
                    rows.append(child)
                    parent_gens[child["run_id"]] = parent_gen

            await walk(id, gen)
            marked = [row["run_id"] for row in rows if not finished(row)]
            for child in marked:
                self._tree_cancellations[child] = self._tree_cancellations.get(child, 0) + 1
                stop = self._stops_by_id.get(child)
                if stop is not None:
                    _set(stop)
            unfinished = 0
            try:
                for row in rows:
                    if finished(row):
                        continue
                    unfinished += 1
                    try:
                        await self.backend.cancel(row["run_id"], **_gen_kw(parent_generation=parent_gens[row["run_id"]]))
                    except ChildrenUnsettledError:
                        continue
                    await self.backend.wait(row["run_id"])
            finally:
                for child in marked:
                    n = self._tree_cancellations.get(child, 1) - 1
                    if n == 0:
                        self._tree_cancellations.pop(child, None)
                    else:
                        self._tree_cancellations[child] = n
            if not unfinished:
                return

    async def _call_run(self, plan: str, root: dict[str, Any] | None, input: Any, run_id: str,
                        parent: str | None = None, destination: str = "", parent_gen: str = "", text: str = "null",
                        up: Context | None = None) -> Any:
        """Runs call run_id of workflow parent (up: its context). parent_gen:
        the generation of the parent run driven (embedded, ADR 0097; on kairod, kairod's, ADR
        0103): the call is made, or resumed, under that run only. input is the value of JSON text text,
        the call's input made once (ADR 0099): its id, its digest, its row
        and its handler all have that text.

        Embedded, the call is made for its request, or found and checked
        with it: call ids do not tell all inputs apart (ADR 0099). One made
        for another request is refused (RequestRefusedError): neither it
        goes on nor its result is used. Reached by this replay once it is
        checked, or made, as its transaction committed: not before, so that
        a call made for another request is not recovered (ADR 0062, 0099)."""
        mark = None if self._rt is None else up._mark(run_id, parent_gen) if up is not None else ReachMark(run_id, parent_gen)
        try:
            return await self._call_run_reached(plan, root, input, run_id, parent, destination, parent_gen, text, mark)
        finally:
            if self._rt is not None and mark is not None:
                self._rt.reads_now(mark)
                if mark.on:
                    self._rt.reach(run_id, parent_gen, False)

    async def _call_run_reached(self, plan: str, root: dict[str, Any] | None, input: Any, run_id: str,
                                parent: str | None, destination: str, parent_gen: str, text: str,
                                mark: ReachMark | None) -> Any:
        if self._closing:
            raise StoppedError(f"call {run_id}: stopped before it started")
        if self._draining:
            # Draining: no new call starts here (its step would be
            # dispatched); one already made is waited for as before.
            try:
                await self.backend.get(run_id)
            except KairoError as e:
                if e.status != 404:
                    raise
                raise StoppedError(f"call {run_id}: stopped (draining)") from None
        rt = self._rt
        identity: dict[str, Any] = {}
        if rt is not None:
            identity = {"request": call_request(plan, text, destination), "check": True, "reach": mark}
        if root is not None:
            await self._plan(plan, root)
        # Kept and removed with the workflow that makes it (ADR 0054).
        run_input = {"in": input, **({"destination": destination} if destination else {})}
        started = await self.backend.run(plan, run_input, run_id=run_id, parent=parent, **identity, **_gen_kw(parent_gen=parent_gen))
        # The outcome of the call made or checked, not of another run of its
        # id (ADR 0097, 0099).
        made = started.get("generation") or ""
        if rt is not None:
            # One made before is resumed only if made under this run; and only
            # what is of the run checked (ADR 0097).
            await rt.resume_reached(run_id, parent_gen if started.get("existing") else "", made)
        if self.suspend:
            # Whatever this process can do for the call is done once it does
            # nothing for its run; a call still going then waits for a timer
            # or a signal. Not once it does nothing at all: the drive would
            # hold its lease as long as the process is busy (ADR 0107).
            if isinstance(self.backend, HttpBackend):
                r = await self.backend.wait_quiescent(run_id)
                await self._of_kairod_call(plan, run_id, parent, parent_gen, r, made)
            else:
                await self.backend.idle(run_id)
                # Nothing is under way, with no await since: the replay reads
                # next (ADR 0107).
                if rt is not None and mark is not None:
                    rt.reads_now(mark)
                r = await (rt.get_gen(run_id, made) if rt is not None and made else self.backend.get(run_id))
                if mark is not None:
                    mark.unread = False
            # Waiting, or stopped for review until it is resolved (ADR 0058).
            if not finished(r):
                raise Suspended(f"call {run_id} waits")
        elif rt is not None and made:
            # A call stopped for review waits for it (ADR 0058, 0066).
            r = await rt.wait_done(run_id, made)
        else:
            wait_done = getattr(self.backend, "wait_done", None)
            r = await (wait_done or self.backend.wait)(run_id)
            if rt is None:
                await self._of_kairod_call(plan, run_id, parent, parent_gen, r, made)
        return _call_result(run_id, plan, r, parent or "")

    async def _of_kairod_call(self, plan: str, run_id: str, parent: str | None, parent_gen: str, r: dict[str, Any], gen: str) -> None:
        """On kairod: the call's result is lost unless r is of its run of
        generation gen ("": any), the one kairod made or checked (ADR 0103),
        or StaleRunError if the run of the workflow driven is gone too."""
        if not gen or (r.get("generation") or "") == gen:
            return
        stale = StaleRunError(f"call {run_id}: the work is for an earlier run of the same id")
        if not parent or not parent_gen:
            raise stale
        try:
            w = await self.backend.get(parent)
        except KairoError:
            raise stale from None
        if (w.get("generation") or "") != parent_gen:
            raise stale
        what = "wait" if plan.startswith(PLAN_WAIT) else "call"
        raise _lost_call_result(run_id, parent, what, "the run of it made or checked finished, and another run of its id was made since") from stale


def tick_handler(make: Callable[[], Awaitable[Kairo]]) -> Callable[..., Awaitable[dict[str, Any]]]:
    """A function's entry for a scheduler that calls it, not over HTTP (e.g.
    AWS Lambda from EventBridge Scheduler, ADR 0053): each call makes a
    Kairo (started, suspend mode), ticks, and closes it. Returns when
    something is next to do. (Lambda: ``asyncio.run(handler())``.)"""

    async def handler(*_: Any) -> dict[str, Any]:
        k = await make()
        try:
            return {"next": await k.tick()}
        finally:
            await k.close()

    return handler


async def _await(a: Awaitable[Any]) -> Any:
    return await a


def _from_wire(w: Any) -> Result:
    """A result as actions over HTTP(S) send it (ADR 0052)."""
    if not isinstance(w, dict):
        raise TypeError("not a result")
    weight = w.get("weight", 0)
    if not isinstance(weight, int) or isinstance(weight, bool) or weight < 0:
        weight = 0
    retryable = bool(w.get("retryable"))
    retry_after = w.get("retry_after_ms", 0)
    if not retryable or not isinstance(retry_after, int) or isinstance(retry_after, bool) or retry_after < 0:
        retry_after = 0
    if w.get("error") is not None:
        return Result(error=str(w["error"]), retryable=retryable, weight=weight, retry_after_ms=retry_after,
                      rate_limited=retry_after > 0, error_type=w.get("error_type") or "")
    if w.get("wait"):
        return Result(wait={"until": int(w["wait"]["until"]), "output": w["wait"].get("output")}, weight=weight)
    return Result(output=w.get("output"), weight=weight)


def _duration_ms(d: str | None) -> int | None:
    """Milliseconds of a duration such as "300ms", "5s", "5m", "1h"."""
    m = re.fullmatch(r"(\d+(?:\.\d+)?)(ms|s|m|h)", d or "")
    if not m:
        return None
    return int(float(m.group(1)) * {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000}[m.group(2)])


def _call_result(run_id: str, plan: str, r: dict[str, Any], workflow: str = "") -> Any:
    """What a finished call r of workflow returns. An abandoned run (kairod,
    ADR 0094) is told apart from a run whose result is no longer kept,
    though kairod reports it trimmed too."""
    if _abandoned(r):
        raise _call_error(run_id, plan, str(r.get("status")), r.get("error") or "", CODE_RUN_ABANDONED)
    if r.get("trimmed"):
        what = "wait" if plan.startswith(PLAN_WAIT) else "call"
        raise _lost_call_result(run_id, workflow or run_id.rpartition("/")[0], what, "it finished, but kairo no longer keeps its result")
    if r.get("status") != "completed":
        raise _call_error(run_id, plan, str(r.get("status")), r.get("error") or "")
    return r.get("output")


def _done(id: str, info: dict[str, Any], cause: BaseException | None = None) -> Any:
    if _abandoned(info):
        raise _AbandonedWorkflow(id, f"{info.get('status')}: {info.get('error', '')}")
    if info.get("trimmed"):
        raise _lost_workflow_result(id, "it finished, but kairo no longer keeps its result")
    if info.get("status") == "cancelled":
        raise Cancelled(f"workflow {id} cancelled")
    out = (info.get("output") or {}).get("payload")
    if not out:
        error = WorkflowError(id, f"{info.get('status')}: {info.get('error', '')}")
        raise error
    if not out.get("ok"):
        message = str(out.get("error"))
        error = WorkflowError(id, message)
        if cause is not None and (str(cause) or type(cause).__name__) == message:
            raise error from cause
        raise error
    return out.get("value")


async def _call(fn: Callable[..., Any], ctx: Context, input: Any) -> Any:
    """Runs a workflow function: a raise at once fails it as a raise later does."""
    try:
        out = fn(ctx, input)
        if inspect.isawaitable(out):
            out = await out
        return out
    finally:
        ctx._end()


def _quiet(f: asyncio.Future[Any]) -> None:
    """A left-behind function's outcome is not looked at: not a warning either."""
    if not f.cancelled():
        f.exception()


def _stopped_waiting(action: str) -> Result:
    return Result(error=f"step of {action} stopped waiting for a slot", retryable=True, error_type="cancelled")


class _Slots:
    """Slots taken and given back, on the event loop; a slot given back goes
    to the step waiting longest (no polling)."""

    def __init__(self, size: int) -> None:
        self.size = size
        self._free = size
        self._queue: collections.deque[asyncio.Future[None]] = collections.deque()

    def try_take(self) -> bool:
        """Takes a slot if one is free and nobody waits for one."""
        if self._free > 0 and not self._queue:
            self._free -= 1
            return True
        return False

    async def take(self, stop: asyncio.Future[None]) -> None:
        """Takes a slot, waiting for one; raises _StepStopped when stop is set first."""
        if self._free > 0 and not self._queue:
            self._free -= 1
            return
        go: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._queue.append(go)
        try:
            await asyncio.wait({go, stop}, return_when=asyncio.FIRST_COMPLETED)
        except BaseException:
            self._drop(go)
            raise
        if not go.done():
            self._drop(go)
            raise _StepStopped

    def _drop(self, go: asyncio.Future[None]) -> None:
        """A waiter that gave up: out of the queue, or its slot given on."""
        if go.done():
            self.give()
        else:
            go.cancel()
            try:
                self._queue.remove(go)
            except ValueError:
                pass

    def give(self) -> None:
        while self._queue:
            go = self._queue.popleft()
            if not go.done():
                go.set_result(None)
                return
        self._free += 1


def _stricter(a: float | int | None, b: float | int | None) -> Any:
    if not a or a <= 0:
        return b if b and b > 0 else None
    if not b or b <= 0:
        return a
    return min(a, b)


class _Limiter:
    """Process-local limits of one runtime destination (ADR 0059, 0077)."""

    def __init__(self) -> None:
        self.declared = DestinationLimits()
        self.active = 0
        self.concurrency = 0
        self.every = 0.0
        self.next = 0.0
        self.weight_rate = 0.0
        self.weight_capacity = 0.0
        self.weight = 0.0
        self.weight_at = 0.0
        self.pause_until = 0.0
        self.changed: asyncio.Future[None] | None = None

    def declare(self, v: DestinationLimits) -> None:
        self.declared = DestinationLimits(
            _stricter(self.declared.concurrency, v.concurrency),
            _stricter(self.declared.requests_per_minute, v.requests_per_minute),
            _stricter(self.declared.weight_per_minute, v.weight_per_minute),
            self.declared.shared or v.shared,
        )

    def resolve(self, v: DestinationLimits) -> DestinationLimits:
        return DestinationLimits(
            _stricter(self.declared.concurrency, v.concurrency),
            _stricter(self.declared.requests_per_minute, v.requests_per_minute),
            _stricter(self.declared.weight_per_minute, v.weight_per_minute),
            self.declared.shared or v.shared,
        )

    def configure(self, v: DestinationLimits) -> None:
        v = DestinationLimits(
            _stricter(self.declared.concurrency, v.concurrency),
            v.requests_per_minute if v.shared else _stricter(self.declared.requests_per_minute, v.requests_per_minute),
            v.weight_per_minute if v.shared else _stricter(self.declared.weight_per_minute, v.weight_per_minute),
            v.shared,
        )
        now = time.time()
        self._refill(now)
        self.concurrency = max(0, int(v.concurrency or 0))
        self.every = 60 / v.requests_per_minute if v.requests_per_minute and v.requests_per_minute > 0 else 0.0
        if not self.every:
            self.next = 0.0
        if not v.weight_per_minute or v.weight_per_minute <= 0:
            self.weight_rate = self.weight_capacity = self.weight = 0.0
            self.weight_at = now
            return
        capacity = max(1.0, v.weight_per_minute / 6)
        self.weight = capacity if not self.weight_rate else min(self.weight, capacity)
        self.weight_rate = v.weight_per_minute / 60
        self.weight_capacity = capacity
        self.weight_at = now

    def _refill(self, now: float) -> None:
        if self.weight_rate <= 0:
            return
        if not self.weight_at:
            self.weight_at = now
        self.weight = min(self.weight_capacity, self.weight + max(0.0, now - self.weight_at) * self.weight_rate)
        self.weight_at = now

    def _wake(self) -> None:
        if self.changed is not None and not self.changed.done():
            self.changed.set_result(None)
        self.changed = None

    def try_admit(self, limits: DestinationLimits) -> bool:
        """admit, if the step may start now and nobody waits before it."""
        if self.changed is not None and not self.changed.done():
            return False
        self.configure(limits)
        now = time.time()
        self._refill(now)
        at = max(now, self.pause_until, self.next)
        if self.weight_rate > 0 and self.weight < 0:
            at = max(at, now + (-self.weight / self.weight_rate))
        if (self.concurrency > 0 and self.active >= self.concurrency) or at > now:
            return False
        self.active += 1
        if self.every > 0:
            self.next = now + self.every
        return True

    async def admit(self, limits: DestinationLimits, stop: asyncio.Future[None]) -> None:
        while True:
            self.configure(limits)
            now = time.time()
            self._refill(now)
            at = max(now, self.pause_until, self.next)
            if self.weight_rate > 0 and self.weight < 0:
                at = max(at, now + (-self.weight / self.weight_rate))
            full = self.concurrency > 0 and self.active >= self.concurrency
            if not full and at <= now:
                self.active += 1
                if self.every > 0:
                    self.next = now + self.every
                return
            if self.changed is None:
                self.changed = asyncio.get_running_loop().create_future()
            done, _ = await asyncio.wait(
                {self.changed, stop}, timeout=None if full else max(0.0, at - now), return_when=asyncio.FIRST_COMPLETED
            )
            if stop in done:
                raise _StepStopped

    def finish(self, weight: int, retry_after_ms: int) -> None:
        now = time.time()
        self._refill(now)
        if isinstance(weight, int) and weight > 0 and self.weight_rate > 0:
            self.weight -= weight
        if retry_after_ms > 0:
            self.pause_until = max(self.pause_until, now + retry_after_ms / 1000)
        if self.active > 0:
            self.active -= 1
        self._wake()

    def idle_after(self) -> float | None:
        now = time.time()
        self._refill(now)
        if self.active > 0:
            return None
        after = max(0.0, self.pause_until - now, self.next - now)
        if self.weight_rate > 0 and self.weight < self.weight_capacity:
            after = max(after, (self.weight_capacity - self.weight) / self.weight_rate)
        return after


class Context:
    """What a workflow function calls."""

    def __init__(
        self,
        k: Kairo,
        id: str,
        stop: asyncio.Future[None] | None = None,
        cancelled: Callable[[], bool] | None = None,
        replay: _ReplayDrive | None = None,
        div: Divergence | None = None,
        gen: str = "",
        kairod_gen: str = "",
        drive: Drive | None = None,
    ) -> None:
        self.id = id
        # The generation of the run of id driven (embedded, ADR 0097).
        self.gen = gen
        # On kairod, the generation of the run of id driven: sent as the
        # parent generation of the runs it makes or reaches (ADR 0103).
        self.kairod_gen = kairod_gen
        self._k = k
        # Checks that this drive's replay keeps to its record (ADR 0084); none in replay().
        self._div = div
        self._seen: dict[str, int] = {}
        # Set when the workflow stops being driven here (cancelled, or the process closes).
        self._stop = stop if stop is not None else asyncio.get_running_loop().create_future()
        # Whether the workflow (or one above it) was cancelled in kairo: only then are its calls cancelled.
        self.cancelled: Callable[[], bool] = cancelled or (lambda: False)
        self._replay = replay
        # Embedded, the drive lease the replay runs under, what it reached,
        # and whether it is over (ADR 0107).
        self._drive = drive
        self._marks: list[ReachMark] = []
        self._over = False
        # Its calls under way that may go on, and what tells the ones that are
        # to suspend that one is not any more (_suspend_last).
        self._going_on = 0
        self._stopped_one: asyncio.Future[None] | None = None

    def _mark(self, run_id: str, gen: str) -> ReachMark:
        """The mark of a call or child workflow this replay reaches."""
        mark = ReachMark(run_id, gen, drive=self._drive, over=self._over)
        self._marks.append(mark)
        return mark

    def _end(self) -> None:
        """The function ended, or is not driven here any more: its replay
        reads nothing from now on, and what settled for it to read is still to
        be read. A branch the function did not wait for makes no more calls."""
        self._over = True
        for m in self._marks:
            if self._k._rt is not None:
                self._k._rt.reads_now(m)
            if m.unread and self._drive is not None:
                self._drive.unread = True
        self._one_stopped()

    def _one_stopped(self) -> None:
        if self._stopped_one is not None:
            _set(self._stopped_one)
            self._stopped_one = None

    async def _suspend_last(self, call: Awaitable[Any]) -> Any:
        """Awaits call, one of the workflow's. One that suspends (embedded)
        raises only once none of the workflow's other calls goes on. A
        function need not wait for all its branches: asyncio.gather raises as
        its first one does, which would end the drive while another could go
        on, with nothing to drive it on (issue #286). Any other end of the
        call comes at once."""
        self._going_on += 1
        try:
            return await call
        except Suspended:
            if self._k._rt is not None:
                self._going_on -= 1
                self._one_stopped()
                try:
                    await self._none_goes_on()
                finally:
                    self._going_on += 1
            raise
        except BaseException as e:
            if self._drive is not None:
                if is_workflow_retry(e):
                    self._drive.failed = self._drive.failed or e
                elif isinstance(e, (StoppedError, StaleRunError, _NotHere, EffectWeakenedError)):
                    self._drive.cut = True
            raise
        finally:
            self._going_on -= 1
            self._one_stopped()

    async def _none_goes_on(self) -> None:
        """Returns once no call goes on, nor is made by a branch whose last
        one returned (as far as turns of the event loop tell: not a branch
        that awaits something of its own between two calls); or the function
        ended, or left its record."""
        ready = getattr(asyncio.get_running_loop(), "_ready", None)
        turns = 0
        while not (self._over or (self._div is not None and self._div.err is not None)):
            if self._going_on:
                turns = 0
                if self._stopped_one is None:
                    self._stopped_one = asyncio.get_running_loop().create_future()
                await asyncio.wait({self._stopped_one})
            elif turns == QUIET_TURNS or (ready is not None and not ready):
                return
            else:
                turns += 1
                await asyncio.sleep(0)

    def _parent_gen(self) -> str:
        """The generation of the run driven, as the runs it makes or reaches
        name their parent's: embedded, the store's (ADR 0097); on kairod,
        kairod's (ADR 0103)."""
        return self.gen if self._k._rt is not None else self.kairod_gen

    def _next(self, kind: str, input: Any) -> str:
        key = kind + "\0" + _canonical(input)
        n = self._seen.get(key, 0)
        self._seen[key] = n + 1
        return _call_id(self.id, kind, input, n)

    def _refuse(self, e: Exception) -> BaseException:
        """Fixes e to the drive: a call or child workflow its replay reached
        was made for another request, or cannot be checked (ADR 0099); a
        child workflow it reached has a call-id rule version unknown here
        (ADR 0101); or a call's result is lost. As a replay that left its
        record (ADR 0084), every later call, and the drive's end, report it,
        even if the workflow caught it: nothing more is made, and no outcome
        is recorded (the workflow is not failed)."""
        if self._div is None:
            return e
        return self._div.fix(e)

    async def _run(self, plan: str, root: dict[str, Any] | None, input: Any, run_id: str, destination: str = "", text: str = "null") -> Any:
        if self._replay is not None:
            q = call_request(plan, text, destination)
            if plan.startswith(PLAN_WAIT):
                return await self._replay.read(run_id, "wait", plan[len(PLAN_WAIT) :].split("@", 1)[0], q, input)
            return await self._replay.read(run_id, "call", plan[len(PLAN_CALL) :], q, input)
        if self._stop.done() or self._over:
            raise StoppedError(f"call {run_id}: stopped before it started")
        with self._k._calling():
            return await self._suspend_last(self._judged(plan, root, input, run_id, destination, text))

    async def _judged(self, plan: str, root: dict[str, Any] | None, input: Any, run_id: str, destination: str, text: str) -> Any:
        if self._div is None:
            return await self._call(plan, root, input, run_id, destination, text)
        if plan.startswith(PLAN_WAIT):
            kind = "wait"
        elif plan.startswith(PLAN_CALL) and self._k._action_has_effect(plan[len(PLAN_CALL) :]):
            kind = "effect"
        else:
            kind = "call"
        await self._div.enter(run_id, kind)
        try:
            return await self._call(plan, root, input, run_id, destination, text)
        finally:
            self._div.leave(run_id)

    async def _call(self, plan: str, root: dict[str, Any] | None, input: Any, run_id: str, destination: str, text: str) -> Any:
        try:
            return await self._k._call_run(plan, root, input, run_id, self.id, destination, self._parent_gen(), text, self)
        except RequestRefusedError as e:
            # A call this replay reached was made for another request:
            # neither it goes on nor its result is used, and the drive stops
            # with it, as one that left its record (ADR 0084, 0099).
            raise self._refuse(e) from None
        except ResultLostError as e:
            # The call's result is lost: the call is not made again (it may
            # have taken effect), and the workflow is not failed for it; the
            # drive stops, as for a refusal.
            if not e.of_call:
                raise
            raise self._refuse(e) from None
        except asyncio.CancelledError:
            # The workflow was cancelled in kairo: so is the call. If not, the
            # workflow is only no longer driven here: the call goes on in
            # kairo, and the workflow resumes it later.
            if self.cancelled():
                try:
                    await self._k.backend.cancel(run_id, **_gen_kw(parent_generation=self.gen))
                except Exception:
                    pass
            raise

    async def call(self, action: str, input: Any = None, *, destination: str = "") -> Any:
        """Runs action with input (once, however often the workflow runs again).
        The input is made JSON once (json.dumps): its id, its row, its digest
        and what its handler gets are all of that text (ADR 0099)."""
        text, value = json_once(input)
        kind = PLAN_CALL + action + (("\0destination:" + destination) if destination else "")
        return await self._run(PLAN_CALL + action, None, value, self._next(kind, value), destination, text)

    async def wait_for(self, name: str, timeout: float | None = None) -> Any:
        """Waits for signal name (see Kairo.signal); returns its payload. With
        timeout (seconds, as sleep), raises TimedOutError if no signal comes
        in time; the timeout is kept in kairo (ADR 0059)."""
        # The timeout is the plan's, not the call's: the id is the same with
        # or without one, so a signal sent ahead finds it (ADR 0059).
        run_id = self._next(PLAN_WAIT + name, None)
        ms = round((timeout or 0) * 1000)
        plan = f"{PLAN_WAIT}{name}@{ms}" if ms > 0 else PLAN_WAIT + name
        out = await self._run(plan, _wait_root(name, ms), None, run_id)
        if out.get("timed_out"):
            raise TimedOutError(f"wait for {name} timed out")
        return out["payload"]

    async def sleep(self, seconds: float) -> None:
        """Waits, in kairo (the process may stop meanwhile)."""
        await self.call(SLEEP, {"ms": int(seconds * 1000)})

    async def now(self) -> int:
        """The time (unix ms), the same each time the workflow runs again."""
        return await self.call(NOW)

    async def random(self) -> float:
        """A random number in [0, 1), the same each time the workflow runs again."""
        return await self.call(RANDOM)

    async def workflow(self, name: str, input: Any = None) -> Any:
        """Runs workflow name as a child of this one. The input is made JSON
        once, as call's (ADR 0099)."""
        text, value = json_once(input)
        run_id = self._next("kairo.workflow/" + name, value)
        if self._replay is not None:
            return await self._replay.read(run_id, "workflow", name, new_request(REQUEST_WORKFLOW, name, None, text), value)
        if self._stop.done() or self._over:
            raise StoppedError(f"workflow {run_id}: stopped before it started")
        with self._k._calling():
            return await self._suspend_last(self._workflow(name, value, run_id, text))

    async def _workflow(self, name: str, value: Any, run_id: str, text: str) -> Any:
        if self._div is None:
            return await self._k._run_child_as(name, value, run_id, self.id, self, text)
        await self._div.enter(run_id, "effect")
        try:
            return await self._k._run_child_as(name, value, run_id, self.id, self, text)
        except RequestRefusedError as e:
            # The child reached was started for another request (ADR 0099);
            # one its own drive refused comes as a retry of it, and is its.
            if is_workflow_retry(e):
                raise
            raise self._refuse(e) from None
        except CallIdRuleError as e:
            # The child reached has a call-id rule version unknown here (ADR
            # 0101): it is not driven, and neither is this one.
            raise self._refuse(e) from None
        except (ResumeExpiredError, StoppedError) as e:
            # The child not made, or not driven, past kairod's retention (ADR
            # 0105): this workflow, older than it, stops too, even if it
            # catches it. Not the child's result lost.
            expired = _resume_expired_of(e)
            if expired is None:
                raise
            raise self._refuse(expired) from None
        except ResultLostError as e:
            # The child's result is lost: it is not run again, and this
            # workflow is not failed for it.
            if not e.of_call:
                raise
            raise self._refuse(e) from None
        finally:
            self._div.leave(run_id)
