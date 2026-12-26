"""A run keeps the request it was started with (ADR 0099): a run of an id
that exists already is driven with its own definition and input, and a
request that reaches it (a submission with the same id, a replay reaching
a call or a child workflow it made) is checked with the run's start
information first: its kind and name, and the digest of its input
(input_digest), kept with the run's row from when it is made.

The same rules, the same error kinds and the same row columns as the Go
SDK's (sdk/go/identity.go)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from json.decoder import scanstring
from typing import Any

from .digest import InputError, _check_request, canonical_input, digest_of

#: Kinds of request (ADR 0099): not the call ids' kinds.
REQUEST_WORKFLOW = "workflow"
REQUEST_ACTION = "action"
REQUEST_WAIT = "wait"

#: The kinds of the errors below: the same names in every SDK.
REQUEST_MISMATCH = "request_mismatch"
REQUEST_UNVERIFIABLE = "request_unverifiable"

#: The form of the digest a new row keeps (RunRow.input_digest_version): 0
#: is a row of the form before it.
INPUT_DIGEST_VERSION = 1

PLAN_WORKFLOW = "kairo.workflow"
PLAN_CALL = "kairo.call/"
PLAN_WAIT = "kairo.wait/"


class RequestRefusedError(Exception):
    """A request a run of its id was not started for, or cannot be checked
    against (ADR 0099). Nothing of the run changed. Not a store's transient
    failure: it is not retried."""

    kind = ""
    run_id = ""


class RequestMismatchError(RequestRefusedError):
    """A run of the id was started for another request: another workflow,
    action, wait or destination, or another input (compared without losing
    numbers). differs says which of "kind", "name", "destination", "input"."""

    kind = REQUEST_MISMATCH

    def __init__(self, run_id: str, differs: list[str]) -> None:
        super().__init__(f"kairo: run {run_id} was started for another request: its {', '.join(differs)} differs (ADR 0099)")
        self.run_id = run_id
        self.differs = list(differs)


class RequestUnverifiableError(RequestRefusedError):
    """A run of the id exists, but the request it was started with cannot be
    read to check another against it: its digest is malformed, or, a row
    written before the digest, its input cannot be read. A read by id still
    gives it."""

    kind = REQUEST_UNVERIFIABLE

    def __init__(self, run_id: str, reason: str) -> None:
        super().__init__(f"kairo: run {run_id} cannot be checked against the request: {reason} (ADR 0099)")
        self.run_id = run_id
        self.reason = reason


class ResultLostError(Exception):
    """A result kairo no longer keeps. Either a workflow's own (of_call
    False): the run a run() or result() waits for finished, but its result
    is gone; embedded, its tree was removed before its result was taken,
    another run of the id there now (ADR 0099): its result is not returned
    for this one. Or one of a workflow's calls (of_call True): an action
    call, a wait or a child workflow its replay reached finished, but its
    result is gone. Then the workflow is not failed and the call is not made
    again (it may have taken effect): the drive stops, as one that left its
    record (ADR 0084), every later call and the drive's end report it, and
    the workflow waits for an operator (cancel it, or resolve otherwise).

    run_id: the run whose result is lost ("" when it is not known which:
    ResumeExpiredError). workflow: of a
    call's, the workflow that made it; None for a workflow's own."""

    def __init__(self, message: str, run_id: str = "", workflow: str | None = None) -> None:
        super().__init__(message)
        self.run_id = run_id
        self.workflow = workflow

    @property
    def of_call(self) -> bool:
        """Whether the result lost is a call's (not a workflow's own)."""
        return self.workflow is not None


class ResumeExpiredError(ResultLostError):
    """On kairod: workflow is not known to have started within kairod's
    retention (-idempotency-ttl), by kairod's own clock, and is not resumed:
    neither driven, nor any new call made for it, as a call whose record is
    gone would be made, and act, again. It started earlier (ADR 0105), or
    kairod's records hold no start time for it (ADR 0106); the message says
    which. It is not failed: it stays running, until it is cancelled.

    A ResultLostError, as this SDK raised here before kairod judged it; but
    which call's record is gone, if any, is not known: run_id is ""."""

    #: The same kind in every SDK.
    kind = "resume_expired"

    def __init__(self, workflow: str, why: str = "") -> None:
        super().__init__(
            f"kairo: workflow {workflow} is not known to have started within kairod's retention (IdempotencyTTL): it is not resumed, "
            "nor any new call made for it, so that no call whose record is gone runs again; "
            "it is not failed: cancel it to end it (ADR 0105)" + (f" (kairod: {why})" if why else ""),
            "",
            workflow,
        )
        self._why = why  # kairod's answer, which says which of the cases it is


def refusal_of(e: BaseException | None) -> RequestRefusedError | None:
    """The refusal e is, or was caused by (None: none)."""
    seen: set[int] = set()
    while e is not None and id(e) not in seen:
        if isinstance(e, RequestRefusedError):
            return e
        seen.add(id(e))
        e = e.__cause__ or e.__context__
    return None


@dataclass(frozen=True)
class Request:
    """What a run is made for: its kind and name, an action call's
    destination (None: none), and its input, canonical and digested."""

    kind: str
    name: str
    destination: str | None
    canon: str
    digest: str


def new_request(kind: str, name: str, destination: str | None, text: str) -> Request:
    """The request of kind and name with the JSON text input. An input with
    no canonical form, or a request that is not Unicode text, is an
    InputError: it is not submitted or called (ADR 0099, decision 3)."""
    # The request first: request_not_unicode before the input's errors.
    _check_request(kind, name, destination)
    canon = canonical_input(text)
    return Request(kind, name, destination, canon, digest_of(kind, name, destination, canon))


def plan_request(plan: str) -> tuple[str, str] | None:
    """The kind and name of a call of plan: an action's, or a wait's (its
    signal's name; its timeout is the plan's, not the call's)."""
    if plan.startswith(PLAN_CALL):
        return REQUEST_ACTION, plan[len(PLAN_CALL):]
    if plan.startswith(PLAN_WAIT):
        return REQUEST_WAIT, plan[len(PLAN_WAIT):].split("@", 1)[0]
    return None


def call_request(plan: str, text: str, destination: str = "") -> Request:
    """The request of a call of plan (an action's or a wait's) with input
    text (the JSON text its row keeps as {"in"}, and its handler gets)."""
    kn = plan_request(plan)
    if kn is None:
        raise ValueError(f"kairo: plan {plan} makes no call")
    return new_request(kn[0], kn[1], destination or None, text)


def json_once(value: Any) -> tuple[str, Any]:
    """value made JSON once (json.dumps, as the SDK makes its inputs), and the
    value read back from that text: the call id, the digest, the row's input
    and what a handler or a function gets are all of this one text (ADR
    0099), even for a value that is JSON otherwise each time it is made. A
    value that is not JSON is a TypeError (or a ValueError); NaN and the
    infinities have no canonical form (invalid_json)."""
    text = json.dumps(value)
    return text, json.loads(text)


_WS = re.compile(r"[ \t\n\r]*")
_DECODER = json.JSONDecoder()


def _members(text: str | None) -> dict[str, str] | None:
    """The raw JSON text of each member of the JSON object text (of a key
    given twice, the last); None if text is not a JSON object."""
    if text is None:
        return None
    try:
        i = _WS.match(text, 0).end()  # type: ignore[union-attr]
        if text[i:i + 1] != "{":
            return None
        i = _WS.match(text, i + 1).end()  # type: ignore[union-attr]
        out: dict[str, str] = {}
        if text[i:i + 1] == "}":
            end = i + 1
        else:
            while True:
                if text[i:i + 1] != '"':
                    return None
                key, i = scanstring(text, i + 1)
                i = _WS.match(text, i).end()  # type: ignore[union-attr]
                if text[i:i + 1] != ":":
                    return None
                i = _WS.match(text, i + 1).end()  # type: ignore[union-attr]
                _, j = _DECODER.raw_decode(text, i)
                out[key] = text[i:j]
                i = _WS.match(text, j).end()  # type: ignore[union-attr]
                c = text[i:i + 1]
                if c == ",":
                    i = _WS.match(text, i + 1).end()  # type: ignore[union-attr]
                    continue
                if c == "}":
                    end = i + 1
                    break
                return None
        if _WS.match(text, end).end() != len(text):  # type: ignore[union-attr]
            return None
        return out
    except (ValueError, IndexError):
        return None


def _string(raw: str | None) -> str | None:
    """The JSON string raw is (None: absent, null, or not a string)."""
    if raw is None:
        return None
    try:
        v = json.loads(raw)
    except ValueError:
        return None
    return v if isinstance(v, str) else None


def row_request(plan: str, workflow: str | None, input: str | None) -> tuple[str, str, str | None, str | None, bool]:
    """The request a row (of plan, workflow, with input) was made for, read
    from its plan and its input: kind, name, destination and the input's
    JSON text (readable False: the input cannot be read). A call's input
    missing is null: TypeScript's JSON.stringify drops an undefined one."""
    members = _members(input)
    if plan == PLAN_WORKFLOW:
        name = _string(members.get("workflow")) if members is not None else None
        version = members.get("version") if members is not None else None
        if members is None or not name or (version is not None and version != "null" and _string(version) is None):
            return REQUEST_WORKFLOW, workflow or "", None, None, False
        text = members.get("input")
        return REQUEST_WORKFLOW, name, None, text, text is not None
    kn = plan_request(plan)
    if kn is None:
        return "", plan, None, None, False
    kind, name = kn
    if members is None:
        return kind, name, None, None, False
    dest_raw = members.get("destination")
    destination: str | None = None
    if dest_raw is not None and dest_raw != "null":
        destination = _string(dest_raw)
        if destination is None:
            return kind, name, None, None, False
    return kind, name, destination, members.get("in", "null"), True


def well_formed_digest(d: str) -> bool:
    """64 lowercase hex digits, as input_digest writes it."""
    return len(d) == 64 and all(c in "0123456789abcdef" for c in d)


def verify_request(run_id: str, row: Any, q: Request) -> None:
    """Checks request q against run row (run_id), in the transaction that
    found it: returns if it was made for q (its version is not compared: it
    goes on with its own, ADR 0060). It writes nothing: a row is not given a
    digest, its form or a generation for being checked. By the row's form
    (input_digest_version) and digest:

        0, none          a row of the form before the digest: checked by the
                         input it keeps, digested now (an embedded run keeps
                         it until its tree is removed, so no row is taken
                         unchecked); unverifiable if it cannot be read or has
                         no canonical form
        0, a digest      unverifiable: the form before has none
        1, well formed   checked by the digest
        1, none or not   unverifiable
        well formed
        another form     unverifiable

    Another request is RequestMismatchError; unverifiable,
    RequestUnverifiableError."""
    kind, name, dest, input, readable = row_request(row.plan, row.workflow, row.input)
    version, digest = row.input_digest_version, row.input_digest or ""
    canon = ""
    if version == 0 and not digest:
        if not readable:
            raise RequestUnverifiableError(run_id, "it keeps no input digest, and its input cannot be read")
        try:
            canon = canonical_input(input or "")
        except InputError as e:
            raise RequestUnverifiableError(run_id, f"it keeps no input digest, and its input has no canonical form: {e}") from None
    elif version == 0:
        raise RequestUnverifiableError(run_id, "its row of the form before input digests has one")
    elif version != INPUT_DIGEST_VERSION:
        raise RequestUnverifiableError(run_id, f"its input digest is of form {version}, unknown here")
    elif not digest:
        raise RequestUnverifiableError(run_id, "its input digest is missing")
    elif not well_formed_digest(digest):
        raise RequestUnverifiableError(run_id, "its input digest is malformed")
    elif digest == q.digest:
        return  # the digest is of the kind, name and destination too
    differs: list[str] = []
    if kind != q.kind:
        differs.append("kind")
    if name != q.name:
        differs.append("name")
    if dest != q.destination:
        differs.append("destination")
    if version == 0:
        if canon != q.canon:
            differs.append("input")
    else:
        # q's input under the row's own request: another digest, another
        # input.
        try:
            same = digest_of(kind, name, dest, q.canon) == digest
        except InputError:
            same = False
        if not same:
            differs.append("input")
    if not differs and version != 0:
        # The digests differ, though nothing read from the row does: its
        # digest is not of the request its row reads as. Not joined.
        differs.append("input")
    if differs:
        raise RequestMismatchError(run_id, differs)


@dataclass
class Drive:
    """The drive lease a replay runs under: of workflow run, of generation;
    driven within a replay of its parent, a child workflow has none of its
    own, and runs under that one's (ADR 0107)."""

    run: str
    generation: str
    child: bool = False  # a child workflow's own
    #: A run settled for a replay under it to read, and none read it.
    unread: bool = False
    #: A call or child workflow of a replay under it ended with no outcome,
    #: and not to wait (suspended): it was stopped, or is another process's.
    cut: bool = False
    #: One failed for a transient error: the first such error.
    failed: BaseException | None = None


@dataclass
class ReachMark:
    """A reach a start publishes after its transaction committed (ADR 0062,
    0099): of run run_id by a replay of the parent run of generation gen;
    on, once it did."""

    run_id: str
    gen: str
    on: bool = False
    #: The drive lease that replay runs under.
    drive: Drive | None = None
    #: The replay settles the run itself, and then reads it (ADR 0107).
    settles: bool = False
    #: The run settled, left to that replay to read (Changes.read_by), and it
    #: has not read it yet.
    unread: bool = False
    #: That replay reads the run now, or no more: what settles from then on
    #: it may miss.
    over: bool = False
