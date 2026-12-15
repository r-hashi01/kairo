"""SDK for kairo (ADR 0009, 0026, 0028, 0049).

A worker connects to the runtime, announces the actions it serves and how
many tasks it can hold, and pulls tasks. ``Worker`` runs a handler per task
on a pool of threads; ``kairo_sdk.graphon`` runs Dify's workflow nodes
(graphon) as such handlers. ``Client`` is the graph API (kairod's HTTP
API); ``Kairo`` declares actions and workflows written as code.
"""

from .backend import Backend, EmbeddedBackend, HttpBackend
from .callrule import CALL_ID_RULE_UNKNOWN, CALL_ID_RULE_UNSUPPORTED, CallIdRuleError
from .client import Client, KairoError
from .divergence import DivergedError
from .embedded import EFFECT_WEAKENED, EffectWeakenedError
from .http import SignatureError
from .identity import REQUEST_MISMATCH, REQUEST_UNVERIFIABLE, RequestMismatchError, RequestRefusedError, RequestUnverifiableError
from .observe import (
    RUN_SETTLED,
    RUN_STARTED,
    RUN_STUCK,
    STEP_FAILED,
    STEP_FINISHED,
    STEP_OK,
    STEP_PENDING,
    STEP_RETRYABLE,
    STEP_STARTED,
    STEP_UNKNOWN,
    STEP_WAITING,
    Observation,
    Observer,
)
from .metrics import Metric, MetricSink
from .progress import ProgressRunKind, RunEvent, RunEventKind, RunProgress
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
from .worker import DrainUnsupportedError, Task, TaskContext, Worker
from .store import ParentUnavailableError, PostgresStore, SQLiteStore, WorkflowRetryError
from ._version import __version__
from .workflow import (
    CallError,
    Cancelled,
    Context,
    DestinationLimits,
    Kairo,
    NotWaitingError,
    ReplayBoundaryError,
    ReplayCall,
    ReplayResult,
    ResultLostError,
    RunAbandonedError,
    CODE_RUN_ABANDONED,
    RunSettledError,
    SignalReceipt,
    RetryableError,
    RetryAfterError,
    StoppedError,
    Suspended,
    TimedOutError,
    UnknownOutcomeError,
    WorkflowError,
    tick_handler,
)

__all__ = [
    "__version__",
    "Backend",
    "EmbeddedBackend",
    "HttpBackend",
    "PostgresStore",
    "SQLiteStore",
    "Suspended",
    "Cancel",
    "CallError",
    "Cancelled",
    "CAPABILITY_ASYNC_ACTION_CALLBACK",
    "CAPABILITY_GRACEFUL_DRAIN",
    "Client",
    "Context",
    "DestinationLimits",
    "Kairo",
    "KairoError",
    "Observation",
    "Metric",
    "MetricSink",
    "Observer",
    "RUN_SETTLED",
    "RUN_STARTED",
    "RUN_STUCK",
    "EFFECT_WEAKENED",
    "EffectWeakenedError",
    "DrainUnsupportedError",
    "STEP_FAILED",
    "STEP_FINISHED",
    "STEP_OK",
    "STEP_PENDING",
    "STEP_RETRYABLE",
    "STEP_STARTED",
    "STEP_UNKNOWN",
    "STEP_WAITING",
    "ResultLostError",
    "RunAbandonedError",
    "CODE_RUN_ABANDONED",
    "RunSettledError",
    "NotWaitingError",
    "ReplayBoundaryError",
    "ReplayCall",
    "ReplayResult",
    "ParentUnavailableError",
    "REQUEST_MISMATCH",
    "REQUEST_UNVERIFIABLE",
    "RequestMismatchError",
    "RequestRefusedError",
    "RequestUnverifiableError",
    "CALL_ID_RULE_UNKNOWN",
    "CALL_ID_RULE_UNSUPPORTED",
    "CallIdRuleError",
    "ProgressRunKind",
    "RunEvent",
    "RunEventKind",
    "RunProgress",
    "SignalReceipt",
    "RetryableError",
    "RetryAfterError",
    "StoppedError",
    "TimedOutError",
    "UnknownOutcomeError",
    "WorkflowError",
    "WorkflowRetryError",
    "DivergedError",
    "Chunk",
    "Credit",
    "Hello",
    "MsgType",
    "ProtocolError",
    "Result",
    "SignatureError",
    "Task",
    "TaskContext",
    "Worker",
    "read_frame",
    "tick_handler",
    "write_frame",
]
