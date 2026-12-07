"""A run kairod reports abandoned (ADR 0094) is told apart from a run whose
result is no longer kept and from an ordinary failure, though kairod reports
it trimmed and failed too."""

import asyncio
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from kairo_sdk import CODE_RUN_ABANDONED, CallError, ResultLostError, RunAbandonedError, WorkflowError
from kairo_sdk.backend import HttpBackend
from kairo_sdk.workflow import _call_result, _done

RUNS = {
    "abandoned": {"run_id": "abandoned", "status": "failed", "trimmed": True, "error_code": "run_abandoned",
                  "error": "its state could not be restored"},
    "trimmed": {"run_id": "trimmed", "status": "failed", "trimmed": True},
    "failed": {"run_id": "failed", "status": "failed", "error": "boom"},
}


class _Kairod(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        run = RUNS.get(self.path.removeprefix("/v1/runs/").split("?")[0])
        body = json.dumps(run).encode() if run else b'{"error":"engine: unknown run"}'
        self.send_response(200 if run else 404)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        pass


class AbandonedTest(unittest.TestCase):
    def setUp(self) -> None:
        self.srv = HTTPServer(("127.0.0.1", 0), _Kairod)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.backend = HttpBackend(f"http://127.0.0.1:{self.srv.server_address[1]}")

    def tearDown(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()

    def get(self, run_id: str) -> dict:
        return asyncio.run(self.backend.get(run_id))

    def test_abandoned_call_and_workflow(self) -> None:
        r = self.get("abandoned")
        self.assertEqual(r["error_code"], CODE_RUN_ABANDONED)
        with self.assertRaises(RunAbandonedError) as cm:
            _call_result("abandoned", "kairo.call/act", r)
        self.assertIsInstance(cm.exception, CallError)
        self.assertNotIsInstance(cm.exception, ResultLostError)
        self.assertEqual(cm.exception.code, CODE_RUN_ABANDONED)
        with self.assertRaises(RunAbandonedError) as wm:
            _done("abandoned", r)
        self.assertIsInstance(wm.exception, WorkflowError)

    def test_trimmed_and_failed_are_not_abandoned(self) -> None:
        with self.assertRaises(ResultLostError) as cm:
            _call_result("trimmed", "kairo.call/act", self.get("trimmed"))
        self.assertNotIsInstance(cm.exception, RunAbandonedError)
        with self.assertRaises(CallError) as fm:
            _call_result("failed", "kairo.call/act", self.get("failed"))
        self.assertNotIsInstance(fm.exception, RunAbandonedError)
        self.assertEqual(fm.exception.code, "")
        with self.assertRaises(WorkflowError) as wm:
            _done("failed", self.get("failed"))
        self.assertNotIsInstance(wm.exception, RunAbandonedError)


if __name__ == "__main__":
    unittest.main()
