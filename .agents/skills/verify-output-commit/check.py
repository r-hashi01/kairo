"""Run from the repository root. The overlay never edits the checkout."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile

root = Path.cwd()
source = root / "engine/shard.go"
probe = Path(__file__).with_name("probe.go.txt")
if sys.argv[1:] not in ([], ["--mutant"]):
    sys.exit("usage: python3 check.py [--mutant]")
code = source.read_text()
if sys.argv[1:]:
    guard = "if h.lsn > l.durable {"
    assert code.count(guard) == 1
    code = code.replace(guard, "if h.lsn > l.durable+1 {")
anchor = "func (s *shard) release(h held) {"
if code.count(anchor) != 1:
    sys.exit("release changed: review the observation point")
code = code.replace(anchor, "var observed []held\n" + anchor +
                    "\n if h.kind == hAdmitted { observed = append(observed, h); return }")
with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp)
    shard = path / "shard.go"
    shard.write_text(code)
    overlay = path / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {
        str(source): str(shard),
        str(source.with_name("output_commit_probe_test.go")): str(probe)
    }}))
    result = subprocess.run(["go", "test", "-overlay", str(overlay), "-count=1",
                             "-run", "^TestOutputCommitBounded$", "-v", "./engine"],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    print(result.stdout, end="")
    sys.exit(result.returncode or int("--- PASS: TestOutputCommitBounded" not in result.stdout))
