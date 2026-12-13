"""Install into disposable homes and inspect the first real Codex model request."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CLI = Path(__file__).resolve().parents[1] / "bin/quaid"
MARKER = "marsquartz"
PROMPT = "Explain our approach to compaction"


class Delivery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.repo = self.home / "project with spaces"
        self.repo.mkdir()
        self.bin = self.home / ".local/bin/quaid"
        self.config = self.repo / ".codex/hooks.json"
        self.env = {"HOME": str(self.home), "PATH": os.environ["PATH"],
                    "CODEX_HOME": str(self.home / ".codex"), "GIT_CONFIG_NOSYSTEM": "1"}
        self.run_cmd("git", "init", "-q")
        self.run_cmd("git", "-c", "user.name=Tester", "-c", "user.email=t@localhost",
                     "commit", "-qm", f"Use {MARKER} for compaction to bound open files", "--allow-empty")

    def run_cmd(self, *args, data="", timeout=10):
        p = subprocess.run(args, cwd=self.repo, env=self.env, input=data, text=True,
                           capture_output=True, timeout=timeout)
        self.assertEqual(p.returncode, 0, p.stderr)
        return p.stdout

    def install(self):
        self.run_cmd(sys.executable, CLI, "install")

    def send(self, **fields):
        data = {"cwd": str(self.repo), "session_id": "test", **fields}
        return json.loads(self.run_cmd(self.bin, "hook", data=json.dumps(data)))

    def test_registration_and_removal(self):
        other = {"hooks": [{"type": "command", "command": "true"}]}
        initial = {"hooks": {"Stop": [other]}, "description": "existing"}
        self.config.parent.mkdir()
        self.config.write_text(json.dumps(initial))
        self.install()
        self.install()
        self.assertEqual(len(json.loads(self.config.read_text())["hooks"]["Stop"]), 2)
        prompt = dict(hook_event_name="UserPromptSubmit", prompt=PROMPT)
        result = self.send(**prompt)
        self.assertIn(MARKER, result["hookSpecificOutput"]["additionalContext"])
        self.assertNotIn(MARKER, str(self.send(**prompt, session_id="next", cwd=str(self.home))))
        self.assertEqual(self.run_cmd(self.bin, "hook", data="not json").strip(), "{}")
        self.run_cmd(self.bin, "uninstall")
        self.assertEqual(json.loads(self.config.read_text()), initial)
        self.assertEqual(self.send(**prompt), {})

    def test_upgrade_legacy_hooks_and_run_bare_quaid(self):
        self.install()
        self.assertIn(MARKER, self.run_cmd(self.bin))
        self.assertEqual(self.run_cmd(self.bin, "--version").strip(), "quaid 0.2.0")
        help_text = self.run_cmd(self.bin, "--help")
        self.assertIn("usage: quaid ", help_text)
        self.assertNotIn("quaid-memory", help_text)
        self.assertNotIn("hook", help_text)
        legacy = self.config.read_text().replace("/bin/quaid hook", "/bin/quaid-memory hook")
        self.config.write_text(legacy)
        self.run_cmd(self.bin, "install")
        groups = json.loads(self.config.read_text())["hooks"]
        self.assertEqual(len(groups), 5)
        for entries in groups.values():
            self.assertEqual(len(entries), 1)
            self.assertEqual(entries[0]["hooks"][0]["command"], str(self.bin) + " hook")

    def test_bb_recall(self):
        self.install()
        request = dict(action="recall", session="fresh", query=PROMPT, cwd=str(self.repo))
        response = json.loads(self.run_cmd(self.bin, "bb", data=json.dumps(request)))
        self.assertIn(MARKER, response["context"])

    def test_cross_session_handoff_is_tentative_and_branch_local(self):
        self.install()
        reply = "Decision: keep starfield cached because recomputing positions is slow."
        def bb(action, session="other", **fields):
            request = dict(action=action, session=session, cwd=str(self.repo), **fields)
            return self.run_cmd(self.bin, "bb", data=json.dumps(request))

        self.send(hook_event_name="Stop", last_assistant_message=reply)
        result = bb("recall", query="starfield")
        self.assertIn("unverified codex handoff", result)
        self.assertIn("recomputing", result)
        self.assertNotIn("recomputing", bb("recall", session="test", query="starfield"))
        self.assertNotIn("recomputing", bb("recall", query="unrelated"))
        self.run_cmd("git", "switch", "-qc", "alternate")
        self.assertNotIn("recomputing", bb("recall", query="starfield"))
        bb("record", text="Decision: use nebula cache for faster indexing.", event_id="e1")
        bb("record", text="Decision: password=leakcanary", event_id="e2")
        result = self.send(hook_event_name="UserPromptSubmit", prompt="nebula")
        self.assertIn("unverified bb handoff", str(result))
        self.assertIn("faster indexing", str(result))
        self.assertFalse(any(b"leakcanary" in path.read_bytes()
                             for path in (self.home / ".local/share/quaid").glob("*.sqlite3")))
        self.run_cmd("git", "-c", "user.name=Tester", "-c", "user.email=t@localhost",
                     "commit", "-qm", "Replace strategy", "--allow-empty")
        self.assertNotIn("nebula", bb("recall", session="new", query="nebula"))

    def test_bad_session_sensitive_content_and_matching_topic(self):
        self.run_cmd("git", "-c", "user.name=Tester", "-c", "user.email=t@localhost",
                     "commit", "--allow-empty", "-qm", "Keys\n\npassword: |\n  CanaryValue725")
        self.install()
        def stop(text, session="a"):
            self.send(hook_event_name="Stop", session_id=session, last_assistant_message=text)

        stop("Decision: skip invalidcanary work today.", "bad/id")
        stop("Decision: the API token is syntheticCanary123")
        stop("Decision: keep starfield cached for speed.")
        stop("Next step: check the sunset color.")
        self.env["BB_THREAD_ID"] = "thr_123"
        stop("Decision: use meadow green for trees.")
        self.assertNotIn("meadow", str(self.send(hook_event_name="UserPromptSubmit", prompt="meadow")))
        result = self.send(hook_event_name="UserPromptSubmit", prompt="starfield")
        self.assertIn("cached", str(result))
        self.assertNotIn("CanaryValue725", str(self.send(hook_event_name="SessionStart")))
        for file in (self.home / ".local/share/quaid").glob("*.sqlite3"):
            contents = file.read_bytes()
            for forbidden in (b"CanaryValue725", b"syntheticCanary123", b"invalidcanary"):
                self.assertNotIn(forbidden, contents)

    def test_recreated_worktree_does_not_inherit_registration_or_handoff(self):
        other = self.home / "other"
        self.run_cmd("git", "worktree", "add", "-qb", "reused", other)
        self.run_cmd(sys.executable, CLI, "install", "--repo", other)
        request = dict(action="record", cwd=str(other), text="Decision: preserve morningglory.",
                       event_id="e1", session="a")
        self.run_cmd(self.bin, "bb", data=json.dumps(request))
        request.update(action="recall", session="b")
        self.assertIn("morningglory", self.run_cmd(self.bin, "bb", data=json.dumps(request)))
        self.run_cmd("git", "worktree", "remove", "--force", other)
        self.run_cmd("git", "worktree", "add", "-q", other, "reused")
        self.assertEqual(self.run_cmd(self.bin, "status", "--repo", other).strip(), "disabled")
        self.assertEqual(self.run_cmd(self.bin, "bb", data=json.dumps(request)).strip(), "{}")
        self.run_cmd(sys.executable, CLI, "install", "--repo", other)
        self.assertNotIn("morningglory", self.run_cmd(self.bin, "bb", data=json.dumps(request)))

    @unittest.skipUnless(os.getenv("QUAID_TEST_CODEX") and shutil.which("codex"), "optional Codex CLI")
    def test_real_codex_first_request(self):
        # The provider is offline. No real user configuration or credentials enter this process.
        requests = []

        class Endpoint(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                requests.append(json.loads(body))
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                events = [
                    ("response.created", {"response": {"id": "r"}}),
                    ("response.output_item.done", {"item": {
                        "type": "message", "id": "msg", "role": "assistant",
                        "content": [{"type": "output_text", "text": "OK"}]}}),
                    ("response.completed", {"response": {"id": "r", "status": "completed"}})]
                for name, payload in events:
                    self.wfile.write(f"event: {name}\ndata: {json.dumps(dict(type=name, **payload))}\n\n".encode())

        server = ThreadingHTTPServer(("127.0.0.1", 0), Endpoint)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        config = self.home / ".codex"
        config.mkdir()
        (config / "config.toml").write_text(f"""
model_provider = "fixture"
model = "gpt-5"
[projects."{self.repo}"]
trust_level = "trusted"
[model_providers.fixture]
name = "Fixture"
base_url = "http://127.0.0.1:{server.server_port}/v1"
wire_api = "responses"
request_max_retries = 0
stream_max_retries = 0
""")
        # Move the marker outside the recent session brief. Only prompt-time
        # retrieval should find it in a fresh session.
        for n in range(5):
            self.run_cmd("git", "-c", "user.name=Tester", "-c", "user.email=t@localhost",
                         "commit", "-qm", f"Refresh unrelated artwork {n}", "--allow-empty")
        for enabled in (False, True):
            if enabled:
                self.install()
                # Only this disposable home and the installer-generated hooks
                # may participate in this explicitly vetted automation run.
                hooks = json.loads(self.config.read_text())["hooks"]
                self.assertEqual(len(hooks), 5)
                for groups in hooks.values():
                    self.assertEqual(groups, [{"hooks": [{"type": "command",
                        "command": str(self.bin) + " hook", "timeout": 2}]}])
            requests.clear()
            self.run_cmd("codex", "exec", "--ephemeral", "--sandbox", "read-only",
                         "--dangerously-bypass-hook-trust", PROMPT, timeout=25)
            self.assertTrue(requests)
            self.assertEqual(MARKER in json.dumps(requests[0]["input"]), enabled)
