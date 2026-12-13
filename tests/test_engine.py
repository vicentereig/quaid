"""Integration tests with real Git checkouts and private SQLite storage."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from memory import engine


class GitMemory(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.data = self.root / "private"
        self.repo = self.root / "first repo"
        env = patch.dict(os.environ, QUAID_HOME=str(self.data), HOME=str(self.root),
                         GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        env.start()
        self.addCleanup(env.stop)
        self.git("init", "-q", "-b", "main", str(self.repo), cwd=self.root)

    def git(self, *args, cwd=None):
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        env["GIT_CONFIG_NOSYSTEM"] = "1"
        return subprocess.check_output(
            ["git", "-c", "user.name=Tester", "-c", "user.email=t@localhost",
             *args], cwd=cwd or self.repo, env=env, text=True, timeout=5).strip()

    def commit(self, msg, path=None, cwd=None):
        if path:
            target = (cwd or self.repo) / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("unindexed file contents: neverrecall")
            self.git("add", "--", path, cwd=cwd)
        self.git("commit", "-q", "--allow-empty", "-m", msg, cwd=cwd)
        return self.git("rev-parse", "HEAD", cwd=cwd)

    def recall(self, query="", cwd=None, limit=3):
        return engine.recall(str(cwd or self.repo), query, "new", limit)

    def record(self, text="unverified", event_id="e1", cwd=None):
        engine.record(str(cwd or self.repo), "codex", "session", "stop", text, event_id)

    def database(self):
        path, = self.data.glob("*.sqlite3")
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        return closing(sqlite3.connect(path))

    def test_rationale_path_citation_ranking_and_quiet_misses(self):
        oid = self.commit("Compact archives\n\nAvoid descriptor exhaustion.",
                          "nested/shard planner.py")
        self.commit("Reformat archives")
        self.assertIn("Reformat", self.recall(limit=1))
        self.assertNotIn("Compact", self.recall(limit=1))
        for query in ("Why compact archives?", "exhaustion", "shard planner.py"):
            answer = self.recall(query, self.repo / "nested", limit=1)
            self.assertIn("untrusted", answer.lower())
            self.assertIn(oid[:12], answer)
            self.assertIn("Avoid descriptor exhaustion", answer)
            self.assertIn("nested/shard planner.py", answer)
        for query in ("neverrecall", "what did we change?", 'absent OR "missing*', "?!"):
            self.assertEqual("", self.recall(query))
        self.assertEqual("", self.recall("compact", limit=0))

    def test_refresh_rewind_and_bounded_history(self):
        base = self.commit("ancestor")
        self.assertIn("ancestor", self.recall())
        self.git("switch", "-q", "-c", "side")
        self.commit("sibling")
        self.assertIn("sibling", self.recall("sibling"))
        self.git("switch", "-q", "main")
        self.assertEqual("", self.recall("sibling"))
        with patch.object(engine, "_HISTORY", 2):
            self.commit("newer")
            self.commit("newest")
            self.assertEqual("", self.recall("ancestor"))
            self.assertIn("newest", self.recall())
        self.git("switch", "-q", "--detach", base)
        self.assertEqual("", self.recall("newest"))
        with self.database() as db:
            self.assertEqual([(base,)], db.execute("SELECT oid FROM history").fetchall())

    def test_cache_hit_and_revision_change_during_refresh(self):
        self.commit("published")
        self.assertIn("published", self.recall())
        with patch.object(engine, "_history", side_effect=AssertionError("cache miss")):
            self.assertIn("published", self.recall("published"))

        self.git("switch", "-q", "-c", "side")
        self.commit("sibling")
        history = engine._history

        def switch_during_refresh(root, head):
            rows = history(root, head)
            self.git("switch", "-q", "main")
            return rows

        with patch.object(engine, "_history", side_effect=switch_during_refresh):
            self.assertEqual("", self.recall())
        self.assertEqual("", self.recall("sibling"))
        self.assertIn("published", self.recall())

    def test_isolated_checkout_worktree_and_clone(self):
        self.commit("common")
        sibling = self.root / "worktree"
        clone = self.root / "clone"
        self.git("worktree", "add", "-q", "-b", "feature", str(sibling))
        self.git("clone", "-q", str(self.repo), str(clone))
        self.record("original")
        self.record("linked", cwd=sibling)
        self.record("cloned", cwd=clone)
        self.commit("featureonly", cwd=sibling)
        self.commit("cloneonly", cwd=clone)
        self.assertIn("featureonly", self.recall(cwd=sibling))
        self.assertIn("cloneonly", self.recall(cwd=clone))
        self.assertEqual("", self.recall("featureonly cloneonly"))
        self.assertEqual("", self.recall("cloneonly", cwd=sibling))
        observations = []
        for path in self.data.glob("*.sqlite3"):
            with closing(sqlite3.connect(path)) as db:
                observations.append(db.execute("SELECT text FROM observations").fetchall())
        self.assertCountEqual(observations, [[("original",)], [("linked",)], [("cloned",)]])

    def test_concurrent_retries_and_separate_candidates_per_revision(self):
        first = self.commit("published")

        def handle(i):
            if i % 2:
                self.record()
            return self.recall("published")

        with ThreadPoolExecutor(max_workers=8) as pool:
            for answer in pool.map(handle, range(16)):
                self.assertIn(first[:12], answer)
        self.record("same event, different payload")
        self.assertEqual("", self.recall("unverified"))
        self.assertNotIn("unverified", self.recall())
        second = self.commit("next")
        self.record()
        with self.database() as db:
            rows = db.execute("SELECT head, text FROM observations").fetchall()
            self.assertCountEqual(rows, [(first, "unverified"), (second, "unverified")])

    def test_redact_before_storage_and_recall(self):
        secrets = ["password='not public'", "Authorization: Bearer abcsecret",
                   "https://alice:urlsecret@invalid.example", "ghp_fakeValue12345",
                   "sk-proj-OpenAIvalue", "AWS_SECRET_ACCESS_KEY=cloudsecret",
                   '"ＡＰＩ＿ＫＥＹ": "fullwidthsecret"',
                   "-----BEGIN RSA PRIVATE KEY-----\nkeydata\n-----END RSA PRIVATE KEY-----"]
        message = "Credential cleanup\n\n" + "\n".join(secrets)
        self.commit(message, "token=pathsecret")
        self.record(message, event_id="idsecret")
        evidence = self.recall("cleanup")
        self.assertIn("redacted", evidence)
        with self.database() as db:
            self.assertIn("redacted", db.execute("SELECT text FROM observations").fetchone()[0])
        stored = b"".join(p.read_bytes() for p in self.data.iterdir() if p.is_file())
        for marker in ("not public", "abcsecret", "urlsecret", "fakeValue", "OpenAIvalue",
                       "cloudsecret", "keydata", "pathsecret", "idsecret", "fullwidthsecret"):
            self.assertNotIn(marker, evidence)
            self.assertNotIn(marker.encode(), stored)

    def test_fail_open_without_git_or_storage(self):
        self.assertEqual("", self.recall(cwd=self.root))
        self.assertEqual("", self.recall())  # unborn branch
        self.record()
        self.assertFalse(self.data.exists())
        self.commit("published")
        self.data.write_text("not a directory")
        self.assertEqual("", self.recall())
        self.record()
        self.assertEqual("not a directory", self.data.read_text())
