# How Quaid works

The [CLI](memory/cli.py), [Codex hooks](memory/hooks.py) and [BB plugin](bb-plugin-quaid/server.ts) share one [local search engine](memory/engine.py).

## Worktree identity

`quaid install` writes a self-contained Python executable to `~/.local/bin/quaid` and merges its five hook commands into `.codex/hooks.json`. All registered worktrees use that executable. Keep its Python interpreter available.

The installer pairs the canonical checkout path with a random identifier in Git’s per-worktree administrative directory. The private `enabled/` directory stores registrations keyed by path. Hook and BB requests must match the registration and identifier. Recreating a worktree at the same path gives it a new identity.

## Recall

1. Resolve the Git root and `HEAD`. The root and worktree identifier determine the SQLite database filename.
2. Compare `HEAD` with the indexed revision. On a miss, read a bounded local Git log, filter likely credentials and replace the FTS5 index and revision in one transaction.
3. For an empty query, return recent commits in log order. For a search, match any of up to 12 distinct terms and rank with BM25, weighting subjects above paths and paths above bodies.
4. Check the separate observations table for one [eligible handoff](MEMORY.md#handoffs). Recheck the root and `HEAD` before returning results. If either changed, discard the result.

## Agent integration

| Event | Action |
| --- | --- |
| Codex `SessionStart` | Request a brief, including after compaction. |
| Codex `UserPromptSubmit` | Search using the last 4,096 characters of the prompt. |
| Codex `PostToolUse`, `Interrupt` | Record a coarse tool outcome or interruption. |
| Codex `Stop`, BB `thread.idle` | Record the event and check the final reply for a handoff. |
| BB `quaid_recall` | Run a brief or search in the thread’s registered checkout. |

Codex recall hooks quote evidence and use a bounded cache of hashes to suppress repeated lines. BB passes requests to the installed executable as JSON over stdin. Both adapters return empty results on invalid input or timeout so a failed lookup does not block the session.

## Verification

Run the integration suite from the repository root with Python 3.10+ and SQLite FTS5.

```sh
python3 -m unittest discover -s tests -v
```

Set `QUAID_TEST_CODEX=1` with Codex installed to check hook delivery in disposable homes against a loopback model endpoint. The [BB plugin checks](bb-plugin-quaid/README.md#verification) cover its host and tool boundaries.
