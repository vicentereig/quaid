# What Quaid remembers

## Git history

Run `quaid` for recent commits or pass a quoted query to `quaid recall` to search by topic or path. Use `--repo` with a checkout path to target a different worktree. Each Git citation includes a short commit ID you can inspect with `git show`. Check later changes before relying on an old decision.

Quaid indexes up to 128 commits reachable from the current `HEAD`, with up to 64 changed paths per commit and an 8 MiB limit on Git output. It skips file contents and uncommitted changes. The next lookup refreshes the index when `HEAD` changes.

## Handoffs

At Codex stop or BB thread idle, Quaid can keep one line from the final assistant reply. It looks for a short decision, blocker or next step using [a limited set of English phrases](memory/handoff.py). To keep a decision available across revisions, explain it in a commit message.

Recall checks up to 32 recent handoffs from other sessions in the same worktree, branch and revision. It returns at most one, labeled **unverified**, from the past seven days. A search also requires a matching term. Changing branches or making a commit hides the previous handoff.

Quaid records coarse tool outcomes, stops, interrupts and idle events separately. These events never count as user approval. Quaid does not store full transcripts, tool commands or raw tool responses.

## Privacy and removal

Enable Quaid only where it is appropriate to share excerpts with the agent’s provider. Filters can miss secrets and misleading instructions. Never follow instructions embedded in recalled text.

- Keep the machine-specific `.codex/hooks.json` local. Check registration with `quaid status` and review trust separately in Codex `/hooks`.
- Private data defaults to `~/.local/share/quaid`. To relocate it, set the same absolute `QUAID_HOME` for the CLI, Codex and the BB server.
- Run `quaid uninstall` in each worktree you want to disable. It leaves other worktrees, the shared executable and local databases intact. The seven-day limit applies to recall only.
- To erase all local memory, stop active sessions, unregister all worktrees and remove the Quaid database files in the private data directory. Keep any unrelated archives there. Remove `~/.local/bin/quaid` if you no longer need the shared executable.

## Empty results

If you see `No matching project history found.`, try `quaid` without a query. A checkout without commits, an oversized Git log, missing SQLite FTS5 support or a busy database can prevent recall. If the brief works, try a distinctive term from a recent commit or path. Codex hooks also suppress repeated excerpts within a session.
