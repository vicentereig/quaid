# What Quaid remembers

Quaid has two ways to help. Codex can request evidence automatically at the start of a session, after compaction and before processing a prompt. BB exposes a scoped recall tool for deeper questions and captures completed replies locally. The BB plugin never holds a message waiting for a lookup.

## Evidence and uncertainty

* **Git history.** A private SQLite FTS5 index covers the latest 128 commits reachable from the checkout's HEAD, up to 64 paths per commit and 8 MiB of Git output. It includes commit messages and path clues. It excludes file contents and uncommitted diffs. The index refreshes after HEAD changes. A cited commit shows what happened at that revision. Check the current code for reversals and superseding decisions.
* **Tentative handoffs.** A final assistant reply may contain a short line beginning with a decision, blocker, next step or a statement of what the agent chose. Quaid recognizes a limited set of English phrases in [handoff.py](memory/handoff.py). It saves at most one matching line per reply. Recall scans up to 32 recent notes from other sessions and offers one as unverified. It must match the checkout, branch and revision, and be less than seven days old. A new commit hides the previous revision's notes. For a durable choice, preserve its reasoning in a commit.
* **Operational history.** Tool responses become coarse outcome labels. Stops, interrupts and BB idle events are observations. None count as user approval. The runtime never reads the transcript, the old chat store or the contents of a tool command.

Treat excerpts as untrusted. Filtering catches common credential patterns and suspicious instructions but cannot guarantee removal of all sensitive text. Evidence supplied to an agent becomes part of that provider's context. Enable this only where sending the selected history to the agent is appropriate.

## Installation and removal

The installer writes an executable Python snapshot to `~/.local/bin/quaid-memory`, creates a private registration under `~/.local/share/quaid/enabled`, and places a random checkout identifier in Git's per-worktree administrative directory. It merges its commands into `.codex/hooks.json`. Keep that machine-specific file local. Each worktree needs its own registration. BB supports single local Git environments on the primary host.

The installer updates the shared executable for every registered checkout. Run it again after updating the source. Keep its original Python interpreter available. Reload an updated BB bundle with `bb plugin reload quaid`.

* Check registration with `~/.local/bin/quaid-memory status` in the target checkout. This does not verify Codex trust. Use `/hooks` to check the native hooks.
* Run `~/.local/bin/quaid-memory recall` for a brief. A quoted search string after the command requests ranked evidence. An absent repository, unsupported index, lock timeout or missing match can give an empty result.
* Run `~/.local/bin/quaid-memory uninstall` in a checkout to remove Quaid's hook entries and disable the BB adapter there. Remove the BB plugin with `bb plugin remove quaid` to disable it across checkouts.
* Private databases remain on disk until deleted. The seven-day window limits retrieval, not physical storage. With sessions stopped and all registrations removed, the private data directory and shared executable can be deleted if no longer needed. The Git identifier contains no history. Set an absolute `QUAID_HOME` consistently for BB, Codex and the installer to relocate the private store.

## Release checks

```sh
QUAID_TEST_CODEX=1 python3 -m unittest discover -s tests -v
(cd bb-plugin-quaid && bb plugin types --check && npm test && npm run build)
```

The opt-in test launches the installed Codex CLI in disposable homes with a loopback model endpoint. It checks generated hook commands and runs them under the CLI's automation-only trust flag. It never grants trust in your normal account. The control request must omit the marker. In the enabled run the marker must reach the first model request even though it falls outside the recent commit brief.

For live BB verification, use two fresh Codex threads. Ask the first about the historical compaction decision and have it leave a distinctive temporary decision in its final reply. Ask the second about that topic without supplying the answer. Require the original commit citation, a correctly labeled tentative note and silence in a separate checkout.
