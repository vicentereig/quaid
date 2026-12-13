# quaid

![Quaid — Remember why. Shared project memory for BB and Codex.](assets/quaid-logo.png)

**Remember why.** Quaid helps a fresh Codex session find the reasoning behind a change. It searches recent Git messages and paths, cites the commits, and can surface one tentative handoff from another session in the same worktree.

## Get started

Run these commands in a trusted Git checkout with local history.

```sh
brew install vicentereig/tap/quaid
quaid install
```

Review the five commands in Codex `/hooks` before enabling them. Start a fresh session to get a brief and relevant history as you work. Repeat `quaid install` for each worktree you want to enable.

| Command | What it does |
| --- | --- |
| `quaid` | Show a brief with up to three recent commits. |
| `quaid recall "search terms"` | Rank matches from commit messages and changed paths. Omit the query for the brief. |
| `quaid status` | Check whether this worktree is registered. |
| `quaid uninstall` | Remove Quaid’s hooks and registration here. Local data stays on disk. |
| `quaid --version` | Print the installed version (`quaid 0.2.0` for this release). |

The optional [BB plugin](bb-plugin-quaid/README.md) adds `quaid_recall` to local Codex threads. Build it from a writable copy of `$(brew --prefix quaid)/libexec/bb-plugin-quaid`.

Quaid indexes history locally. Excerpts delivered to an agent become part of its context. Treat them as untrusted evidence and check the current code before acting.

Read [what Quaid remembers](MEMORY.md) for scope and retention or [how recall works](ARCHITECTURE.md) for implementation details.

## License

MIT
