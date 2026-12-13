# Quaid for BB

The plugin lets local Codex threads search the same project memory as the CLI. It requires a single ready Git workspace on BB’s primary host. Remote hosts, additional paths and linked work environments are excluded.

## Install

With BB 0.52+, Node 22.6+ and npm available, install Quaid and register a trusted checkout if you haven’t already.

```sh
brew install vicentereig/tap/quaid
quaid install
```

Build the plugin once in a writable directory. Keep the copy in place because BB uses its local path.

```sh
plugin="$HOME/.local/share/bb-plugin-quaid"
mkdir -p "$plugin" &&
  cp -R "$(brew --prefix quaid)/libexec/bb-plugin-quaid/." "$plugin/" &&
  chmod -R u+rwX "$plugin" &&
  (cd "$plugin" && npm ci --ignore-scripts && npm run build) &&
  bb plugin install "$plugin"
```

Start a fresh Codex thread. The BB server must have access to the same `~/.local/bin/quaid` and private data as the installer. If you set `QUAID_HOME`, use the same absolute path for both.

## Behavior

- `quaid_recall` accepts a single `query` string of up to 1,024 characters. An empty string requests a brief. When native hook context is missing, the brief depends on Codex calling the tool.
- On `thread.idle`, BB sends the final assistant reply to the local executable over stdin. Quaid can retain one tentative handoff line. It treats idle events as observations only.
- Failed checks and timeouts yield no context. The plugin makes no external network requests. Recalled text enters the agent’s context and may contain sensitive or misleading material. Verify it against the checkout.

Run `quaid uninstall` to disable integration in the current worktree or `bb plugin remove quaid` to remove the plugin from BB.

## Verification

Run from the writable copy after installing dependencies.

```sh
bb plugin types --check
npm test
npm run build
```
