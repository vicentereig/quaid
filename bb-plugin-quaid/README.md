# Quaid for BB

A headless BB 0.52 plugin for local Codex threads. It uses the BB server
user's installed `~/.local/bin/quaid-memory bb`. The executable checks
checkout registration and handles redaction. If using `QUAID_HOME`, set the
same absolute path for the BB server and the installer.

The native `quaid_recall` tool accepts only a query. Its instructions ask
Codex to request a brief with an empty query when native context is missing. BB's
synchronous configuration callback cannot await workspace checks, so the
brief depends on Codex calling the tool. Returned evidence enters the
calling agent's context.

On `thread.idle` the plugin passes the final assistant reply to the local
executable over stdin. Both operations require a single ready Git workspace
on BB's primary host. Additional paths, linked work environments, remote
hosts, missing executables and failed lookups yield no results. The plugin
sends no thread messages and makes no external network requests.

## Verification

Run from this directory with Node 22.6+ and BB 0.52.

```sh
npm ci --ignore-scripts
bb plugin types --check
npm test
npm run build
```

Tests use the SDK's fake BB host and a temporary executable to check tool
selection, scope, stdin, capture and failures. The server bundle was also
checked with BB 0.52.0, SDK 0.6.255 and the real Quaid snapshot in an
isolated home. A Git brief returned citations and duplicate idle events
produced one observation per event. Two fresh Codex workflow workers on a live BB installation recovered a historical Git decision and transferred a distinct tentative note through the native tool.
