# quaid

![quaid](assets/quaid-logo.png)

Quaid helps a fresh Codex session recover why a project works the way it does. It searches local Git history, cites commits and can carry one tentative decision or blocker between BB threads. It works without a model key, browser login, embedding service or conversation export.

## Project memory for Codex and BB

On a trusted local checkout, run the installer once from Quaid with Python 3.10+ and SQLite FTS5. For another checkout, pass its absolute path with `--repo`. Review the five generated commands in Codex `/hooks` before relying on native prompt delivery. Repeat the review if Codex flags a change.

```sh
bin/quaid-memory install
```

With BB 0.52 and Node 22.6+ installed, add the local BB plugin once. It uses the same registered checkout and private index.

```sh
(cd bb-plugin-quaid && npm ci --ignore-scripts && npm run build)
bb plugin install ./bb-plugin-quaid
```

Start a fresh Codex session in the checkout and continue working normally. Native hooks add recent history and look up relevant evidence before a prompt. Without trusted native hooks, [BB's plugin](bb-plugin-quaid/README.md) asks the agent to call its recall tool. That fallback depends on tool use. The [memory guide](MEMORY.md) explains scope, retention, troubleshooting and verification.

## Legacy chat archive

The Rust CLI below operates separately. Project memory never connects to chat providers. The historical browser-based connectors depend on consumer web sessions and may conflict with provider terms. Review those terms before use.

## Features

- **ChatGPT sync** — Pull all conversations via browser auth
- **Claude sync** — Pull all conversations via browser auth
- **Fathom sync** — Meeting transcripts via API key
- **Granola sync** — Meeting notes from local app
- **Attachment downloads** — Images and files from ChatGPT and Claude
- **Incremental sync** — Only pull new/updated conversations with `--new-only`
- **Parallel pipeline** — Multi-threaded sync with configurable worker pools
- **Parquet storage** — Columnar format for efficient querying with DuckDB
- **Semantic search** — Deterministic local embeddings today, ONNX backend planned
- **Hybrid search** — Combine full-text and embedding-based ranking
- **Auto-compaction** — Embeddings consolidated automatically after pull
- **Full-text search** — SQLite FTS across all providers
- **Secure credentials** — Tokens stored in system keychain
- **Export** — JSONL, JSON, or Markdown formats

## Install

```bash
cargo install --path .
```

## Usage

```bash
# Authenticate (opens browser)
quaid chatgpt auth
quaid claude auth
quaid fathom auth
quaid granola auth

# Pull conversations from all providers
quaid pull

# Pull from specific provider
quaid chatgpt pull

# Pull only new/updated conversations
quaid pull --new-only

# Search across all chats (full-text)
quaid search "kubernetes deployment"

# Semantic search (vector similarity)
quaid search "how to deploy apps" --semantic

# Hybrid search (FTS + semantic combined)
quaid search "kubernetes" --hybrid

# Manually compact embeddings (auto-runs after pull)
quaid compact

# Export to file
quaid export backup.jsonl --format jsonl

# Export markdown for all conversations into a directory
quaid export backup/ --format markdown

# View stats
quaid stats
```

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for detailed system design, pipeline diagrams, and concurrency model.

## Coming Soon

- [ ] Gemini support

## License

MIT
