# LocalBrain

**A local document ingestion and retrieval service. It watches folders, parses and chunks files, stores them in SQLite + LanceDB + Kuzu, and serves keyword and hybrid (BM25 + vector + graph) search over a FastAPI API.**

[![tests](https://github.com/ManzilS/LocalBrain/actions/workflows/tests.yml/badge.svg)](https://github.com/ManzilS/LocalBrain/actions/workflows/tests.yml)
[![Python](https://img.shields.io/badge/python-3.12+-blue.svg)]()
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Status](https://img.shields.io/badge/status-active%20development-orange.svg)]()

---

## What it does

LocalBrain turns a folder of documents into a searchable index on your own machine.

- **Watches and ingests** files from the folders you allow (`access.config.json`), with debouncing, a settle time and periodic rescans.
- **Parses** text, markdown, code and PDF out of the box, plus exported chats from ChatGPT, Claude and Gemini. Office, image, audio and archive parsers are plugins you switch on in `plugins.yaml`.
- **Content-defined chunking** (Gear-hash rolling window) that snaps cut points to paragraph breaks, headings and function boundaries, so a small edit doesn't reshuffle every chunk. Chunks are fingerprinted and deduplicated.
- **Three stores:** SQLite for metadata and FTS5 keyword search, LanceDB for vectors, Kuzu for a knowledge graph built from the chunks.
- **Hybrid retrieval:** an intent router sends specific questions to Reciprocal Rank Fusion over BM25 and vector hits, multi-hop questions to the same plus N-hop graph context, and broad "what are the themes" questions to graph community summaries (GraphRAG).
- **Router handoff:** embeddings and OCR are requested from [router](https://github.com/ManzilS/router) through a backpressure queue, so you choose local or hosted models in one place.
- **Maintenance:** a janitor handles deletes (tombstones), journal sync and reindexing when enough of the index has changed.

## Why

Most RAG tooling assumes you'll send documents to a third-party API. For a lot of people and teams (healthcare, legal, anyone with IP they can't share) that's a non-starter. LocalBrain keeps ingestion, storage and retrieval on your machine, and only talks to the model endpoint you point it at.

## Architecture

```
  files ──▶ FileWatcher ──▶ ScopeGate ──▶ Parsers ──▶ CDC chunker ──▶ dedup
                                                                       │
                    ┌──────────────────────┬───────────────────────────┤
                    ▼                      ▼                           ▼
             SQLite (+FTS5)           LanceDB (vectors)          Kuzu (graph)
                    │                      ▲                           │
                    │             router (embeddings, OCR)             │
                    └──────────────┬───────────────────────────────────┘
                                   ▼
                     HybridSearchEngine (intent router + RRF)
                                   │
                              FastAPI /v1/*
```

The full component diagram is in [ARCHITECTURE.md](ARCHITECTURE.md).

## Quickstart

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/ManzilS/LocalBrain
cd LocalBrain
uv sync
cp .env.example .env          # optional: change port, data dir, router URL

# choose which folders LocalBrain may read
#   edit access.config.json → "watch_roots": ["~/Documents/Projects"]

uv run localbrain             # starts the API on http://127.0.0.1:8090
```

Then, in another terminal:

```bash
# ingest one file now (watched folders are picked up automatically)
curl -X POST http://127.0.0.1:8090/v1/ingest \
  -H "Content-Type: application/json" \
  -d '{"path": "~/Documents/Projects/notes.md"}'

# keyword search (SQLite FTS5, no router needed)
curl "http://127.0.0.1:8090/v1/search?q=router%20middleware&mode=keyword"

# hybrid search (BM25 + vectors + graph; needs router running for embeddings)
curl "http://127.0.0.1:8090/v1/search?q=how%20does%20ingestion%20work&mode=hybrid"
```

For a sandboxed end-to-end run of the GraphRAG stack in a temp directory:

```bash
uv run python scripts/e2e_test.py
```

## API

| Path | Method | Description |
|---|---|---|
| `/health` | GET | Health check with queue depths |
| `/v1/ingest` | POST | Ingest a file path now |
| `/v1/files` | GET | List ingested files (filter by `status`) |
| `/v1/files/{file_id}` | GET | One file's record |
| `/v1/search` | GET | `q`, `limit`, `mode` = `keyword` \| `hybrid` (`semantic` is reserved) |
| `/v1/queue` | GET | Ingestion queue status |
| `/v1/janitor/sync` | POST | Run journal sync |
| `/v1/janitor/purge` | POST | Purge tombstoned records |

## Testing

```bash
uv sync --group dev
uv run pytest
```

The suite covers chunking, parsers, ingress, the vault, retrieval, the janitor, router handoff and the gateway.

## Status

- [x] Folder watching, startup scan and manual ingest
- [x] Text, markdown, code, PDF and AI-chat-export parsers
- [x] Content-defined chunking with dedup
- [x] SQLite + FTS5, LanceDB and Kuzu stores
- [x] Hybrid search with intent routing and RRF
- [x] Router handoff for embeddings and OCR
- [ ] Query-side semantic mode (`mode=semantic`)
- [ ] Re-ranking layer
- [ ] Web UI

## Design notes

**Why hybrid storage?** Vector similarity alone misses exact matches (names, IDs, quoted phrases). FTS5 alone misses paraphrases. RRF over both covers both kinds of query with little extra complexity, and the graph adds context that neither finds on its own.

**Why content-defined chunking?** Fixed-size chunkers split mid-sentence, mid-function and mid-bullet, and any edit near the top of a file shifts every chunk after it. Content-defined cut points that snap to structural boundaries keep chunks stable, which also makes dedup and incremental re-indexing cheap.

## License

[MIT](LICENSE)

## About

Built by [Manzil "Nick" Sapkota](https://github.com/ManzilS), open to AI/ML engineer roles. [Email](mailto:manzilsapkota@gmail.com) · [LinkedIn](https://www.linkedin.com/in/manzilsapkota/)
