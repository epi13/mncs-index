# mncs-index

<!-- MNCS:generated:begin -->
## Project entry

A machine-native, highly concurrent indexing and query engine for the MNCS ecosystem, providing deterministic incremental indexing across source code, RFCs, artifacts, tests, diagnostics, and project metadata.

```bash
python3 -m pytest tests -q
```

Declared capabilities (declarations do not establish execution health):

- `derived-index/2` — query-contract (experimental)
- `store-feed-projection/1` — query-contract (experimental)

Semantic sources and ownership: `.mncs/projections.json`.
<!-- MNCS:generated:end -->

A machine-native, highly concurrent indexing and query engine for the MNCS ecosystem, providing deterministic incremental indexing across source code, RFCs, artifacts, tests, diagnostics, and project metadata.

## Status (first working implementation)

This repository now contains a **working deterministic corpus indexer**:

- Real MNCS kernels in `src/*.mncs` (content digests, byte classification,
  symbol validation, kind classification, canonical ordering, query
  matching, change classification) — every semantic decision is MNCS.
- A thin host runner in `runner/mncs_index/` (discovery, thread pools,
  bounded queues, canonical merge, SHA-256, store, query CLI, polling
  watch) — effects MNCS cannot yet express, each mapped to a pressure entry.
- 60+ pytest tests proving worker-count equivalence, repeatability,
  schedule perturbation convergence, incremental == rebuild, query
  determinism, failure publication, stress, and watch following.
- A grounded pressure registry (`pressure/registry.md`, 12 entries with
  reproducers) against current `mncs-language`.

What does not exist yet: MNCS-native threads/channels/filesystem (P0
pressure), in-process kernel invocation (P2), crypto digests in MNCS (P1),
event-driven watching (P1). See [Pressure](#pressure) and
`pressure/registry.md`.

## Founding invariant

> For a fixed input snapshot and configuration, changing concurrency may change throughput and execution order, but must not change the canonical index or query meaning.

```text
index(snapshot, workers = 1)  -> H
index(snapshot, workers = 2)  -> H
index(snapshot, workers = 8)  -> H
index(snapshot, workers = 32) -> H
```

Proven by `tests/test_determinism.py` and `tests/test_stress.py`.

## Quick start

Prerequisites: Python 3.10+, pytest, and a built `mncs-language` executor
(`cargo build -p mncs-cli` in a sibling checkout, or set `MNCS_BIN`).

```bash
# Build an index over a corpus directory
PYTHONPATH=runner python3 -m mncs_index.cli build \
  --corpus tests/fixtures/corpus --store /tmp/demo-store --workers 8

# Query it
PYTHONPATH=runner python3 -m mncs_index.cli query --store /tmp/demo-store --term index
PYTHONPATH=runner python3 -m mncs_index.cli query --store /tmp/demo-store --kind 1
PYTHONPATH=runner python3 -m mncs_index.cli query --store /tmp/demo-store --path a.mncs

# Incremental follow-up after changing files
PYTHONPATH=runner python3 -m mncs_index.cli build \
  --corpus tests/fixtures/corpus --store /tmp/demo-store --workers 8 --incremental

# Polling watch (baseline must exist first)
PYTHONPATH=runner python3 -m mncs_index.cli watch \
  --corpus tests/fixtures/corpus --store /tmp/demo-store --generations 2
```

## Testing

```bash
python3 -m pytest tests/ -q            # full default suite (bounded for CI)
python3 -m pytest tests/ -q --run-slow # + megabyte-scale determinism
```

Suite map:

| File | Proves |
|------|--------|
| `test_kernels.py` | Every MNCS kernel function pinned by execution |
| `test_differential.py` | Kernels agree with independent oracles on seeded random inputs |
| `test_determinism.py` | Worker counts / seeds / delays / queues converge; real overlap happened |
| `test_incremental.py` | `incremental(A→B) == rebuild(B)` for add/remove/change/rename/multi |
| `test_query.py` | Query classes, canonical order, limits, repeatability |
| `test_failure.py` | Failed builds never publish; typed errors; cancellation |
| `test_stress.py` | 140+ files, duplicates, deep paths, skewed sizes, workers to 32 |
| `test_watch.py` | Polling watcher follows mutations to equivalent generations |

## How the pieces fit

Discovery calls the MNCS kind kernel before opening files. It admits
extensionless names and recognized suffixes, caching decisions for each
walk. Builds and watchers reuse their kernel bridge. Standalone discovery
also needs an MNCS executor, either embedded or via the CLI.

```text
corpus files
    |
    v  host: discover.py (walk/read/normalize; PRESS-003)
bounded work queue (PRESS-002)
    |
    +--> kernel workers: ONE `mncs execute` per item (PRESS-001/010)
    |       digest.mncs  leaf/combine/fold  (content identity)
    |       scan.mncs    classify/validate/token digests
    |       kind.mncs    extension -> kind rank
    |       order.mncs   compare/match/change verdicts
    v
deterministic assembly (ordered Merkle tree, carry fix-up)
    |
    v
canonical merge (sort by the MNCS-specified rule; PRESS-005)
    |
    +--> canonical bytes -> SHA-256 (PRESS-006) + MNCS fold
    +--> atomic publish (tmp + rename)
    +--> query readers / incremental base / watcher
```

## MNCS implementation ratio

| Layer | Language | Evidence |
|-------|----------|----------|
| Content digest fold + tree combine | MNCS (`src/digest.mncs`) | kernel + differential tests |
| Byte classes, token validity/digests | MNCS (`src/scan.mncs`) | kernel + differential tests |
| Discovery admission and kind classification | MNCS (`src/kind.mncs`) | kernel tests |
| Ordering, matching, change verdicts | MNCS (`src/order.mncs`) | kernel + differential tests |
| Watch quiet periods, validation cadence and publication decisions | MNCS (`src/watch.mncs`) | cadence, hint collision and mutation tests |
| Filesystem traversal and reads, threads, queues, merge scale-out, SHA-256, store, CLI | Python (temporary) | labeled per-module; PRESS-001/002/003/006 |

Host scale-out code that mirrors an MNCS rule (lexicographic sort,
substring search beyond 8 B, token splitting) is differentially tested
against the kernel, never trusted silently.

## Pressure

Twelve grounded entries: `pressure/registry.md`, plus minimal MNCS
reproducers under `pressure/reproducers/`. Highest-priority next language
work: in-process/batch kernel invocation (PRESS-010), `u64` traversal
domains (PRESS-005), crypto digests (PRESS-006), and the remaining
filesystem/concurrency effects.

## Layout

```text
.
├── rfcs/                 Project design decisions
├── docs/                 Architecture, integrations, testing and pressure guidance
├── src/                  MNCS kernels (*.mncs) + execution corpora notes
├── runner/mncs_index/    Thin host infrastructure (temporary, labeled)
├── tests/                Pytest suites + fixtures + test-only oracles
├── pressure/             Registry + minimal reproducers
├── evidence/             Recorded runs (hashes, timings, worker matrices)
├── .github/              Foundation contract + index CI
├── AGENTS.md
├── CONTRIBUTING.md
├── ROADMAP.md
└── SECURITY.md
```

## RFCs

1. [RFC 0001 — Project Charter and Architecture](rfcs/0001-project-charter.md)
2. [RFC 0002 — Deterministic Concurrent Indexing](rfcs/0002-deterministic-concurrent-indexing.md)
3. [RFC 0003 — Canonical Index Model](rfcs/0003-canonical-index-model.md)
4. [RFC 0004 — Query Model](rfcs/0004-query-model.md)
5. [RFC 0005 — Incremental and Watch Model](rfcs/0005-incremental-watch-model.md)
6. [RFC 0006 — Language Pressure Methodology](rfcs/0006-language-pressure-methodology.md)

## License

Apache-2.0.

### Parallel persistent builds on Linux

Pass the VM repository root as a fifth argument to scripts/build-leased-tree.sh
or fourth argument to scripts/check-native-tree.sh. Keep both executables and
the pinned application and library trees private and immutable. With a worker
count of 2–8 the leased launcher runs build, build-inc and watch-step in tree
mode with a single fixed process grant. Projection uses the requested ceiling.
Digest and MNCS declaration work use the same ceiling in batches of up to eight documents (4096
bytes each). Empty documents retain the initial digest. Incremental builds
still digest the snapshot before classifying unchanged entries. Workers parse declarations alongside the digest. The parent attaches the
final owner digest and merges symbols by document ordinal and declaration
sequence under the exclusive view lease before publication.
The parent trusts the installed worker for digest computation, checks frame
length and counts, and exits 7 before publication on worker failure. Re-run
after restoring the worker. One worker selects the original serial application.

Rebuild both executables together for the paged worker profile. Its fixed
`page` argument selects a 9-byte header (big-endian FNV state and a 0 or 1
open-word flag) plus up to 1015 document bytes. A 33-byte reply carries
the original four 64-bit fields (page length, state, word and newline
deltas) and the next open-word flag. Digest-only inputs take at most five rounds.
For MNCS inputs, the first two requests set bit 2 in the open-word byte
and offer at most 768 bytes each. A worker consumes up to twelve newline
or 64-byte segments per request, preserving the serial 24-segment limit.
The digest covers exactly the consumed prefix. The next request starts
at the returned byte count, including any suffix the previous worker
left unread. A declaration reply sets bit 7 in the open-word byte and
appends zero to twelve 64-byte symbol records. Local sequence numbers
start at zero and the owner is zero until the full digest is known.
The supervisor checks framing, kinds, sizes, ordinals and ownership.
It needs at most seven rounds per batch, skips finished documents and
preserves the serial 64-symbol generation limit. Use compiler b793f81 or later and VM 5486368 or later.
No document data is passed in arguments. The zero-argument digest worker
retains its original raw stdin and 32-byte response.

Leased tree builds admit 64 documents and up to 1022 total entries before
publication. The 1024-entry provider needs room for a new generation and
temporary HEAD. The tree marker and internal .idx-* history consume listing
space but no document slots. Prepared digests follow eligible-document
order across the two passes of the exclusively leased scan.
