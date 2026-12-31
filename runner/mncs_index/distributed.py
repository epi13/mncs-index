"""Distributed partition planning, Fabric worker execution, and deterministic merge.

Rights & Provenance Phase IV-D / PRESS-019:

- Versioned wire contracts:
  - ``mncs.partition.plan/1``: deterministic working-set partition plan with
    explicit generation, dependency digest, and bounded row/byte envelopes
    (``<= 65,536`` rows per partition).
  - ``mncs.partition.output/1``: worker-produced partition payload carrying
    canonical ``partition_hash``, ``dependency_digest``, ``generation``,
    ``row_count``, and normalized per-file doc/term/rich records.
- Native MNCS admission & completeness:
  Every delivered partition envelope is admitted through ``src/partition.mncs``
  (``mncs.index.partition.v1::admit_delivery`` and ``merge_completeness``).
- Idempotent deterministic merge:
  Duplicate deliveries with matching hash are ignored cleanly; conflicting
  digests are quarantined fail-closed; stale/future generations and over-budget
  deliveries are rejected fail-closed; reordered/delayed deliveries converge
  byte-for-byte to local ``build_snapshot_v2``.
- Fabric transport:
  Dispatches bounded EA-NEXT-002 zip bundles (``@python``, ``DECLARED_OFFLINE``,
  ``stdout`` + ``partition-output.json`` SHA-256 receipt cross-check) through
  ``mncs_fabric.api.FabricClient`` (both hermetic local workers and live
  enrolled remote workers such as ``worker-03``).
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .bridge import Bridge
from .discover import CorpusSnapshot, FileItem as CorpusItem, discover_concurrent
from .extract import (
    DECL_BY_CODE,
    FileRich,
    RichTables,
    extract_many,
    globalize,
    path_extension,
)
from .indexer import build_snapshot, finalize_v2, results_to_records
from .kernels import FNV_BASIS, Kernels
from .model import DocRecord, Snapshot, TermRecord
from .pipeline import BuildConfig, Pipeline

PARTITION_PLAN_SCHEMA = "mncs.partition.plan/1"
PARTITION_OUTPUT_SCHEMA = "mncs.partition.output/1"
DEFAULT_MAX_PARTITION_ROWS = 65_536
DEFAULT_MAX_PARTITION_BYTES = 1_500_000  # stay safely under Fabric's 2 MiB mTLS frame ceiling

ADMIT_OK = 0
ADMIT_DUPLICATE = 1
ADMIT_CONFLICT = 2
ADMIT_STALE = 3
ADMIT_FUTURE = 4
ADMIT_OVER_BUDGET = 5

MERGE_COMPLETE = 0
MERGE_INCOMPLETE = 1
MERGE_CONFLICT = 2
MERGE_EMPTY = 3


class DistributedError(Exception):
    """Fail-closed error in distributed partition planning, transport, or merge."""


def _canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _dependency_digest_for_items(items: list[CorpusItem]) -> str:
    parts = [
        {"path": it.path, "size": len(it.data), "sha256": _sha256_hex(it.data)}
        for it in sorted(items, key=lambda x: x.path)
    ]
    return "sha256:" + _sha256_hex(_canonical_json_bytes(parts))


def compute_partition_hash(envelope: dict[str, Any]) -> str:
    """Canonical SHA-256 over the immutable semantic payload of a partition output."""
    material = {
        "schema_version": envelope["schema_version"],
        "snapshot_id": envelope["snapshot_id"],
        "generation": envelope["generation"],
        "partition_id": envelope["partition_id"],
        "partition_index": envelope["partition_index"],
        "dependency_digest": envelope["dependency_digest"],
        "docs": envelope["docs"],
        "terms": envelope["terms"],
        "file_rich": envelope["file_rich"],
    }
    return "sha256:" + _sha256_hex(_canonical_json_bytes(material))


@dataclass(frozen=True)
class PartitionSpec:
    partition_id: str
    partition_index: int
    generation: int
    snapshot_id: str
    dependency_digest: str
    file_paths: tuple[str, ...]
    total_bytes: int
    max_rows: int
    plan_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "partition_id": self.partition_id,
            "partition_index": self.partition_index,
            "generation": self.generation,
            "snapshot_id": self.snapshot_id,
            "dependency_digest": self.dependency_digest,
            "file_paths": list(self.file_paths),
            "total_bytes": self.total_bytes,
            "max_rows": self.max_rows,
            "plan_digest": self.plan_digest,
        }


@dataclass(frozen=True)
class PartitionPlan:
    schema_version: str
    snapshot_id: str
    generation: int
    max_rows_per_partition: int
    max_bytes_per_partition: int
    partitions: tuple[PartitionSpec, ...]
    plan_identity: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "snapshot_id": self.snapshot_id,
            "generation": self.generation,
            "max_rows_per_partition": self.max_rows_per_partition,
            "max_bytes_per_partition": self.max_bytes_per_partition,
            "partition_count": len(self.partitions),
            "partitions": [p.to_dict() for p in self.partitions],
            "plan_identity": self.plan_identity,
        }


def plan_partitions(
    corpus: CorpusSnapshot,
    generation: int,
    *,
    partition_count: int = 2,
    max_rows_per_partition: int = DEFAULT_MAX_PARTITION_ROWS,
    max_bytes_per_partition: int = DEFAULT_MAX_PARTITION_BYTES,
) -> tuple[PartitionPlan, dict[str, list[CorpusItem]]]:
    """Deterministically partition a corpus into stable, bounded working sets.

    Files are assigned stably by `sha256(path) % target_buckets` and split further
    if any bucket exceeds `max_bytes_per_partition`, guaranteeing bounded payloads
    suitable for Fabric transport and `<= 65,536` rows per partition.
    """
    if max_rows_per_partition < 1 or max_rows_per_partition > DEFAULT_MAX_PARTITION_ROWS:
        raise ValueError(
            f"max_rows_per_partition must be in 1..{DEFAULT_MAX_PARTITION_ROWS}"
        )
    if partition_count < 1:
        raise ValueError("partition_count must be >= 1")

    ordered = sorted(corpus.items, key=lambda it: it.path)
    if not ordered:
        spec_material = {
            "partition_id": "p0000",
            "partition_index": 0,
            "generation": generation,
            "snapshot_id": corpus.snapshot_id,
            "dependency_digest": _dependency_digest_for_items([]),
            "file_paths": [],
            "total_bytes": 0,
            "max_rows": max_rows_per_partition,
        }
        spec = PartitionSpec(
            **spec_material,
            plan_digest="sha256:" + _sha256_hex(_canonical_json_bytes(spec_material)),
        )
        plan_body = {
            "schema_version": PARTITION_PLAN_SCHEMA,
            "snapshot_id": corpus.snapshot_id,
            "generation": generation,
            "max_rows_per_partition": max_rows_per_partition,
            "max_bytes_per_partition": max_bytes_per_partition,
            "partitions": [spec.to_dict()],
        }
        return (
            PartitionPlan(
                schema_version=PARTITION_PLAN_SCHEMA,
                snapshot_id=corpus.snapshot_id,
                generation=generation,
                max_rows_per_partition=max_rows_per_partition,
                max_bytes_per_partition=max_bytes_per_partition,
                partitions=(spec,),
                plan_identity="sha256:" + _sha256_hex(_canonical_json_bytes(plan_body)),
            ),
            {"p0000": []},
        )

    effective_buckets = min(partition_count, len(ordered))
    raw_buckets: list[list[CorpusItem]] = [[] for _ in range(effective_buckets)]
    for item in ordered:
        h = int.from_bytes(hashlib.sha256(item.path.encode("utf-8")).digest()[:8], "big")
        raw_buckets[h % effective_buckets].append(item)

    # Drop empty hash buckets and enforce max_bytes_per_partition by splitting deterministically.
    final_buckets: list[list[CorpusItem]] = []
    for bucket in raw_buckets:
        if not bucket:
            continue
        cur: list[CorpusItem] = []
        cur_bytes = 0
        for item in sorted(bucket, key=lambda it: it.path):
            sz = len(item.data)
            if cur and cur_bytes + sz > max_bytes_per_partition:
                final_buckets.append(cur)
                cur = [item]
                cur_bytes = sz
            else:
                cur.append(item)
                cur_bytes += sz
        if cur:
            final_buckets.append(cur)

    # Sort final buckets by their lexicographically smallest file path for complete stability.
    final_buckets.sort(key=lambda grp: grp[0].path)

    specs: list[PartitionSpec] = []
    by_id: dict[str, list[CorpusItem]] = {}
    for idx, items in enumerate(final_buckets):
        pid = f"p{idx:04d}"
        dep_digest = _dependency_digest_for_items(items)
        paths = tuple(it.path for it in items)
        total_bytes = sum(len(it.data) for it in items)
        spec_material = {
            "partition_id": pid,
            "partition_index": idx,
            "generation": generation,
            "snapshot_id": corpus.snapshot_id,
            "dependency_digest": dep_digest,
            "file_paths": list(paths),
            "total_bytes": total_bytes,
            "max_rows": max_rows_per_partition,
        }
        spec = PartitionSpec(
            partition_id=pid,
            partition_index=idx,
            generation=generation,
            snapshot_id=corpus.snapshot_id,
            dependency_digest=dep_digest,
            file_paths=paths,
            total_bytes=total_bytes,
            max_rows=max_rows_per_partition,
            plan_digest="sha256:" + _sha256_hex(_canonical_json_bytes(spec_material)),
        )
        specs.append(spec)
        by_id[pid] = items

    plan_body = {
        "schema_version": PARTITION_PLAN_SCHEMA,
        "snapshot_id": corpus.snapshot_id,
        "generation": generation,
        "max_rows_per_partition": max_rows_per_partition,
        "max_bytes_per_partition": max_bytes_per_partition,
        "partitions": [s.to_dict() for s in specs],
    }
    plan = PartitionPlan(
        schema_version=PARTITION_PLAN_SCHEMA,
        snapshot_id=corpus.snapshot_id,
        generation=generation,
        max_rows_per_partition=max_rows_per_partition,
        max_bytes_per_partition=max_bytes_per_partition,
        partitions=tuple(specs),
        plan_identity="sha256:" + _sha256_hex(_canonical_json_bytes(plan_body)),
    )
    return plan, by_id


def execute_partition_local(
    spec: PartitionSpec,
    items: list[CorpusItem],
    kernels: Kernels,
    *,
    workers: int = 2,
    worker_id: str = "local-embed",
) -> dict[str, Any]:
    """Execute one partition locally using the retained MNCS `Kernels` bridge."""
    sub_corpus = CorpusSnapshot(
        root="<partition>",
        items=list(items),
        snapshot_id=spec.snapshot_id,
        skipped=0,
    )
    cfg = BuildConfig(workers=workers, mncs_digest=False)
    pipeline = Pipeline(kernels, cfg)
    results = pipeline.build_all(sub_corpus)
    docs, terms = results_to_records(results)
    rich_inputs = [
        (it.path, kernels.classify_kind(path_extension(it.path)), it.data)
        for it in items
    ]
    file_riches = list(extract_many(rich_inputs, kernels, workers).values())
    return _pack_partition_output(
        spec=spec,
        docs=docs,
        terms=terms,
        file_riches=file_riches,
        worker_id=worker_id,
        execution_mode="local-embed",
    )


def _pack_partition_output(
    *,
    spec: PartitionSpec,
    docs: list[DocRecord],
    terms: list[TermRecord],
    file_riches: list[FileRich],
    worker_id: str,
    execution_mode: str,
) -> dict[str, Any]:
    docs_wire = [
        {
            "kind": d.kind,
            "path": d.path,
            "digest": d.digest,
            "size": d.size,
            "words": d.words,
            "lines": d.lines,
        }
        for d in sorted(docs, key=lambda x: x.sort_key())
    ]
    terms_wire = [
        {
            "path": t.path,
            "token": t.token,
            "tid": t.tid,
            "seq": t.seq,
        }
        for t in sorted(terms, key=lambda x: x.sort_key())
    ]
    rich_wire = [
        {
            "path": fr.path,
            "syms": [list(row) for row in fr.syms],
            "headings": [list(row) for row in fr.headings],
            "rels": [list(row) for row in fr.rels],
            "press": list(fr.press),
        }
        for fr in sorted(file_riches, key=lambda x: x.path)
    ]
    row_count = (
        len(docs_wire)
        + len(terms_wire)
        + sum(
            len(fr["syms"]) + len(fr["headings"]) + len(fr["rels"]) + len(fr["press"])
            for fr in rich_wire
        )
    )
    envelope: dict[str, Any] = {
        "schema_version": PARTITION_OUTPUT_SCHEMA,
        "snapshot_id": spec.snapshot_id,
        "generation": spec.generation,
        "partition_id": spec.partition_id,
        "partition_index": spec.partition_index,
        "dependency_digest": spec.dependency_digest,
        "row_count": row_count,
        "docs": docs_wire,
        "terms": terms_wire,
        "file_rich": rich_wire,
        "worker_id": worker_id,
        "execution_mode": execution_mode,
    }
    envelope["partition_hash"] = compute_partition_hash(envelope)
    return envelope


@dataclass
class DeliveryStats:
    admitted: int = 0
    duplicates_ignored: int = 0
    conflicts_quarantined: int = 0
    stale_rejected: int = 0
    future_rejected: int = 0
    over_budget_rejected: int = 0
    tampered_rejected: int = 0
    unknown_partition_rejected: int = 0


class PartitionMerger:
    """Deterministic, idempotent partition merger backed by native `src/partition.mncs`."""

    def __init__(self, plan: PartitionPlan, kernels: Kernels):
        self.plan = plan
        self.kernels = kernels
        self._specs: dict[str, PartitionSpec] = {
            p.partition_id: p for p in plan.partitions
        }
        self._admitted: dict[str, dict[str, Any]] = {}
        self._conflicts: dict[str, list[str]] = {}
        self.stats = DeliveryStats()
        self._lock = threading.Lock()

    def deliver(self, envelope: dict[str, Any]) -> tuple[str, int]:
        """Validate and admit one `mncs.partition.output/1` delivery.

        Returns `(outcome_label, native_verdict_code)`.
        """
        if not isinstance(envelope, dict) or envelope.get("schema_version") != PARTITION_OUTPUT_SCHEMA:
            with self._lock:
                self.stats.tampered_rejected += 1
            return ("invalid_schema", -1)

        pid = envelope.get("partition_id")
        spec = self._specs.get(str(pid))
        if spec is None or envelope.get("snapshot_id") != self.plan.snapshot_id:
            with self._lock:
                self.stats.unknown_partition_rejected += 1
            return ("unknown_partition", -1)

        delivered_gen = envelope.get("generation")
        if not isinstance(delivered_gen, int) or delivered_gen < 0:
            with self._lock:
                self.stats.tampered_rejected += 1
            return ("invalid_generation", -1)

        # Verify cryptographic partition hash and dependency binding before admitting
        try:
            expected_hash = compute_partition_hash(envelope)
        except (KeyError, TypeError, ValueError):
            with self._lock:
                self.stats.tampered_rejected += 1
            return ("tampered", -1)

        if envelope.get("partition_hash") != expected_hash:
            with self._lock:
                self.stats.tampered_rejected += 1
            return ("tampered", -1)

        # Check generation through native MNCS first if generation mismatches,
        # so stale/future deliveries get their exact native verdict even if
        # dependency_digest changed across generations.
        row_count = int(envelope.get("row_count", 0))
        actual_rows = (
            len(envelope["docs"])
            + len(envelope["terms"])
            + sum(
                len(fr["syms"]) + len(fr["headings"]) + len(fr["rels"]) + len(fr["press"])
                for fr in envelope["file_rich"]
            )
        )
        if row_count != actual_rows:
            with self._lock:
                self.stats.tampered_rejected += 1
            return ("row_count_mismatch", -1)

        with self._lock:
            existing = self._admitted.get(spec.partition_id)
            already_received = existing is not None
            hash_matches = (
                existing is not None
                and existing["partition_hash"] == envelope["partition_hash"]
            )

        verdict = self.kernels.partition_admit_delivery(
            expected_generation=spec.generation,
            delivered_generation=delivered_gen,
            already_received=already_received,
            hash_matches=hash_matches,
            row_count=row_count,
            max_rows=spec.max_rows,
        )

        with self._lock:
            if verdict == ADMIT_STALE:
                self.stats.stale_rejected += 1
                return ("stale", verdict)
            if verdict == ADMIT_FUTURE:
                self.stats.future_rejected += 1
                return ("future", verdict)
            if verdict == ADMIT_OVER_BUDGET:
                self.stats.over_budget_rejected += 1
                return ("over_budget", verdict)
            if verdict == ADMIT_DUPLICATE:
                self.stats.duplicates_ignored += 1
                return ("duplicate_idempotent", verdict)
            if verdict == ADMIT_CONFLICT:
                self.stats.conflicts_quarantined += 1
                self._conflicts.setdefault(spec.partition_id, []).append(
                    str(envelope["partition_hash"])
                )
                return ("conflict", verdict)
            # verdict == ADMIT_OK: also bind dependency_digest strictly to current plan
            if envelope.get("dependency_digest") != spec.dependency_digest:
                self.stats.conflicts_quarantined += 1
                self._conflicts.setdefault(spec.partition_id, []).append(
                    f"dependency_mismatch:{envelope.get('dependency_digest')}"
                )
                return ("dependency_mismatch", ADMIT_CONFLICT)
            self._admitted[spec.partition_id] = envelope
            self.stats.admitted += 1
            return ("admitted", verdict)

    def missing_partitions(self) -> list[PartitionSpec]:
        with self._lock:
            return [
                spec
                for spec in self.plan.partitions
                if spec.partition_id not in self._admitted
            ]

    def completeness_verdict(self) -> int:
        with self._lock:
            return self.kernels.partition_merge_completeness(
                expected_partitions=len(self.plan.partitions),
                received_partitions=len(self._admitted),
                conflict_count=sum(len(v) for v in self._conflicts.values()),
            )

    def finalize(
        self,
        *,
        with_mncs_digest: bool = True,
        fp_workers: int = 4,
    ) -> tuple[Snapshot, bytes]:
        """Deterministically merge all admitted partitions into a canonical-v2 Snapshot."""
        verdict = self.completeness_verdict()
        if verdict != MERGE_COMPLETE:
            missing = [p.partition_id for p in self.missing_partitions()]
            raise DistributedError(
                f"partition merge refused (native verdict={verdict}, missing={missing}, "
                f"conflicts={len(self._conflicts)})"
            )

        docs: list[DocRecord] = []
        terms: list[TermRecord] = []
        file_riches: list[FileRich] = []

        for spec in self.plan.partitions:
            env = self._admitted[spec.partition_id]
            for d in env["docs"]:
                docs.append(
                    DocRecord(
                        kind=int(d["kind"]),
                        path=str(d["path"]),
                        digest=int(d["digest"]),
                        size=int(d["size"]),
                        words=int(d["words"]),
                        lines=int(d["lines"]),
                    )
                )
            for t in env["terms"]:
                terms.append(
                    TermRecord(
                        path=str(t["path"]),
                        token=str(t["token"]),
                        tid=int(t["tid"]),
                        seq=int(t["seq"]),
                    )
                )
            for fr in env["file_rich"]:
                file_riches.append(
                    FileRich(
                        path=str(fr["path"]),
                        syms=[
                            (int(r[0]), str(r[1]), str(r[2]), int(r[3]))
                            for r in fr["syms"]
                        ],
                        headings=[
                            (int(r[0]), int(r[1]), str(r[2]), int(r[3]))
                            for r in fr["headings"]
                        ],
                        rels=[(str(r[0]), str(r[1])) for r in fr["rels"]],
                        press=[str(p) for p in fr["press"]],
                    )
                )

        docs.sort(key=lambda d: d.sort_key())
        terms.sort(key=lambda t: t.sort_key())
        tables: RichTables = globalize({fr.path: fr for fr in file_riches})
        return finalize_v2(
            self.kernels,
            self.plan.snapshot_id,
            self.plan.generation,
            docs,
            terms,
            tables,
            with_mncs_digest=with_mncs_digest,
            fp_workers=fp_workers,
        )


# Self-contained pure-Python portable worker script executed inside Fabric
# bubblewrap containment (`@python`, `DECLARED_OFFLINE`). Implements the exact
# mathematical specification of `src/{digest,scan,extract}.mncs` so remote
# workers without the 18 MiB local `libmncs_embed.so` produce byte-identical
# `mncs.partition.output/1` envelopes verified by the coordinator's native MNCS
# `partition.mncs` admission kernel and `finalize_v2`.
FABRIC_PARTITION_WORKER_SOURCE = r'''#!/usr/bin/env python3
"""Portable self-contained MNCS Index partition worker for Fabric execution."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import sys
from pathlib import Path

MASK64 = (1 << 64) - 1
FNV_BASIS = 14695981039346656037
FNV_PRIME = 1099511628211
COMBINE_SALT = 0x9E3779B97F4A7C15

_NAME_RE = re.compile(rb"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*")
_SYM_CONT = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_.")
def _canonical_json_bytes(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fnv_step(state: int, b: int) -> int:
    return ((state ^ b) * FNV_PRIME) & MASK64


def fold_window(state: int, chunk: bytes) -> int:
    s = state
    for b in chunk:
        s = fnv_step(s, b)
    return s


def fold_bytes(data: bytes) -> int:
    s = FNV_BASIS
    for off in range(0, len(data), 64):
        s = fold_window(s, data[off : off + 64])
    return s


def combine(left: int, right: int) -> int:
    mixed = ((left * 1099511628211) + (right * 16777619)) & MASK64
    return (mixed + (mixed >> 31)) & MASK64


def tree_combine(leaves: list[int]) -> int:
    if not leaves:
        return FNV_BASIS
    level = list(leaves)
    while len(level) > 1:
        nxt = []
        for i in range(0, len(level), 2):
            l = level[i]
            r = level[i + 1] if i + 1 < len(level) else 0
            nxt.append(combine(l, r))
        level = nxt
    return level[0]


def classify_byte(b: int) -> int:
    return BYTE_CLASSES[b]


def is_symbol_token(tok: bytes) -> bool:
    if not tok or len(tok) > 32:
        return False
    b0 = tok[0]
    if not ((65 <= b0 <= 90) or (97 <= b0 <= 122) or b0 == 95):
        return False
    for b in tok[1:]:
        if classify_byte(b) != 3:
            return False
    return True


def token_digest(tok: bytes) -> int:
    return fold_window(FNV_BASIS, tok)


def leaf_window(chunk: bytes) -> tuple[int, int, int, bool]:
    state = FNV_BASIS
    words = 0
    lines = 0
    in_word = False
    for b in chunk:
        state = fnv_step(state, b)
        category = classify_byte(b)
        if category == 1:
            lines += 1
            in_word = False
        elif category == 2:
            in_word = False
        else:
            if not in_word:
                words += 1
                in_word = True
    return state, words, lines, in_word


def prefix_value(line: bytes, rules: tuple, default):
    for prefix, value in rules:
        if line.startswith(prefix):
            return value
    return default


def is_press_id(tok: bytes) -> bool:
    if len(tok) != 9 or not tok.startswith(b"PRESS-"):
        return False
    return all(48 <= b <= 57 for b in tok[6:9])


def classify_rfc_token(tok: bytes) -> int:
    up = tok.upper()
    if up == b"RFC":
        return 1
    if up == b"RFCS":
        return 3
    if len(tok) == 4 and all(48 <= b <= 57 for b in tok):
        return 2
    return 0


def ordered_symbol_tokens(line: bytes) -> list[bytes]:
    out = []
    cur = bytearray()
    overlong = False
    for b in line:
        if classify_byte(b) == 3:
            if overlong:
                continue
            cur.append(b)
            if len(cur) > 32:
                cur = bytearray()
                overlong = True
        else:
            if cur:
                out.append(bytes(cur))
                cur = bytearray()
            overlong = False
    if cur:
        out.append(bytes(cur))
    return out


def take_dotted_name(rest: bytes) -> bytes | None:
    m = _NAME_RE.match(rest)
    if not m:
        return None
    cand = m.group(0)
    if len(cand) > 64:
        return None
    end = m.end()
    if end < len(rest) and rest[end] in _SYM_CONT:
        return None
    for seg in cand.split(b"."):
        if len(seg) > 32 or not is_symbol_token(seg):
            return None
    return cand


def extract_links_from_line(line: bytes) -> list[bytes]:
    out = []
    pos = 0
    n = len(line)
    while pos < n:
        idx = line.find(b"](", pos)
        if idx < 0:
            break
        start = idx + 2
        end = line.find(b")", start)
        if end < 0:
            break
        target = line[start:end].strip()
        if target and len(target) <= 256:
            out.append(target)
        pos = end + 1
    return out


def process_file(path: str, data: bytes, kind: int) -> tuple[dict, list[dict], dict]:
    windows = [data[o : o + 64] for o in range(0, len(data), 64)]
    if not windows:
        digest = FNV_BASIS
        words = 0
        lines_cnt = 0
    else:
        states = []
        words = 0
        lines_cnt = 0
        prev_open = False
        for w in windows:
            st, wc, lc, op = leaf_window(w)
            states.append(st)
            first_is_word = classify_byte(w[0]) not in (1, 2)  # punctuation also continues a word
            words += wc - (1 if (prev_open and first_is_word) else 0)
            lines_cnt += lc
            prev_open = op
        digest = tree_combine(states)

    # Unique symbol tokens in byte-sorted order capped at TERMS_PER_FILE_CAP=256
    # BEFORE is_symbol_token validation (matches Pipeline._split_tokens byte-for-byte).
    seen_toks: set[bytes] = set()
    cur = bytearray()
    overlong = False
    for b in data:
        if classify_byte(b) == 3:
            if overlong:
                continue
            cur.append(b)
            if len(cur) > 32:
                cur = bytearray()
                overlong = True
        else:
            if cur:
                seen_toks.add(bytes(cur))
                cur = bytearray()
            overlong = False
    if cur:
        seen_toks.add(bytes(cur))

    capped_toks = sorted(t for t in seen_toks if len(t) <= 32)[:256]
    valid_toks = [tok for tok in capped_toks if is_symbol_token(tok)]

    terms_wire = []
    for seq, tok in enumerate(valid_toks):
        terms_wire.append({
            "path": path,
            "token": tok.decode("ascii"),
            "tid": token_digest(tok),
            "seq": seq,
        })

    doc_wire = {
        "kind": kind,
        "path": path,
        "digest": digest,
        "size": len(data),
        "words": words,
        "lines": lines_cnt,
    }

    # Rich extraction matching runner/mncs_index/extract.py byte-for-byte
    syms = []
    headings = []
    rels = []
    press = []
    for lineno, raw in enumerate(data.split(b"\n")):
        line = raw[:-1] if raw.endswith(b"\r") else raw
        if not line:
            continue
        trimmed = line.lstrip(b" \t")
        if not trimmed:
            continue
        prefix = trimmed[:64]
        if kind == 1:
            sym = prefix_value(prefix, DECLARATIONS, None)
            if sym is not None:
                rest = trimmed[len(sym) :].lstrip(b" \t")
                name = take_dotted_name(rest)
                if name is not None:
                    name_s = name.decode("ascii")
                    syms.append([lineno, sym, name_s, fold_bytes(name)])
                    if sym == "use":
                        rels.append(["references", name_s])
                        rels.append(["depends-on", name_s])
                    else:
                        rels.append(["defines", name_s])
        elif kind == 2:
            lvl = prefix_value(prefix, HEADINGS, 0)
            if lvl > 0:
                title_bytes = trimmed[lvl + 1 :]
                try:
                    title_s = title_bytes.decode("utf-8", "strict")
                    headings.append([lineno, lvl, title_s, fold_bytes(title_bytes)])
                except UnicodeDecodeError:
                    pass
            if b"](" in trimmed:
                for tgt in extract_links_from_line(trimmed):
                    rels.append(["references", tgt.decode("utf-8", errors="replace")])
        # PRESS-NNN & RFC NNNN extraction across all admitted kinds
        i = 0
        n = len(line)
        while True:
            idx = line.find(b"PRESS-", i)
            if idx < 0:
                break
            cand = line[idx : idx + 9]
            if is_press_id(cand):
                before_ok = idx == 0 or classify_byte(line[idx - 1]) != 3
                after_ok = idx + 9 >= n or classify_byte(line[idx + 9]) != 3
                if before_ok and after_ok:
                    press.append(cand.decode("ascii"))
            i = idx + 1
        toks = ordered_symbol_tokens(line)
        for ti in range(len(toks) - 1):
            c0 = classify_rfc_token(toks[ti])
            if c0 in (1, 3) and classify_rfc_token(toks[ti + 1]) == 2:
                rels.append(["rfc-ref", toks[ti + 1].decode("ascii")])

    rich_wire = {
        "path": path,
        "syms": syms,
        "headings": headings,
        "rels": rels,
        "press": press,
    }
    return doc_wire, terms_wire, rich_wire


def main(payload: dict) -> int:
    docs = []
    terms = []
    file_rich = []
    for entry in sorted(payload["files"], key=lambda e: e["path"]):
        raw = base64.b64decode(entry["data_b64"])
        d, t, r = process_file(entry["path"], raw, entry["kind"])
        docs.append(d)
        terms.extend(t)
        file_rich.append(r)

    docs.sort(key=lambda d: (d["kind"], d["path"]))
    terms.sort(key=lambda t: (t["path"], t["seq"]))
    file_rich.sort(key=lambda fr: fr["path"])
    row_count = (
        len(docs)
        + len(terms)
        + sum(
            len(fr["syms"]) + len(fr["headings"]) + len(fr["rels"]) + len(fr["press"])
            for fr in file_rich
        )
    )
    envelope = {
        "schema_version": "mncs.partition.output/1",
        "snapshot_id": payload["snapshot_id"],
        "generation": int(payload["generation"]),
        "partition_id": payload["partition_id"],
        "partition_index": int(payload["partition_index"]),
        "dependency_digest": payload["dependency_digest"],
        "row_count": row_count,
        "docs": docs,
        "terms": terms,
        "file_rich": file_rich,
        "worker_id": payload.get("worker_id", "fabric-worker"),
        "execution_mode": "fabric-worker",
    }
    material = {
        "schema_version": envelope["schema_version"],
        "snapshot_id": envelope["snapshot_id"],
        "generation": envelope["generation"],
        "partition_id": envelope["partition_id"],
        "partition_index": envelope["partition_index"],
        "dependency_digest": envelope["dependency_digest"],
        "docs": envelope["docs"],
        "terms": envelope["terms"],
        "file_rich": envelope["file_rich"],
    }
    envelope["partition_hash"] = "sha256:" + _sha256_hex(_canonical_json_bytes(material))
    encoded = _canonical_json_bytes(envelope)
    Path("partition-output.json").write_bytes(encoded)
    sys.stdout.buffer.write(encoded)
    sys.stdout.buffer.write(b"\n")
    sys.stdout.buffer.flush()
    return 0


if __name__ == "__main__":
    payload = json.loads(Path("partition_input.json").read_text("utf-8"))
    DECLARATIONS = tuple((k.encode("ascii"), v) for k, v in payload["declarations"])
    HEADINGS = tuple((k.encode("ascii"), v) for k, v in payload["headings"])
    BYTE_CLASSES = bytes(payload["byte_classes"])
    if len(BYTE_CLASSES) != 256:
        raise ValueError("incomplete MNCS byte classification table")
    raise SystemExit(main(payload))
'''


def _partition_inputs(items: list[CorpusItem], kernels: Kernels | None = None) -> dict[str, Any]:
    """Bind native byte classes and kind ranks to the same manifest as the offline worker and data."""
    if kernels is None:
        bridge = Bridge()
        try:
            return _partition_inputs(items, Kernels(bridge))
        finally:
            bridge.close()
    files = [
        {
            "path": it.path,
            "kind": kernels.classify_kind(path_extension(it.path)),
            "data_b64": base64.b64encode(it.data).decode("ascii"),
        }
        for it in sorted(items, key=lambda x: x.path)
    ]
    # Probe the output vocabulary and ASCII whitespace through the same
    # kernels as local extraction. Bundle only accepted prefixes, once per
    # partition, so a worker needs neither a compiler nor per-line metadata.
    separators = " \t\r\n\v\f"
    declarations = []
    headings = []
    for separator in separators:
        for keyword in DECL_BY_CODE.values():
            prefix = keyword + separator
            code = kernels.classify_decl(prefix.encode("ascii"))
            if code:
                declarations.append((prefix, DECL_BY_CODE[code]))
        for width in range(1, 64):
            prefix = "#" * width + separator
            level = kernels.heading_level(prefix.encode("ascii"))
            if level:
                headings.append((prefix, level))
    return {"files": files, "byte_classes": kernels.byte_class_table(),
            "declarations": declarations, "headings": headings}


def execute_partition_via_fabric(
    client: Any,
    spec: PartitionSpec,
    items: list[CorpusItem],
    *,
    kernels: Kernels | None = None,
    worker_id: str | None = None,
    timeout_seconds: int = 30,
    output_limit_bytes: int = 1_048_576,
    consumer_context: Any | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build a bounded EA-NEXT-002 bundle and execute one partition on a Fabric worker.

    Works identically against both hermetic local `FabricClient` workers and
    live enrolled remote workers (e.g., `worker-03` via persistent controller socket).
    Cross-checks stdout payload SHA-256 against Fabric's `partition-output.json` receipt.
    """
    from mncs_fabric.artifacts import build_manifest
    from mncs_fabric.bundles import build_bundle_archive
    from mncs_fabric.models import validate_job_plan

    with tempfile.TemporaryDirectory(prefix=f"mncs-index-part-{spec.partition_id}-") as td:
        td_path = Path(td)
        bundle_dir = td_path / "bundle"
        bundle_dir.mkdir()
        (bundle_dir / "partition_worker.py").write_text(
            FABRIC_PARTITION_WORKER_SOURCE, encoding="utf-8"
        )
        partition_input = {
            "schema_version": PARTITION_PLAN_SCHEMA,
            "snapshot_id": spec.snapshot_id,
            "generation": spec.generation,
            "partition_id": spec.partition_id,
            "partition_index": spec.partition_index,
            "dependency_digest": spec.dependency_digest,
            "max_rows": spec.max_rows,
            "worker_id": worker_id or "fabric-worker",
            **_partition_inputs(items, kernels),
        }
        (bundle_dir / "partition_input.json").write_bytes(
            _canonical_json_bytes(partition_input)
        )
        manifest = build_manifest(bundle_dir)
        archive_path = td_path / f"{spec.partition_id}.zip"
        bundle_report = build_bundle_archive(
            bundle_dir,
            archive_path,
            bundle_id=f"mncs-index.partition.{spec.partition_id}",
        )
        if not bundle_report.valid:
            raise DistributedError(
                f"partition bundle invalid for {spec.partition_id}: {bundle_report.issues}"
            )

        plan = validate_job_plan(
            {
                "schema_version": "mncs-fabric.job-plan.v0.1",
                "job_id": f"mncs-index:{spec.snapshot_id[:16]}:{spec.generation}:{spec.partition_id}",
                "candidate_identity": spec.plan_digest,
                "evaluator_identity": None,
                "artifact_manifest_identity": manifest["manifest_identity"],
                "argv": ["@python", "partition_worker.py"],
                "working_directory": ".",
                "timeout_seconds": timeout_seconds,
                "output_limit_bytes": output_limit_bytes,
                "environment": {},
                "required_capabilities": ["python"],
                "result_paths": ["partition-output.json"],
                "network_policy": "DECLARED_OFFLINE",
            }
        )

        # Support both persistent service mode (bundle archive upload) and
        # embedded local worker mode (worker root registration).
        if getattr(client, "_service_transport", None) is not None:
            results = client.execute(
                plan,
                manifest,
                worker_id=worker_id,
                execution_bundle_archive=archive_path,
                consumer_context=consumer_context,
            )
        else:
            import secrets
            from mncs_fabric.api import LocalWorkerConfig

            local_wid = f"{worker_id or 'local-part'}-{spec.partition_id}-{secrets.token_hex(4)}"
            client.register_local_worker(
                LocalWorkerConfig(local_wid, bundle_dir, td_path / f"{local_wid}.jsonl")
            )
            results = client.execute(
                plan,
                manifest,
                worker_id=local_wid,
                consumer_context=consumer_context,
            )

        if not results:
            raise DistributedError(f"Fabric returned empty result list for {spec.partition_id}")
        res = results[0]
        if res.get("disposition") != "EXECUTED":
            raise DistributedError(
                f"Fabric execution failed for {spec.partition_id}: disposition={res.get('disposition')}"
            )
        record = res.get("record") or {}
        if record.get("exit_code") != 0:
            stderr_obj = record.get("stderr")
            stderr_text = (
                stderr_obj.get("captured_utf8", "")
                if isinstance(stderr_obj, dict)
                else str(stderr_obj or "")
            )
            raise DistributedError(
                f"Partition worker exited {record.get('exit_code')} for {spec.partition_id}: "
                f"{stderr_text[:400]}"
            )
        stdout_obj = record.get("stdout")
        if isinstance(stdout_obj, dict):
            if stdout_obj.get("truncated"):
                raise DistributedError(
                    f"Partition worker stdout was truncated for {spec.partition_id}"
                )
            stdout_text = stdout_obj.get("captured_utf8", "")
        else:
            if record.get("stdout_truncated") or record.get("truncated"):
                raise DistributedError(
                    f"Partition worker stdout was truncated for {spec.partition_id}"
                )
            stdout_text = stdout_obj if isinstance(stdout_obj, str) else ""
        if not isinstance(stdout_text, str) or not stdout_text.strip():
            raise DistributedError(f"Partition worker produced empty stdout for {spec.partition_id}")
        stdout_bytes = stdout_text.strip().encode("utf-8")

        # Cross-check stdout digest against Fabric's recorded result_paths receipt when present
        result_entries = record.get("results") or []
        for entry in result_entries:
            if entry.get("path") == "partition-output.json" and entry.get("sha256"):
                expected = entry["sha256"]
                actual = "sha256:" + _sha256_hex(stdout_bytes)
                if expected != actual and expected != _sha256_hex(stdout_bytes):
                    raise DistributedError(
                        f"stdout/receipt SHA-256 mismatch for {spec.partition_id}: "
                        f"receipt={expected}, stdout={actual}"
                    )

        envelope = json.loads(stdout_bytes.decode("utf-8"))
        receipt_meta = {
            "partition_id": spec.partition_id,
            "worker_id": res.get("worker_identity") or res.get("worker_id") or worker_id,
            "disposition": res.get("disposition"),
            "record_identity": res.get("record_identity"),
            "receipt_identity": res.get("receipt_identity"),
            "bundle_identity": bundle_report.bundle_identity,
            "archive_identity": bundle_report.archive_identity,
            "archive_bytes": archive_path.stat().st_size,
            "row_count": envelope.get("row_count"),
            "partition_hash": envelope.get("partition_hash"),
            "duration_ms": record.get("duration_ms"),
        }
        return envelope, receipt_meta


def build_distributed_snapshot_v2(
    root: str,
    generation: int,
    kernels: Kernels,
    *,
    partition_count: int = 2,
    max_rows_per_partition: int = DEFAULT_MAX_PARTITION_ROWS,
    max_bytes_per_partition: int = DEFAULT_MAX_PARTITION_BYTES,
    executor: Callable[[PartitionSpec, list[CorpusItem]], dict[str, Any]] | None = None,
    max_retries: int = 2,
    with_mncs_digest: bool = True,
    fp_workers: int = 4,
) -> tuple[Snapshot, bytes, PartitionPlan, PartitionMerger]:
    """End-to-end distributed build: plan -> execute (with bounded retry) -> native admit -> merge."""
    corpus = discover_concurrent(root, kernels=kernels, readers=max(1, fp_workers))
    plan, by_id = plan_partitions(
        corpus,
        generation,
        partition_count=partition_count,
        max_rows_per_partition=max_rows_per_partition,
        max_bytes_per_partition=max_bytes_per_partition,
    )
    merger = PartitionMerger(plan, kernels)
    exec_fn = executor or (
        lambda spec, items: execute_partition_local(spec, items, kernels, workers=2)
    )

    attempt = 0
    last_error: Exception | None = None
    while attempt <= max_retries:
        missing = merger.missing_partitions()
        if not missing:
            break
        for spec in missing:
            try:
                env = exec_fn(spec, by_id[spec.partition_id])
                merger.deliver(env)
            except Exception as exc:  # noqa: BLE001
                last_error = exc
        attempt += 1

    if merger.completeness_verdict() != MERGE_COMPLETE:
        raise DistributedError(
            f"distributed build incomplete after {attempt} attempt(s); "
            f"missing={[p.partition_id for p in merger.missing_partitions()]}; "
            f"last_error={last_error}"
        )

    snap, data = merger.finalize(
        with_mncs_digest=with_mncs_digest, fp_workers=fp_workers
    )
    return snap, data, plan, merger
