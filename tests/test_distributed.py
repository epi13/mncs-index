"""Phase IV-B / IV-D distributed partition, adversarial delivery, Fabric, and live Store sync tests."""

from __future__ import annotations

import copy
import os
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest

from mncs_index.distributed import (
    ADMIT_CONFLICT,
    ADMIT_DUPLICATE,
    ADMIT_FUTURE,
    ADMIT_OK,
    ADMIT_OVER_BUDGET,
    ADMIT_STALE,
    MERGE_COMPLETE,
    MERGE_CONFLICT,
    MERGE_EMPTY,
    MERGE_INCOMPLETE,
    DistributedError,
    PartitionMerger,
    build_distributed_snapshot_v2,
    compute_partition_hash,
    execute_partition_local,
    execute_partition_via_fabric,
    plan_partitions,
)
from mncs_index.discover import discover_concurrent
from mncs_index.indexer import build_snapshot_v2
from mncs_index.pipeline import BuildConfig
from mncs_index.store_feed import DerivedStoreIndex


def _make_rich_corpus(root: Path) -> None:
    (root / "alpha.mncs").write_text(
        "module alpha.core\n\nfn helper() -> u64 {\n  1\n}\n",
        encoding="utf-8",
    )
    (root / "beta.mncs").write_text(
        "module beta.app\nuse alpha.core;\n\nrecord Item { id: u64 }\nfn run() -> u64 {\n  2\n}\n",
        encoding="utf-8",
    )
    (root / "gamma.mncs").write_text(
        "module gamma.ext\nuse beta.app;\n\nfn finish() -> u64 {\n  3\n}\n",
        encoding="utf-8",
    )
    (root / "docs").mkdir(exist_ok=True)
    (root / "docs" / "guide.md").write_text(
        "# Distributed Guide\n\n## Partitioning\n\n"
        "Tracks PRESS-019 and PRESS-010 alongside RFC 0007.\n"
        "See [architecture](../alpha.mncs) for details.\n",
        encoding="utf-8",
    )
    (root / "config.toml").write_text(
        'name = "phase4d"\nversion = "0.1.0"\n',
        encoding="utf-8",
    )


def test_native_partition_kernel_truth_table(kernels):
    assert kernels.partition_check_generation(5, 5) == 0
    assert kernels.partition_check_generation(5, 4) == 1
    assert kernels.partition_check_generation(5, 6) == 2

    assert kernels.partition_admit_delivery(5, 5, False, False, 100, 65536) == ADMIT_OK
    assert kernels.partition_admit_delivery(5, 5, True, True, 100, 65536) == ADMIT_DUPLICATE
    assert kernels.partition_admit_delivery(5, 5, True, False, 100, 65536) == ADMIT_CONFLICT
    assert kernels.partition_admit_delivery(5, 4, False, False, 100, 65536) == ADMIT_STALE
    assert kernels.partition_admit_delivery(5, 6, False, False, 100, 65536) == ADMIT_FUTURE
    assert kernels.partition_admit_delivery(5, 5, False, False, 65537, 65536) == ADMIT_OVER_BUDGET

    assert kernels.partition_merge_completeness(4, 4, 0) == MERGE_COMPLETE
    assert kernels.partition_merge_completeness(4, 3, 0) == MERGE_INCOMPLETE
    assert kernels.partition_merge_completeness(4, 4, 1) == MERGE_CONFLICT
    assert kernels.partition_merge_completeness(4, 5, 0) == MERGE_CONFLICT
    assert kernels.partition_merge_completeness(0, 0, 0) == MERGE_EMPTY


def test_distributed_local_matches_canonical_build_across_partition_counts(kernels, tmp_path):
    corpus_dir = tmp_path / "corpus"
    corpus_dir.mkdir()
    _make_rich_corpus(corpus_dir)

    local_snap, local_bytes, _, _ = build_snapshot_v2(
        str(corpus_dir), 3, kernels, BuildConfig(workers=2)
    )
    assert kernels.b.stats.subprocesses == 0

    for pcount in (1, 2, 4):
        dist_snap, dist_bytes, plan, merger = build_distributed_snapshot_v2(
            str(corpus_dir), 3, kernels, partition_count=pcount
        )
        assert dist_snap.index_hash == local_snap.index_hash
        assert dist_snap.mncs_fingerprint == local_snap.mncs_fingerprint
        assert dist_bytes == local_bytes
        assert merger.stats.admitted == len(plan.partitions)


def test_adversarial_deliveries_duplicate_reorder_delay_missing_conflict_stale_future_tamper_budget(
    kernels, tmp_path
):
    corpus_dir = tmp_path / "corpus"
    corpus_dir.mkdir()
    _make_rich_corpus(corpus_dir)

    local_snap, local_bytes, _, _ = build_snapshot_v2(
        str(corpus_dir), 10, kernels, BuildConfig(workers=2)
    )
    corpus = discover_concurrent(str(corpus_dir), readers=2)
    plan, by_id = plan_partitions(corpus, 10, partition_count=3)
    assert len(plan.partitions) >= 2

    envelopes = [
        execute_partition_local(spec, by_id[spec.partition_id], kernels)
        for spec in plan.partitions
    ]

    # 1. Missing partition -> incomplete, finalize fails closed
    m_missing = PartitionMerger(plan, kernels)
    assert m_missing.deliver(envelopes[0]) == ("admitted", ADMIT_OK)
    assert m_missing.completeness_verdict() == MERGE_INCOMPLETE
    with pytest.raises(DistributedError):
        m_missing.finalize()

    # 2. Duplicate + Reordered + Delayed -> byte-identical convergence
    m_chaos = PartitionMerger(plan, kernels)
    reversed_envs = list(reversed(envelopes))
    for idx, env in enumerate(reversed_envs):
        if idx == 0:
            time.sleep(0.01)  # delayed delivery
        assert m_chaos.deliver(env) == ("admitted", ADMIT_OK)
        # Deliver duplicate of each partition
        assert m_chaos.deliver(copy.deepcopy(env)) == ("duplicate_idempotent", ADMIT_DUPLICATE)
    assert m_chaos.stats.duplicates_ignored == len(envelopes)
    snap, data = m_chaos.finalize()
    assert snap.index_hash == local_snap.index_hash
    assert data == local_bytes

    # 3. Stale and future generations rejected fail-closed
    m_gen = PartitionMerger(plan, kernels)
    stale_env = copy.deepcopy(envelopes[0])
    stale_env["generation"] = 9
    stale_env["partition_hash"] = compute_partition_hash(stale_env)
    assert m_gen.deliver(stale_env) == ("stale", ADMIT_STALE)
    assert m_gen.stats.stale_rejected == 1

    future_env = copy.deepcopy(envelopes[0])
    future_env["generation"] = 11
    future_env["partition_hash"] = compute_partition_hash(future_env)
    assert m_gen.deliver(future_env) == ("future", ADMIT_FUTURE)
    assert m_gen.stats.future_rejected == 1

    # 4. Tampered partition_hash rejected fail-closed
    tampered = copy.deepcopy(envelopes[0])
    tampered["partition_hash"] = "sha256:" + "0" * 64
    assert m_gen.deliver(tampered) == ("tampered", -1)
    assert m_gen.stats.tampered_rejected == 1

    # 5. Conflicting delivery for same partition -> quarantined, merge refused
    m_conflict = PartitionMerger(plan, kernels)
    for env in envelopes:
        assert m_conflict.deliver(env) == ("admitted", ADMIT_OK)
    conflict_env = copy.deepcopy(envelopes[0])
    conflict_env["docs"] = []
    conflict_env["terms"] = []
    conflict_env["file_rich"] = []
    conflict_env["row_count"] = 0
    conflict_env["partition_hash"] = compute_partition_hash(conflict_env)
    assert m_conflict.deliver(conflict_env) == ("conflict", ADMIT_CONFLICT)
    assert m_conflict.stats.conflicts_quarantined == 1
    assert m_conflict.completeness_verdict() == MERGE_CONFLICT
    with pytest.raises(DistributedError):
        m_conflict.finalize()

    # 6. Over-budget row ceiling rejected fail-closed
    tight_plan, tight_by_id = plan_partitions(corpus, 10, partition_count=2, max_rows_per_partition=1)
    m_budget = PartitionMerger(tight_plan, kernels)
    tight_env = execute_partition_local(tight_plan.partitions[0], tight_by_id[tight_plan.partitions[0].partition_id], kernels)
    assert tight_env["row_count"] > 1
    assert m_budget.deliver(tight_env) == ("over_budget", ADMIT_OVER_BUDGET)
    assert m_budget.stats.over_budget_rejected == 1


def test_interrupted_worker_kill_recovers_via_bounded_retry(kernels, tmp_path):
    corpus_dir = tmp_path / "corpus"
    corpus_dir.mkdir()
    _make_rich_corpus(corpus_dir)

    local_snap, local_bytes, _, _ = build_snapshot_v2(
        str(corpus_dir), 7, kernels, BuildConfig(workers=2)
    )

    killed_once: set[str] = set()
    attempts: dict[str, int] = {}

    def flaky_executor(spec, items):
        attempts[spec.partition_id] = attempts.get(spec.partition_id, 0) + 1
        if spec.partition_id == "p0000" and spec.partition_id not in killed_once:
            killed_once.add(spec.partition_id)
            raise RuntimeError("simulated worker SIGKILL mid-partition")
        return execute_partition_local(spec, items, kernels)

    dist_snap, dist_bytes, plan, merger = build_distributed_snapshot_v2(
        str(corpus_dir),
        7,
        kernels,
        partition_count=3,
        executor=flaky_executor,
        max_retries=2,
    )
    assert dist_snap.index_hash == local_snap.index_hash
    assert dist_bytes == local_bytes
    assert attempts["p0000"] == 2
    for spec in plan.partitions:
        if spec.partition_id != "p0000":
            assert attempts[spec.partition_id] == 1


def test_hermetic_fabric_partition_execution_matches_local_canonical(kernels, tmp_path):
    fabric_src = Path(__file__).resolve().parents[2] / "mncs-fabric" / "src"
    if not fabric_src.is_dir():
        fabric_src = Path("/home/epi13/Documents/Projects/mncs-fabric/src")
    if not fabric_src.is_dir():
        pytest.skip("mncs-fabric checkout unavailable")
    if str(fabric_src) not in sys.path:
        sys.path.insert(0, str(fabric_src))

    from mncs_fabric.api import ConsumerContext, FabricClient

    corpus_dir = tmp_path / "corpus"
    corpus_dir.mkdir()
    _make_rich_corpus(corpus_dir)

    local_snap, local_bytes, _, _ = build_snapshot_v2(
        str(corpus_dir), 12, kernels, BuildConfig(workers=2)
    )

    client = FabricClient("index-phase4d-test", tmp_path / "controller.jsonl")
    receipts: list[dict] = []

    def fabric_exec(spec, items):
        env, receipt = execute_partition_via_fabric(
            client,
            spec,
            items,
            kernels=kernels,
            consumer_context=ConsumerContext(
                "mncs-index-phase4d",
                spec.plan_digest,
            ),
        )
        receipts.append(receipt)
        return env

    dist_snap, dist_bytes, plan, merger = build_distributed_snapshot_v2(
        str(corpus_dir),
        12,
        kernels,
        partition_count=3,
        executor=fabric_exec,
    )
    assert dist_snap.index_hash == local_snap.index_hash
    assert dist_snap.mncs_fingerprint == local_snap.mncs_fingerprint
    assert dist_bytes == local_bytes
    assert len(receipts) == len(plan.partitions)
    assert all(r["disposition"] == "EXECUTED" for r in receipts)
    assert all(r["archive_bytes"] < 8 * 1024 * 1024 for r in receipts)


def test_live_embedded_store_incremental_sync_mr_v2_and_pj_v1(tmp_path):
    store_py = Path("/home/epi13/Documents/Projects/.worktrees/phase4-mncs-store/python")
    if not store_py.is_dir():
        store_py = Path("/home/epi13/Documents/Projects/mncs-store/python")
    if not store_py.is_dir():
        pytest.skip("mncs-store checkout unavailable")
    if str(store_py) not in sys.path:
        sys.path.insert(0, str(store_py))

    from mncs_store import EmbeddedStore

    store = EmbeddedStore(tmp_path / "store")
    try:
        idx = DerivedStoreIndex()
        rel_type = b"\xaa" * 32
        proj_id = b"\xbb" * 32
        evidence = b"\xcc" * 32

        # Generation 1: put bound object + 1 MR v2 relation
        src_a = b"res-a-000001"
        tgt_b = b"res-b-000002"
        prov_dig = b"\xdd" * 32
        rel1 = store.make_relation(
            relation_type=rel_type,
            source=src_a,
            target=tgt_b,
            generation=1,
            provenance=prov_dig,
            ordinal=1,
        )
        store.put_bound_object(
            domain_schema=b"mncs.rights.resource/1",
            domain_identity=b"res-a",
            descriptor=b"resource",
            payload=b'{"id":"res-a"}',
            relations=[rel1],
            expected_generation=0,
        )
        applied_1 = idx.sync_from_embedded_store(store)
        assert applied_1 == store.current_generation
        assert idx.index_through_generation == store.current_generation
        q1 = idx.query_relations(source=src_a, relation_type=rel_type)
        assert q1.complete is True
        assert q1.freshness == "complete"
        assert len(q1.relations) == 1
        assert q1.relations[0].target == tgt_b

        # Generation +1: record a PJ v1 projection state and verify incremental delta sync
        gen_before = store.current_generation
        store.put_projection_state(
            projection=proj_id,
            canonical_generation=gen_before,
            observed_generation=gen_before,
            verification=1,
            status=0,
            evidence=evidence,
            expected_generation=gen_before,
        )
        applied_2 = idx.sync_from_embedded_store(store)
        assert applied_2 == 1
        assert idx.index_through_generation == store.current_generation
        pq = idx.query_projections(proj_id)
        assert pq.complete is True
        assert len(pq.projections) == 1
        assert pq.projections[0].is_current is True
        assert pq.projections[0].evidence == evidence

        # No-op sync when unchanged applies 0 generations
        assert idx.sync_from_embedded_store(store) == 0
    finally:
        store.close()


def test_overlong_symbol_and_high_token_count_worker_parity(kernels, tmp_path):
    """Phase V-0.3 regression: >32B dotted symbol segments and >256-token files match byte-for-byte."""
    import json
    import subprocess
    from mncs_index.distributed import FABRIC_PARTITION_WORKER_SOURCE, _partition_inputs

    corpus_dir = tmp_path / "corpus"
    corpus_dir.mkdir()
    # >32B symbol segment (39 bytes) + 320 unique tokens + numeric tokens
    many_tokens = " ".join([f"00{i:03d}" for i in range(40)] + [f"tok_{i:03d}" for i in range(300)])
    content = (
        "module mncs.phase5.scale_parity_test\n"
        "fn very_long_function_identifier_exceeding_32_bytes_limit() -> u64 {\n"
        f"  // {many_tokens}\n"
        "  return 1\n"
        "}\n"
    )
    for ext in ("MD", "json", "toml", "yml", "yaml", "text", "txt", "log"):
        (corpus_dir / f"sample.{ext}").write_bytes(b"example")
    (corpus_dir / "prefixes.mncs").write_bytes(
        b"module\talpha\n  fn work\nrecord\tEntry\nuse other.name\nfnx bad\nrecord\vbad")
    (corpus_dir / "prefixes.md").write_bytes(
        b"# title\n  ###### six\n####### seven\n##\ttab\n###nospace\n")
    (corpus_dir / "bytes.log").write_bytes(bytes(range(256)))
    (corpus_dir / "large_tokens.mncs").write_text(content, encoding="utf-8")

    local_snap, local_bytes, corpus, _ = build_snapshot_v2(
        str(corpus_dir), 1, kernels, BuildConfig(workers=2, mncs_digest=True)
    )
    plan, by_id = plan_partitions(corpus, generation=1, partition_count=1)
    spec = plan.partitions[0]

    wdir = tmp_path / "worker"
    wdir.mkdir()
    (wdir / "partition_worker.py").write_text(FABRIC_PARTITION_WORKER_SOURCE, encoding="utf-8")
    (wdir / "partition_input.json").write_text(
        json.dumps(
            {
                "schema_version": "mncs.partition.plan/1",
                "snapshot_id": spec.snapshot_id,
                "generation": spec.generation,
                "partition_id": spec.partition_id,
                "partition_index": spec.partition_index,
                "dependency_digest": spec.dependency_digest,
                "max_rows": spec.max_rows,
                "worker_id": "parity-test",
                **_partition_inputs(by_id[spec.partition_id]),
            }
        ),
        encoding="utf-8",
    )
    proc = subprocess.run(
        [sys.executable, "partition_worker.py"],
        cwd=wdir,
        capture_output=True,
        text=True,
        check=True,
    )
    env = json.loads(proc.stdout)
    merger = PartitionMerger(plan, kernels)
    outcome, code = merger.deliver(env)
    assert outcome == "admitted" and code == 0
    dist_snap, dist_bytes = merger.finalize(with_mncs_digest=True, fp_workers=2)
    assert dist_snap.index_hash == local_snap.index_hash
    assert dist_snap.mncs_fingerprint == local_snap.mncs_fingerprint
    assert dist_bytes == local_bytes
