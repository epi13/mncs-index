"""Store-backed derived projection obligations.

The fixture uses the versioned Store records directly. It proves that the
Index result is disposable, generation-aware, and not a competing canonical
persistence implementation.
"""

from mncs_index.store_feed import (
    DerivedStoreIndex,
    StoreCommit,
    StoreFeed,
    StoreRelation,
    StoreProjectionState,
)


def _relation(kind, source, target, generation, ordinal):
    raw = bytearray(80)
    raw[:8] = b"MR\x01\x00" + bytes([kind, 0, 0, 0])
    raw[8:20] = source
    raw[20:32] = target
    raw[32:40] = generation.to_bytes(8, "big")
    raw[40:72] = bytes([ordinal]) * 32
    raw[72:80] = ordinal.to_bytes(8, "big")
    return StoreRelation.decode(bytes(raw))


def _commit(generation, relations):
    feed_raw = bytearray(56)
    feed_raw[:4] = b"MC\x01\x00"
    feed_raw[4:12] = generation.to_bytes(8, "big")
    feed_raw[16:20] = len(relations).to_bytes(4, "big")
    feed_raw[24:56] = bytes([generation]) * 32
    return StoreCommit(
        feed=StoreFeed.decode(bytes(feed_raw)),
        relations=tuple(relations),
    )


def test_destroy_and_rebuild_preserves_typed_query_result():
    pressure = bytes.fromhex("000000000000000000000001")
    store = bytes.fromhex("000000000000000000000002")
    relation = _relation(2, pressure, store, 7, 0)
    commit = _commit(7, [relation])

    index = DerivedStoreIndex.rebuild([commit])
    before = index.query_relations(target=store, kind=2)
    assert before.complete is True
    assert before.index_through_generation == 7
    assert len(before.relations) == 1

    index.destroy()
    rebuilt = DerivedStoreIndex.rebuild([commit])
    after = rebuilt.query_relations(target=store, kind=2)
    assert after.as_projection() == before.as_projection()

    empty_next = _commit(8, [])
    rebuilt_again = DerivedStoreIndex.rebuild([commit, empty_next])
    advanced = rebuilt_again.query_relations(target=store, kind=2)
    assert advanced.result_identity == before.result_identity
    assert advanced.store_generation == 8
    assert advanced.index_through_generation == 8


def test_new_store_generation_is_explicitly_stale_until_applied():
    pressure = bytes.fromhex("000000000000000000000001")
    store = bytes.fromhex("000000000000000000000002")
    commit = _commit(7, [_relation(2, pressure, store, 7, 0)])
    index = DerivedStoreIndex.rebuild([commit])
    index.observe_store_generation(8)
    stale = index.query_relations(target=store, kind=2)
    assert stale.freshness == "stale"
    assert stale.complete is False


def test_store_feed_kernel_agrees_with_projection(kernels):
    assert kernels.store_through_generation(7, 7) == 0
    assert kernels.store_through_generation(7, 8) == 1
    assert kernels.store_through_generation(9, 8) == 2
    assert kernels.store_complete(7, 7) is True
    assert kernels.store_complete(7, 8) is False


def test_mixed_store_versions_and_metadata():
    import pytest
    key = b"k" * 32
    src, dst = b"s" * 12, b"d" * 12
    base = (b"MR\x02\0" + key + src + dst + (7).to_bytes(8, "big")
            + b"p" * 32 + (3).to_bytes(8, "big"))
    raw = base + b"m" * 32 + b"r" * 32
    typed = StoreRelation.decode(raw)
    old = _relation(1, src, dst, 7, 3)
    index = DerivedStoreIndex.rebuild([_commit(7, [typed, old])])
    assert index.query_relations(kind=1).relations == (old,)
    result = index.query_relations(relation_type=key, source=src, target=dst)
    assert result.relations == (typed,)
    assert result.as_projection()["relations"][0]["metadata_root"] == (b"r"*32).hex()
    assert StoreRelation.decode(base + bytes(64)).metadata_type is None
    assert index.relations == (old, typed)
    assert index.query_relations().result_identity == DerivedStoreIndex.rebuild(
        [_commit(7, [old, typed])]).query_relations().result_identity
    for invalid in (raw[:-1], raw + b"x", raw[:3]+b"x"+raw[4:],
                    raw[:4]+bytes(32)+raw[36:], base+bytes(32)+b"m"*32,
                    base+b"m"*32+bytes(32)):
        with pytest.raises(ValueError):
            StoreRelation.decode(invalid)
    with pytest.raises(ValueError):
        index.query_relations(kind=1, relation_type=key)


def test_store_native_encoder_roundtrip():
    import pytest
    session = pytest.importorskip("mncs_store.session")
    with session.StoreSession() as store:
        for metadata in [(None, None), (b"m" * 32, b"r" * 32)]:
            values = (b"k"*32, b"s"*12, b"t"*12, 7, b"p"*32, 3, *metadata)
            raw = store.encode_relation(*values)
            assert store.validate_relation(raw) == 7
            row = StoreRelation.decode(raw)
            assert (row.relation_type, row.source, row.target, row.generation,
                    row.provenance, row.ordinal, row.metadata_type, row.metadata_root) == values


def test_projection_replay_and_feed_coverage():
    import struct
    from dataclasses import replace
    import pytest

    def receipt(key, observed, previous=bytes(32)):
        return StoreProjectionState.decode(struct.pack(
            ">4s32sQQQQ32s32s", b"PJ\x01\x00", key, 500, observed, 1, 0,
            b"e"*32, previous))

    a, b = b"a"*32, b"b"*32
    old, other = receipt(a, 499), receipt(b, 500)
    new = receipt(a, 500, b"h"*32)
    first = replace(_commit(1, [_relation(1, b"s"*12, b"t"*12, 1, 1)]),
                    projections=(other, old))
    second = replace(_commit(2, []), projections=(new,))
    index = DerivedStoreIndex.rebuild([first])
    initial = index.query_projections()
    assert initial.complete and initial.projections == (old, other)
    assert not old.is_current and other.is_current
    assert not index.query_projections(b"x"*32).projections
    index.observe_store_generation(2)
    assert not index.query_projections(b).complete
    before = index.query_projections()
    for rows in [(old, new), (replace(new, verification=0),)]:
        with pytest.raises(ValueError):
            index.apply(replace(second, projections=rows))
        assert index.query_projections() == before
    with pytest.raises(ValueError):
        DerivedStoreIndex.rebuild([first, first])
    index.apply(second)
    result = index.query_projections()
    assert result == DerivedStoreIndex.rebuild([second, first]).query_projections()
    assert result.result_identity != initial.result_identity
    assert index.query_projections(a).projections == (new,)
    assert result.as_projection()["projections"][0]["supersedes"] == (b"h"*32).hex()
    assert index.relations == first.relations
    index.destroy()
    assert not index.query_projections().projections
    for raw in (new.raw[:-1], new.raw+b"x", b"PJ\x02\x00"+new.raw[4:],
                new.raw[:4]+bytes(32)+new.raw[36:]):
        with pytest.raises(ValueError):
            StoreProjectionState.decode(raw)


def test_native_projection_corpus(tmp_path):
    import json
    import os
    from pathlib import Path
    import subprocess
    import pytest

    root = Path(__file__).resolve().parents[2]
    store = root / "mncs-store"
    corpus = store / "tests/corpora/projection-corpus.json"
    binary = os.getenv("MNCS_BIN", str(root / "mncs-language/target/debug/mncs"))
    if not corpus.exists() or not Path(binary).is_file():
        pytest.skip("requires sibling Store and Language binary")
    run = subprocess.run([binary, "experiment", "run", str(store / "src/store/projection.mncs"),
                          "--backend", "research-bytecode", "--corpus", str(corpus),
                          "--output-dir", str(tmp_path / "out")],
                         capture_output=True, check=True)
    cases = {c["case_id"]: c for c in json.loads(run.stdout)["cases"]}

    def wire(value):
        return bytes(v["byte"]["value"] for v in value["sequence"]["values"])

    for case in json.loads(corpus.read_text())["cases"]:
        native = cases[case["id"]]
        assert native["expectation_met"]
        request = case["request"]
        fn = request["target"]["function"]
        args = request["arguments"]
        value = native["returned"][0]
        if fn == "encode_fields":
            row = StoreProjectionState.decode(wire(value))
            assert (row.projection, row.evidence, row.supersedes) == tuple(
                wire(args[i]) for i in (0, 5, 6))
            assert (row.canonical_generation, row.observed_generation,
                    row.verification, row.status) == tuple(a["integer"]["value"] for a in args[1:5])
        elif fn == "is_current":
            assert StoreProjectionState.decode(wire(args[0])).is_current == value["boolean"]["value"]
        elif fn == "validate_exact" and value["integer"]["value"]:
            with pytest.raises(ValueError):
                StoreProjectionState.decode(wire(args[0]))
