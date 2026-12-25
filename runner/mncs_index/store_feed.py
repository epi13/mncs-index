"""Derived Index projection over the Store typed commit feed.

The binary decoders here are transport adapters for the versioned Store
records. They do not persist canonical data, allocate logical Store identity,
or decide Commons semantics. Losing a ``DerivedStoreIndex`` is safe: callers
rebuild it from the same Store commit feed and relation objects.
"""

from __future__ import annotations

import hashlib
import struct
from dataclasses import dataclass


LEGACY_RELATION_SIZE = 80
RELATION_SIZE = 172
FEED_SIZE = 56
PROVENANCE_SIZE = 112
PROJECTION_SIZE = 132


@dataclass(frozen=True)
class StoreRelation:
    kind: int | None
    source: bytes
    target: bytes
    generation: int
    provenance: bytes
    ordinal: int
    raw: bytes
    relation_type: bytes | None = None
    metadata_type: bytes | None = None
    metadata_root: bytes | None = None

    @classmethod
    def decode(cls, raw: bytes) -> "StoreRelation":
        raw = bytes(raw)
        if len(raw) == RELATION_SIZE and raw[:4] == b"MR\x02\x00":
            relation_type = raw[4:36]
            metadata_type, metadata_root = raw[108:140], raw[140:172]
            if not any(relation_type) or any(metadata_type) != any(metadata_root):
                raise ValueError("invalid store.relationship.v2 identity or metadata pair")
            return cls(
                kind=None, source=raw[36:48], target=raw[48:60],
                generation=int.from_bytes(raw[60:68], "big"),
                provenance=raw[68:100], ordinal=int.from_bytes(raw[100:108], "big"),
                raw=raw, relation_type=relation_type,
                metadata_type=metadata_type if any(metadata_type) else None,
                metadata_root=metadata_root if any(metadata_root) else None,
            )
        if (len(raw) != LEGACY_RELATION_SIZE or raw[:4] != b"MR\x01\x00"
                or raw[5:8] != bytes(3) or raw[4] not in (1, 2, 3, 4)):
            raise ValueError("invalid or unsupported Store relation")
        return cls(
            kind=raw[4],
            source=raw[8:20],
            target=raw[20:32],
            generation=int.from_bytes(raw[32:40], "big"),
            provenance=raw[40:72],
            ordinal=int.from_bytes(raw[72:80], "big"),
            raw=raw,
        )

    @property
    def identity(self) -> tuple[bytes, bytes, bytes, int]:
        return (self.raw[:36] if self.relation_type else self.raw[:8], self.source, self.target, self.ordinal)


@dataclass(frozen=True)
class StoreProvenance:
    source: bytes
    producer: bytes
    transformation: bytes
    generation: int
    evidence: bytes
    ancestry: bytes
    raw: bytes

    @classmethod
    def decode(cls, raw: bytes) -> "StoreProvenance":
        raw = bytes(raw)
        if len(raw) != PROVENANCE_SIZE or raw[:4] != b"MP\x01\x00":
            raise ValueError("invalid store.provenance.v1 record")
        return cls(
            source=raw[4:16],
            producer=raw[16:28],
            transformation=raw[28:40],
            generation=int.from_bytes(raw[40:48], "big"),
            evidence=raw[48:80],
            ancestry=raw[80:112],
            raw=raw,
        )


@dataclass(frozen=True)
class StoreFeed:
    generation: int
    object_count: int
    relation_count: int
    provenance_count: int
    root: bytes
    raw: bytes

    @classmethod
    def decode(cls, raw: bytes) -> "StoreFeed":
        raw = bytes(raw)
        if len(raw) != FEED_SIZE or raw[:4] != b"MC\x01\x00":
            raise ValueError("invalid store.commit_feed.v1 record")
        return cls(
            generation=int.from_bytes(raw[4:12], "big"),
            object_count=int.from_bytes(raw[12:16], "big"),
            relation_count=int.from_bytes(raw[16:20], "big"),
            provenance_count=int.from_bytes(raw[20:24], "big"),
            root=raw[24:56],
            raw=raw,
        )


@dataclass(frozen=True)
class StoreProjectionState:
    """Transport view of store.projection.v1. Generations belong to the producer."""

    projection: bytes
    canonical_generation: int
    observed_generation: int
    verification: int
    status: int
    evidence: bytes
    supersedes: bytes
    raw: bytes

    @classmethod
    def decode(cls, raw: bytes) -> "StoreProjectionState":
        raw = bytes(raw)
        if len(raw) != PROJECTION_SIZE or raw[:4] != b"PJ\x01\x00":
            raise ValueError("invalid Store projection header or width")
        state = cls(*struct.unpack_from(">32sQQQQ32s32s", raw, 4), raw)
        if not any(state.projection) or state.verification > 2 or state.status > 4:
            raise ValueError("invalid Store projection identity or codes")
        return state

    @property
    def is_current(self) -> bool:
        """Mirror Store's receipt verdict independently of Index feed coverage."""
        return (self.observed_generation == self.canonical_generation
                and self.status == 0 and self.verification == 1)


@dataclass(frozen=True)
class ProjectionQuery:
    store_generation: int
    index_through_generation: int
    freshness: str
    complete: bool
    result_identity: str
    projections: tuple[StoreProjectionState, ...]

    def as_projection(self) -> dict:
        return {
            "source_authority": "store.projection.v1",
            "store_generation": self.store_generation,
            "index_through_generation": self.index_through_generation,
            "freshness": self.freshness,
            "complete": self.complete,
            "result_identity": self.result_identity,
            "projections": [{
                "projection": row.projection.hex(),
                "canonical_generation": row.canonical_generation,
                "observed_generation": row.observed_generation,
                "verification": row.verification,
                "status": row.status,
                "evidence": row.evidence.hex(),
                "supersedes": row.supersedes.hex() if any(row.supersedes) else None,
                "receipt_current": row.is_current,
            } for row in self.projections],
        }


@dataclass(frozen=True)
class StoreCommit:
    feed: StoreFeed
    relations: tuple[StoreRelation, ...] = ()
    provenance: tuple[StoreProvenance, ...] = ()
    projections: tuple[StoreProjectionState, ...] = ()

    def validate(self) -> None:
        seen = {}
        for row in self.projections:
            if StoreProjectionState.decode(row.raw) != row:
                raise ValueError("Store projection fields disagree with bytes")
            if seen.setdefault(row.projection, row) != row:
                raise ValueError("conflicting projection states in one generation")
        if self.feed.relation_count != len(self.relations):
            raise ValueError("Store feed relation count does not match commit")
        if self.feed.provenance_count != len(self.provenance):
            raise ValueError("Store feed provenance count does not match commit")
        if any(r.generation != self.feed.generation for r in self.relations):
            raise ValueError("relation generation does not match Store feed")


@dataclass(frozen=True)
class DerivedQuery:
    store_generation: int
    index_through_generation: int
    freshness: str
    complete: bool
    source_authority: str
    result_identity: str
    relations: tuple[StoreRelation, ...]

    def as_projection(self) -> dict:
        """JSON-friendly external projection; never the canonical identity."""
        return {
            "store_generation": self.store_generation,
            "index_through_generation": self.index_through_generation,
            "freshness": self.freshness,
            "complete": self.complete,
            "source_authority": self.source_authority,
            "result_identity": self.result_identity,
            "relations": [
                {
                    **({"kind": r.kind} if r.relation_type is None else {
                        "relation_type": r.relation_type.hex(),
                        "metadata_type": r.metadata_type.hex() if r.metadata_type else None,
                        "metadata_root": r.metadata_root.hex() if r.metadata_root else None,
                    }),
                    "source_identity": r.source.hex(),
                    "target_identity": r.target.hex(),
                    "generation": r.generation,
                    "provenance_identity": r.provenance.hex(),
                    "ordinal": r.ordinal,
                }
                for r in self.relations
            ],
        }


def _freshness(index_generation: int, store_generation: int) -> tuple[str, bool]:
    if index_generation == store_generation:
        return "complete", True
    if index_generation < store_generation:
        return "stale", False
    return "future_invalid", False


class DerivedStoreIndex:
    """Disposable relation projection with explicit Store generation state."""

    def __init__(self) -> None:
        self._projections: dict[bytes, StoreProjectionState] = {}
        self._relations: dict[tuple[bytes, bytes, bytes, int], StoreRelation] = {}
        self._by_source: dict[bytes, set[tuple[bytes, bytes, bytes, int]]] = {}
        self._by_target: dict[bytes, set[tuple[bytes, bytes, bytes, int]]] = {}
        self._by_relation_type: dict[bytes, set[tuple[bytes, bytes, bytes, int]]] = {}
        self.store_generation = 0
        self.index_through_generation = 0

    @classmethod
    def rebuild(cls, commits: list[StoreCommit]) -> "DerivedStoreIndex":
        index = cls()
        for position, commit in enumerate(sorted(commits, key=lambda value: value.feed.generation)):
            index._accept(commit, replace=position == 0)
        return index

    def _index_relation(self, relation: StoreRelation) -> None:
        ident = relation.identity
        self._relations[ident] = relation
        self._by_source.setdefault(relation.source, set()).add(ident)
        self._by_target.setdefault(relation.target, set()).add(ident)
        if relation.relation_type is not None:
            self._by_relation_type.setdefault(relation.relation_type, set()).add(ident)

    def _clear_indices(self) -> None:
        self._relations.clear()
        self._projections.clear()
        self._by_source.clear()
        self._by_target.clear()
        self._by_relation_type.clear()

    def _accept(self, commit: StoreCommit, replace: bool) -> None:
        commit.validate()
        if not replace and commit.feed.generation <= self.index_through_generation:
            raise ValueError("Store commits must advance monotonically")
        if replace:
            self._clear_indices()
        for row in commit.projections:
            self._projections[row.projection] = row
        for relation in commit.relations:
            self._index_relation(relation)
        self.index_through_generation = commit.feed.generation
        self.store_generation = max(self.store_generation, commit.feed.generation)

    def apply(self, commit: StoreCommit) -> None:
        """Apply one deterministic Store change description."""
        if commit.feed.generation <= self.index_through_generation:
            raise ValueError("Index cannot apply a non-advancing Store generation")
        self._accept(commit, replace=False)

    def sync_from_embedded_store(
        self,
        embedded_store: object,
        *,
        max_generations: int = 256,
    ) -> int:
        """Incrementally pull new generations from an ``mncs_store.EmbeddedStore``.

        Uses ``EmbeddedStore.commits_since(self.index_through_generation)`` so only
        newly committed delta ``MR v2`` relations, ``MP v1`` provenance, and ``PJ v1``
        projection states are decoded and applied. Returns the number of generations
        applied.
        """
        commits_since = getattr(embedded_store, "commits_since", None)
        if not callable(commits_since):
            raise TypeError("embedded_store must provide commits_since(after_generation, ...)")
        deltas = commits_since(self.index_through_generation, max_generations=max_generations)
        applied = 0
        for delta in deltas:
            feed = StoreFeed.decode(delta["feed"])
            relations = tuple(StoreRelation.decode(raw) for raw in delta.get("relations", ()))
            provenance = tuple(StoreProvenance.decode(raw) for raw in delta.get("provenance", ()))
            projections = tuple(StoreProjectionState.decode(raw) for raw in delta.get("projections", ()))
            commit = StoreCommit(
                feed=feed,
                relations=relations,
                provenance=provenance,
                projections=projections,
            )
            self.apply(commit)
            applied += 1
        current_gen = getattr(embedded_store, "current_generation", None)
        head_gen = (
            current_gen()
            if callable(current_gen)
            else (current_gen if isinstance(current_gen, int) else getattr(embedded_store, "generation", self.store_generation))
        )
        if isinstance(head_gen, int) and head_gen > self.store_generation:
            self.observe_store_generation(head_gen)
        return applied

    def observe_store_generation(self, generation: int) -> None:
        """Record a newer Store head without pretending the index caught up."""
        if generation < self.store_generation:
            raise ValueError("Store generation moved backwards")
        self.store_generation = generation

    def destroy(self) -> None:
        """Drop all derived state; canonical Store records are unaffected."""
        self._clear_indices()
        self.index_through_generation = 0
        self.store_generation = 0

    @property
    def relations(self) -> tuple[StoreRelation, ...]:
        return tuple(sorted(self._relations.values(), key=lambda r: r.identity))

    def query_projections(self, projection: bytes | None = None) -> ProjectionQuery:
        if projection is None:
            hits = tuple(self._projections[key] for key in sorted(self._projections))
        else:
            if not isinstance(projection, bytes) or len(projection) != 32 or not any(projection):
                raise ValueError("expected a nonzero 32-byte projection identity")
            row = self._projections.get(projection)
            hits = () if row is None else (row,)
        freshness, complete = _freshness(self.index_through_generation, self.store_generation)
        digest = hashlib.sha256(b"mncs-index/projection-v1\0")
        for row in hits:
            digest.update(row.raw)
        return ProjectionQuery(self.store_generation, self.index_through_generation,
                               freshness, complete, digest.hexdigest(), hits)

    def query_relations(
        self,
        *,
        target: bytes | None = None,
        source: bytes | None = None,
        kind: int | None = None,
        relation_type: bytes | None = None,
    ) -> DerivedQuery:
        freshness, complete = _freshness(
            self.index_through_generation, self.store_generation
        )
        if relation_type is not None and (
            kind is not None or not isinstance(relation_type, bytes)
            or len(relation_type) != 32 or not any(relation_type)
        ):
            raise ValueError("select a legacy kind or one nonzero relation type")
        candidate_sets: list[set[tuple[bytes, bytes, bytes, int]]] = []
        if source is not None:
            candidate_sets.append(self._by_source.get(bytes(source), set()))
        if target is not None:
            candidate_sets.append(self._by_target.get(bytes(target), set()))
        if relation_type is not None:
            candidate_sets.append(self._by_relation_type.get(relation_type, set()))
        if candidate_sets:
            selected_ids = set.intersection(*candidate_sets)
            candidates = sorted(
                (self._relations[ident] for ident in selected_ids),
                key=lambda r: r.identity,
            )
        else:
            candidates = list(self.relations)
        hits = tuple(
            relation
            for relation in candidates
            if (target is None or relation.target == bytes(target))
            and (source is None or relation.source == bytes(source))
            and (kind is None or relation.kind == kind)
            and (relation_type is None or relation.relation_type == relation_type)
        )
        result_identity = hashlib.sha256(
            (b"mncs-index/result-v2\0" if any(r.relation_type for r in hits)
             else b"mncs-index/result-v1\0") + b"".join(r.raw for r in hits)
        ).hexdigest()
        return DerivedQuery(
            store_generation=self.store_generation,
            index_through_generation=self.index_through_generation,
            freshness=freshness,
            complete=complete,
            source_authority="Commons pressure lifecycle and family semantics",
            result_identity=result_identity,
            relations=hits,
        )
