# Store-backed Index projection

`mncs-index` now has an explicit `DerivedStoreIndex` adapter for the versioned
Store relation and commit-feed records. Its state is disposable: it contains
derived relation and projection maps, an Index-through generation, and a query-result
identity. It does not allocate Store logical identities, publish generations,
or own pressure/family meanings.

The `store_feed.mncs` kernel owns the freshness vocabulary:

```text
index through Store generation == Store head  → complete
index through Store generation < Store head    → stale/incomplete
index through Store generation > Store head    → invalid future state
```

The existing `runner/mncs_index/store.py` remains a scheduled migration and
differential/reference path. New Store-backed projection code must not add
canonical persistence semantics there. Full publication/MVCC cutover is a
follow-up once the live Store feed adapter is connected to a Store instance.

## Relation wire compatibility

The feed adapter accepts v1 (80 bytes) and Store v2 (172 bytes). Select
v2 records with relation_type, the full 32-byte producer identity. Integer
kind filters remain v1-only. A v2 metadata type and metadata root must
appear together. Both remain opaque identities in the projection.
Mixed queries order by the tagged type, source, target and ordinal.
Their result digest uses the v2 domain when any hit is v2. Legacy-only
results retain their original digest. This adapter consumes committed rows.
It does not authenticate the Store root or interpret metadata.

## Projection receipts

Supply decoded 132-byte PJ v1 records in StoreCommit.projections. Replay
selects the last supplied state for each 32-byte projection identity by
feed generation. Commit generations must be distinct. Conflicting rows
for one identity in a commit fail before the index advances.

Use query_projections(key) for one identity or query_projections() for
all identities in byte order. The result digest covers the matching raw
receipts. Check feed coverage (complete) separately from receipt_current
in as_projection(). A current receipt can be behind a newer Store head.
A complete feed can contain stale projections or no matching receipt.
Producer generations are independent of feed position. Consumers retain
responsibility for reconciliation and authorization.
