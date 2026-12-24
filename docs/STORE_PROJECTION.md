# Store-backed Index projection

`mncs-index` now has an explicit `DerivedStoreIndex` adapter for the versioned
Store relation and commit-feed records. Its state is disposable: it contains
only derived relation maps, an Index-through generation, and a query-result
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
