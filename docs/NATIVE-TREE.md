# Linux recursive Index profile

The compiler tree adapter (0607bca) feeds a private flat view to the same
native application. Index decodes paths, compares HEAD, parses, sorts,
persists and queries in MNCS. No retained runner is invoked. The worker pool
only reads input files. Use stable inputs and a separate, private, persistent
view directory per corpus. All processes must use the same locking convention.

From the Index root, with COMPILER, STDLIB (library directory) and PLATFORM
(src/platform directory) set, run the integration test.

```bash
TREE=$(mktemp)
clang -std=c11 -pthread "$COMPILER/tools/fs_runtime/tree.c" -o "$TREE"
bash scripts/check-native-tree.sh "$TREE" "$STDLIB" "$PLATFORM"
```

The script shows library setup and the full lifecycle. For a fresh view use
`mkdir -m 700 "$VIEW" "$VIEW/.tree-view"` once. With LIB staged as in the test,
publish with the following operator-side sequence.

```bash
(
  set -e
  exec 9<"$VIEW"
  flock -x 9
  "$TREE" "$SOURCE" 4
  mncs-gen10 run-app apps/mncs-index-native.json --library "$LIB" \
    --library "$STDLIB" --step-budget 40000000 --grant-fs "fs_root=$VIEW" -- build tree
)
```

Use build-inc tree N or watch-step tree N for an expected HEAD generation N.
Exit 3 refuses a stale or absent HEAD. The generation check and replacement
are serialized by the same exclusive directory flock. Refresh and write
must remain in the same scope. Never run a writer after a failed refresh.
Always refresh before a tree build, including after interruption. Keep
pin, unpin, compact and reclaim exclusive too. Query and check under a
shared directory flock held until the application exits. Linux releases
that reader lease on final descriptor close, including process death.
Persistent pins are explicit, generation-wide and require explicit unpin.
Readers block publication and reclamation while active. This coarse lease
does not provide simultaneous lock-free snapshot reads and publication.
Unwrapped invocations bypass exclusion. Do not mix flat and tree modes.

The grant rejects unsupported names and inputs before guest publication.
See compiler tools/fs_runtime/README.md for bounds. The view marker and
retained generations consume entry budget. Reclaim or compact under lock
before exhausting it. The four-digit generation namespace ends at 9999.
The 64-symbol and query output bounds remain. No general MNCS task pool,
event watcher, distributed scheduler or host-runner retirement is implied.

## Integrated Linux launcher

With the same staged LIB and private VIEW described above, install once
in a private directory. The compiler tree.c must support MNCS_RUNNER.

```bash
bash scripts/build-leased-tree.sh "$COMPILER" "$STDLIB" "$LIB" "$PRIVATE/index"
"$PRIVATE/index" "$VIEW" "$SOURCE" 4 build tree
"$PRIVATE/index" "$VIEW" "$SOURCE" 4 build-inc tree 0
"$PRIVATE/index" "$VIEW" "$SOURCE" 4 query-all
bash scripts/check-native-tree.sh "$COMPILER" "$STDLIB" "$PLATFORM"
```

The launcher binds the application and libraries at install time and
acquires the lease before refreshing the input view. Queries and check
share the directory. All other commands take an exclusive lease. Busy
returns 75, distinct from stale generation 3. Retry busy with bounded
backoff and preserve the expected generation. Direct run-app users must
still follow the same advisory protocol. The native application owns the
inherited directory descriptor until exit. No long-lived lease daemon or
lock file is needed. Keep the installed paths stable and rebuild after
moving a dependency.
