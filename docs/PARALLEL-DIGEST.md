# Native parallel document digests

The typed entry mncs.index.parallel_digest.v1.compute in programs/parallel_digest.mncs
accepts the fixed adapter path and private cwd (both byte views up to 1024)
and two document byte views of at most 1024 bytes each. It starts two
independent native applications in one MNCS process session. Each worker
uses the existing Index window fold and carries word state across chunks.
Workers have no filesystem or process grants. Their 32-byte replies contain
big-endian length, digest, word count and newline count. The supervisor
checks completion, cleanup, exact size and capture flags before applying
Index's ordered combine. Failure yields no accepted partial digest.

Run from the Index root on Linux with Gen-10 on PATH and a user bus.

```bash
python3 -B scripts/check-parallel-digest.py "$COMPILER" "$VM_REPO" "$STDLIB_LIBRARY"
```

Use compiler a749988 and VM 554b4fe or compatible successors. The test
installs the worker and its libraries in a temporary directory, prewarms
the app cache, binds the exact executable and manifest, and invokes the
MNCS supervisor with a new workspace per pair. Python measures overlap
and checks results independently. It performs no worker scheduling.
The worker count is two and the owner applies per-lane backpressure.
On admission failure, deadline, stream failure or cancellation discard
the whole pair and retry in a fresh workspace. No worker mutates an index.
This opt-in kernel does not change the standard build's serial scan or
its on-disk fingerprint. There is no claimed speedup for small inputs.

The 1024/665 byte repeat yielded 10753648405544784185 twice. Swapping
documents yielded 5154217215660280954. Both worker processes were observed
together in every case, including empty and NUL input. Fabric job
mncs-control:1e876c39295e6bd5d63e independently checked the binary frames
and ordered results on collamore02-windows. Native execution was on Linux.
