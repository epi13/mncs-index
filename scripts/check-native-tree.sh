#!/usr/bin/env bash
# Linux integration test. All business decisions run in the native application.
set -euo pipefail
cd "$(dirname "$0")/.."
tree=$(realpath "$1")
stdlib=$(realpath "$2")
platform=$(realpath "$3")
t=$(mktemp -d)
trap 'rm -rf -- "$t"' EXIT
mkdir -p "$t/lib/mncs/index/native" "$t/lib/mncs/platform" "$t/input/a" "$t/input/b"
cp src/*.mncs "$t/lib/mncs/index/"
cp src/native/*.mncs "$t/lib/mncs/index/native/"
cp "$platform"/*.mncs "$t/lib/mncs/platform/"
for d in one many; do
    mkdir -m 700 "$t/$d" "$t/$d/.tree-view"
done
app() {
    mncs-gen10 run-app apps/mncs-index-native.json --library "$t/lib" --library "$stdlib" \
        --step-budget 40000000 --grant-fs "fs_root=$view" -- "$@"
}
publish() (
    exec 9<"$view"
    flock -x 9 || exit 1
    "$tree" "$t/input" "$workers" || exit 1
    app "$@"
)
read_view() (exec 9<"$view"; flock -s 9; app "$@")
write_view() (exec 9<"$view"; flock -x 9; app "$@")
if [[ -d "$tree" ]]; then
    bash scripts/build-leased-tree.sh "$tree" "$stdlib" "$t/lib" "$t/leased" "${@:4:1}"
    publish() { "$t/leased" "$view" "$t/input" "$workers" "$@"; }
    read_view() { publish "$@"; }
    write_view() { publish "$@"; }
fi
printf 'module demo.a;\nfn alpha() -> (r: u64) { return 1; }\n' >"$t/input/a/same.mncs"
printf 'module demo.b;\nfn beta() -> (r: u64) { return 2; }\n' >"$t/input/b/same.mncs"
printf 'old\n' >"$t/input/root.txt"
view=$t/many
workers=4
publish build tree | tee "$t/build" | jq -e '.files==3 and .generation==0'
view=$t/one
workers=1
publish build tree >"$t/serial"
cmp "$t/build" "$t/serial"
cmp "$t/one/.idx-gen-0000.dat" "$t/many/.idx-gen-0000.dat"
view=$t/many
workers=4
if [[ -x "$t/leased.worker" ]]; then
    cp "$view/.idx-head.dat" "$t/before"
    mv "$t/leased.worker" "$t/good"
    cp /usr/bin/false "$t/leased.worker"
    if publish build-inc tree 0; then exit 1; else test "$?" = 7; fi
    cmp "$t/before" "$view/.idx-head.dat"
    test ! -e "$view/.idx-gen-0001.dat"
    mv "$t/good" "$t/leased.worker"
fi
read_view query-path a/same.mncs | jq -e '.records==["a/same.mncs"]'
read_view query-symbol beta | jq -e '.total==1'
write_view pin 0 | jq -e .ok
# Keep a shared lease while another process tries to replace the snapshot.
(
    flock -s 9
    flock -sn "$view" true
    if flock -xn "$view" true; then exit 1; fi
    if [[ -x "$t/leased" ]]; then
        read_view query-all | jq -e '.total==3'
        for cmd in build-inc reclaim pin unknown; do
            if publish "$cmd"; then exit 1; else test "$?" = 75; fi
        done
    else
        if "$tree" "$t/input" 2 9<"$view"; then exit 1; fi
    fi
) 9<"$view"
rm "$t/input/root.txt"
echo new >"$t/input/a/new.txt"
echo changed >>"$t/input/b/same.mncs"
publish build-inc tree 0 | tee "$t/inc" | jq -e '.generation==1 and .added==1 and .modified==1 and .removed==1 and .reused==1'
cp "$view/.idx-head.dat" "$t/head"
if publish build-inc tree 0; then exit 1; else test "$?" = 3; fi
cmp "$t/head" "$view/.idx-head.dat"
publish watch-step tree 1 | tee "$t/watch" | jq -e '.changed==false and .generation==1'
jq -es '.[0].index_hash==.[1].index_hash' "$t/inc" "$t/watch"
if write_view build; then exit 1; fi
cmp "$t/head" "$view/.idx-head.dat"
write_view reclaim | jq -e '.preserved_pinned==1'
read_view check | jq -e .ok
write_view unpin 0 | jq -e .ok
write_view compact | jq -e .ok
test ! -e "$view/.idx-gen-0000.dat"
view=$t/one
workers=1
publish build tree 0 | tee "$t/clean" | jq -e '.files==3'
cat "$t/inc" "$t/clean"
cmp "$t/one/.idx-gen-0001.dat" "$t/many/.idx-gen-0001.dat"
jq -es '.[0].fingerprint==.[1].fingerprint and .[0].index_hash==.[1].index_hash' "$t/inc" "$t/clean"
printf 'BAD!' | dd of="$view/.idx-gen-0001.dat" bs=1 seek=$(($(stat -c%s "$view/.idx-gen-0001.dat")-44)) conv=notrunc 2>/dev/null
if read_view check >"$t/bad"; then exit 1; fi
jq -e '.error_code==5' "$t/bad"
cp "$view/.idx-head.dat" "$t/corrupt-head"
if publish build-inc tree 1; then exit 1; fi
cmp "$t/corrupt-head" "$view/.idx-head.dat"

if [[ -x "$t/leased.worker" ]]; then
    # A serial or pair-only supervisor cannot satisfy this barrier. Include
    # an empty file and an odd tail to check dense scatter into document order.
    mkdir -m700 "$t/wide" "$t/wide/.tree-view" "$t/plain" "$t/plain/.tree-view" "$t/corpus"
    for tag in A B C D E F G H I; do printf '%s' "$tag" >"$t/corpus/$tag.txt"; done
    : >"$t/corpus/Z.txt"
    "$t/leased" "$t/plain" "$t/corpus" 1 build tree >"$t/plain-result"
    mv "$t/leased.worker" "$t/fixed"
    cat >"$t/leased.worker" <<'PY'
#!/usr/bin/python3
from pathlib import Path
import subprocess, sys, time
root = Path(__file__).parent
data = sys.stdin.buffer.read(1025)
if len(data) != 10 or not 65 <= data[-1] <= 73:
    sys.exit(8)
(root / ("arrived-" + str(data[-1]))).touch(exist_ok=False)
end = time.monotonic() + 8
while len(list(root.glob("arrived-*"))) < 8:
    if time.monotonic() >= end:
        sys.exit(9)
    time.sleep(.01)
sys.exit(subprocess.run([root / "fixed"], input=data).returncode)
PY
    chmod 700 "$t/leased.worker"
    "$t/leased" "$t/wide" "$t/corpus" 8 build tree >"$t/wide-result"
    test "$(find "$t" -maxdepth 1 -name 'arrived-*' | wc -l)" = 9
    cmp "$t/plain-result" "$t/wide-result"
    cmp "$t/plain/.idx-head.dat" "$t/wide/.idx-head.dat"
    cmp "$t/plain/.idx-gen-0000.dat" "$t/wide/.idx-gen-0000.dat"
    mv "$t/fixed" "$t/leased.worker"
    "$t/leased" "$t/wide" "$t/corpus" 8 check | jq -e '.ok'
    echo 'eight live workers, odd tail and empty document parity PASS'
    python3 scripts/check-page-worker.py "$t/leased.worker" "$t/lib" "$stdlib"
    # Two identical documents with declarations on both sides of window 12.
    # The third document crosses a 64-byte parser window without a newline.
    mkdir -m700 "$t/symbols" "$t/symbols/.tree-view" "$t/single" "$t/single/.tree-view" "$t/modules"
    python3 - "$t/modules" <<'PY'
import pathlib, sys
p = pathlib.Path(sys.argv[1])
data = b"".join(b"  fn name%02d()\n" % i for i in range(25))
for file in ["a.mncs", "b.mncs"]:
    (p / file).write_bytes(data)
(p / "c.mncs").write_bytes(b"x"*64 + b"\trecord " + b"Z"*48 + b" {}\n" + b"x"*3900)
PY
    "$t/leased" "$t/single" "$t/modules" 1 build tree >"$t/serial-symbols"
    "$t/leased" "$t/symbols" "$t/modules" 3 build tree >"$t/parallel-symbols"
    jq -e '.symbols==49 and .sync_barriers==4' "$t/parallel-symbols"
    cmp "$t/serial-symbols" "$t/parallel-symbols"
    cmp "$t/single/.idx-gen-0000.dat" "$t/symbols/.idx-gen-0000.dat"
    cp "$t/symbols/.idx-head.dat" "$t/symbol-head"
    mv "$t/leased.worker" "$t/real-worker"
    cat >"$t/leased.worker" <<'PY'
#!/usr/bin/python3
from pathlib import Path
import subprocess, sys
root = Path(__file__).parent
data = sys.stdin.buffer.read()
reply = bytearray(subprocess.check_output([root / "real-worker"], input=data))
if data[8] in (4, 5) and len(reply) >= 97:
    reply[35] = 49
    (root / "invalid-symbol").touch()
sys.stdout.buffer.write(reply)
PY
    chmod 700 "$t/leased.worker"
    if "$t/leased" "$t/symbols" "$t/modules" 3 build-inc tree 0; then exit 1; else test "$?" = 7; fi
    test -f "$t/invalid-symbol"
    cmp "$t/symbol-head" "$t/symbols/.idx-head.dat"
    test ! -e "$t/symbols/.idx-gen-0001.dat"
    mv "$t/real-worker" "$t/leased.worker"
    echo 'parallel declaration merge and invalid symbol refusal PASS'
    # A word spans the first page boundary, and the shorter file finishes
    # three pages earlier. The second document also contains non-UTF8 bytes.
    mkdir -m700 "$t/pages" "$t/pages/.tree-view" "$t/reference" "$t/reference/.tree-view" "$t/binary"
    # Internal history must not consume document ordinals.
    touch "$t/pages"/.idx-history-{1..70} "$t/reference"/.idx-history-{1..70}
    python3 - "$t/binary" <<'PY'
from pathlib import Path
import sys
root = Path(sys.argv[1])
(root / "a.txt").write_bytes(b"Z"*1025)
(root / "b.txt").write_bytes((b"abcd "*202 + b"wordCROSSES" + b"\n\0\xff"*1025)[:4096])
PY
    "$t/leased" "$t/reference" "$t/binary" 1 build tree >"$t/expected"
    "$t/leased" "$t/pages" "$t/binary" 2 build tree >"$t/actual"
    cmp "$t/expected" "$t/actual"
    cmp "$t/reference/.idx-gen-0000.dat" "$t/pages/.idx-gen-0000.dat"
    cp "$t/pages/.idx-head.dat" "$t/saved-head"
    mv "$t/leased.worker" "$t/real-worker"
    cat >"$t/leased.worker" <<'PY'
#!/usr/bin/python3
import pathlib, subprocess, sys
root = pathlib.Path(__file__).parent
data = sys.stdin.buffer.read(1025)
if data[:8] != bytes.fromhex("cbf29ce484222325"):
    (root / "continuation-seen").touch()
    sys.exit(9)
sys.exit(subprocess.run([root / "real-worker"], input=data).returncode)
PY
    chmod 700 "$t/leased.worker"
    if "$t/leased" "$t/pages" "$t/binary" 2 build-inc tree 0; then exit 1; else test "$?" = 7; fi
    test -f "$t/continuation-seen"
    cmp "$t/saved-head" "$t/pages/.idx-head.dat"
    test ! -e "$t/pages/.idx-gen-0001.dat"
    echo 'paged serial parity and continuation failure PASS'
fi
