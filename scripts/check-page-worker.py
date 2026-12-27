"""Check the fixed page worker and the original zero-argument digest ABI."""
import re
import struct
import subprocess
import sys

worker, lib, std = sys.argv[1:]
raw = ["mncs-gen10", "run-app", "apps/digest-worker.json", "--library", lib,
       "--library", std, "--step-budget", "10000000", "--"]
for n in (0, 1, 1015, 1024, 1025, 2030, 4060, 4096):
    data = (b"\x00z\xffab c\t\nXXr\r" * 345)[:n]
    state = 14695981039346656037
    words = lines = flag = 0
    for offset in range(0, max(n, 1), 1015):
        page = data[offset:offset+1015]
        reply = subprocess.check_output([worker], input=struct.pack(">QB", state, flag)+page, timeout=45)
        size, state, w, l, flag = struct.unpack(">QQQQB", reply)
        assert size == len(page)
        words += w
        lines += l
    h = 14695981039346656037
    for c in data:
        h = ((h ^ c)*1099511628211) % (1 << 64)
    assert state == h
    assert words == len(re.findall(rb"[^ \t\r\n]+", data))
    assert lines == data.count(b"\n")
    assert flag == int(bool(data) and data[-1] not in b" \t\r\n")
    if n <= 1024:
        assert subprocess.check_output(raw, input=data, timeout=45) == struct.pack(">QQQQ", n, state, words, lines)
    print("PASS", n, words, lines, flush=True)
for data in [b"", bytes(8), bytes(8)+b"\x02", bytes(1025)]:
    result = subprocess.run([worker], input=data, capture_output=True, timeout=45)
    assert result.returncode and not result.stdout
print("malformed and oversized refusal PASS")
