"""Run the native Index pair on the Linux process provider."""
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
MASK = (1 << 64) - 1


def seq(data):
    return {"sequence": {"values": [{"byte": {"value": b}} for b in data]}}


def expected(data):
    h = 14695981039346656037
    for ch in data:
        h = ((h ^ ch)*1099511628211) & MASK
    return dict(size=len(data), state=h, words=len(re.findall(rb"[^ \r\t\n]+", data)),
                lines=data.count(b"\n"))


def running(manifest):
    # Count only processes running this specific temporary worker manifest.
    found = set()
    for path in Path("/proc").glob("[0-9]*"):
        try:
            if (path / "comm").read_text().strip() not in ("mncs", "mncs-gen10"):
                continue
            if (path / "cmdline").read_bytes().split(b"\0")[1:3] == [b"run-app", bytes(manifest)]:
                found.add(path.name)
        except OSError:
            continue
    return found


def exercise(work, exe, manifest, args, left, right):
    cwd = work / "cwd"
    cwd.mkdir(mode=0o700)
    inputs = work / "args"
    inputs.write_text(json.dumps(list(map(seq,[bytes(exe),bytes(cwd),left,right]))))
    cmd = ["mncs-gen10", "call", ROOT / "programs/parallel_digest.mncs",
           "--library", work.parent / "lib", "--library", args.vm / "src", "--library", args.std,
           "--module", "mncs.index.parallel_digest.v1", "--function", "compute",
           "--args", inputs, "--grant-process", f"process_capability={exe}",
           "--grant-fs", f"fs_root={cwd}", "--step-budget", "40000000"]
    overlap = 0
    with (work / "reply").open("wb") as out, subprocess.Popen(cmd, stdout=out) as proc:
        deadline = time.monotonic()+80
        while proc.poll() is None:
            if time.monotonic() > deadline:
                proc.kill()
                raise TimeoutError("native pair")
            if len(running(manifest)) == 2:
                overlap += 1
            time.sleep(.025)
    reply = (work / "reply").read_bytes()
    if proc.returncode:
        raise ValueError(reply[:1000])
    call = json.loads(reply)["call"]
    fields = dict(call["returned"][0]["record"]["fields"])
    if fields["status"]["integer"]["value"] or not fields["cleaned"]["boolean"]["value"]:
        raise ValueError((fields["status"],len(call["effects"]),[(p.name,p.read_bytes()[:120]) for p in cwd.iterdir()]))
    values = []
    for key,data in (("left",left),("right",right)):
        actual = {name:value["integer"]["value"] for name,value in fields[key]["record"]["fields"]}
        assert actual == expected(data), actual
        values.append(actual["state"])
    z = (values[0]*1099511628211 + values[1]*16777619) & MASK
    combined = fields["combined"]["integer"]["value"]
    assert combined == (z+(z >> 31)) & MASK
    assert sum("process_reap" in e["provenance"] for e in call["effects"]) == 2
    print(json.dumps(dict(input_sizes=[len(left),len(right)],combined=combined,
                          overlap_samples=overlap,cleaned=True)),flush=True)
    assert overlap > 0
    return combined


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("compiler","vm","std"):
        parser.add_argument(name,type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        lib = root / "lib/mncs/index"
        (lib / "native").mkdir(parents=True)
        shutil.copy(ROOT / "src/digest.mncs",lib)
        shutil.copy(ROOT / "src/extract.mncs",lib)
        shutil.copy(ROOT / "src/native/declarations.mncs",lib / "native")
        shutil.copy(ROOT / "src/native/encoding.mncs",lib / "native")
        (root / "apps").mkdir()
        (root / "programs").mkdir()
        manifest = root / "apps/digest-worker.json"
        shutil.copy(ROOT / "apps/digest-worker.json",manifest)
        shutil.copy(ROOT / "programs/digest_worker.mncs",root / "programs")
        exe = root / "worker"
        runner = Path(shutil.which("mncs-gen10")).resolve()
        flags = {"MNCS_PROGRAM":runner,"MNCS_WORKER_APP":manifest,
                 "MNCS_WORKER_LIB":root/"lib","MNCS_WORKER_STD":args.std.resolve()}
        subprocess.run(["clang","-Wall","-Wextra","-Werror","-std=c11","-DMNCS_LIVE","-DMNCS_PAIR",
                        "-DMNCS_PROMPT",*[f'-D{k}="{v}"' for k,v in flags.items()],
                        args.compiler/"tools/process_runtime/bind.c","-o",exe], check=True)
        subprocess.run([runner,"run-app",manifest,"--library",root/"lib","--library",args.std,
                        "--step-budget","10000000","--"],input=b"",stdout=subprocess.PIPE,check=True)
        a = bytes(range(256))*4
        b = b"x"*65+b"\tword\n"*100
        results = []
        for i,(x,y) in enumerate(((a,b),(b,a),(a,b),(b"",b"\0"))):
            folder = root / str(i)
            folder.mkdir()
            results.append(exercise(folder,exe,manifest,args,x,y))
        assert results[0] == results[2] and results[0] != results[1]


if __name__ == "__main__":
    main()
