"""Retained in-process MNCS kernel bridge (with CLI fallback).

Rights & Provenance Phase IV-B / PRESS-010: replaces the per-window `mncs execute`
subprocess storm with retained in-process `libmncs_embed.so` sessions backed by
content-addressed compiled `backend.json` artifacts. Every semantic verdict still
executes real MNCS source from `src/*.mncs`; the bridge adds no semantics.

Legacy per-call CLI mode remains available when `MNCS_INDEX_BRIDGE=cli` or
`Bridge(..., mode="cli")` is requested (for differential verification and
before/after benchmarking).
"""

from __future__ import annotations

import atexit
import ctypes
import hashlib
import json
import os
import secrets
import subprocess
import tempfile
import threading
import weakref
from dataclasses import dataclass
from pathlib import Path
from typing import Any


EMBED_CALL_BATCH_MAX = 4096
EMBED_TARGET = "mncs-research-bytecode"
ARTIFACT_CACHE_SCHEMA = "mncs-index-artifact-cache/1"


class BridgeError(Exception):
    """Transport-level failure: missing binary/library, compile failure, crash, timeout, bad JSON."""


class MNCSError(Exception):
    """The MNCS kernel reported a non-`returned` status (failure, budget,
    unsupported, invalid request). Carries kernel + status for typed
    failure propagation (RFC 0002)."""

    def __init__(self, module: str, function: str, status: str, detail: str = ""):
        super().__init__(f"mncs {module}::{function}: {status} {detail}".strip())
        self.module = module
        self.function = function
        self.status = status
        self.detail = detail


def _candidate_language_roots(anchor: str) -> list[Path]:
    roots: list[Path] = []
    for env_key in ("MNCS_LANGUAGE_ROOT", "MNCS_LANGUAGE_CHECKOUT"):
        val = os.environ.get(env_key)
        if val:
            roots.append(Path(val).expanduser().resolve())
    p = Path(anchor).resolve()
    for parent in list(p.parents)[:5]:
        cand = parent / "mncs-language"
        if cand.is_dir():
            roots.append(cand)
    seen: list[Path] = []
    for r in roots:
        if r not in seen:
            seen.append(r)
    return seen


def default_binary() -> str:
    if os.environ.get("MNCS_BIN"):
        return os.environ["MNCS_BIN"]
    here = os.path.dirname(os.path.abspath(__file__))
    for root in _candidate_language_roots(here):
        for profile in ("release", "debug"):
            cand = root / "target" / profile / "mncs"
            if cand.is_file() and os.access(cand, os.X_OK):
                return str(cand)
    return "mncs"


def default_embed_lib() -> str | None:
    if os.environ.get("MNCS_EMBED_LIB"):
        p = os.environ["MNCS_EMBED_LIB"]
        return p if os.path.isfile(p) else None
    here = os.path.dirname(os.path.abspath(__file__))
    for root in _candidate_language_roots(here):
        for profile in ("release", "debug"):
            cand = root / "target" / profile / "libmncs_embed.so"
            if cand.is_file():
                return str(cand)
    return None


def _default_library_dir(src_dir: str) -> str | None:
    if os.environ.get("MNCS_LIBRARY_PATH"):
        return os.environ["MNCS_LIBRARY_PATH"]
    stdlib_env = os.environ.get("MNCS_STDLIB_ROOT")
    if stdlib_env:
        lib = Path(stdlib_env).expanduser().resolve() / "library"
        if lib.is_dir():
            return str(lib)
    for root in _candidate_language_roots(src_dir):
        stdlib_lib = root.parent / "mncs-stdlib" / "library"
        if stdlib_lib.is_dir():
            return str(stdlib_lib)
        legacy = root / "library"
        if legacy.is_dir():
            return str(legacy)
    return None


def u64(v: int) -> dict:
    if not 0 <= v < 2**64:
        raise ValueError(f"u64 out of range: {v}")
    return {"integer": {"value": v, "type": {"bits": 64, "signed": False}}}


def i64(v: int) -> dict:
    if not -(2**63) <= v < 2**63:
        raise ValueError(f"i64 out of range: {v}")
    return {"integer": {"value": v, "type": {"bits": 64, "signed": True}}}


def boolean(v: bool) -> dict:
    return {"boolean": {"value": bool(v)}}


def byte(v: int) -> dict:
    if not 0 <= v < 256:
        raise ValueError(f"byte out of range: {v}")
    return {"byte": {"value": v}}


def seq_bytes(data: bytes) -> dict:
    return {"sequence": {"values": [byte(b) for b in data]}}


def parse_record(value: dict) -> dict:
    """Decode an MNCS record value into {field: python-value}."""
    rec = value["record"]
    out: dict = {}
    for name, item in rec["fields"]:
        if "integer" in item:
            out[name] = item["integer"]["value"]
        elif "boolean" in item:
            out[name] = item["boolean"]["value"]
        elif "byte" in item:
            out[name] = item["byte"]["value"]
        else:
            raise BridgeError(f"unsupported record field type for {name}: {item}")
    return out


@dataclass
class BridgeStats:
    calls: int = 0
    subprocesses: int = 0
    compile_subprocesses: int = 0
    batches: int = 0
    failures: int = 0
    max_in_flight: int = 0


_EMBED_LIB_LOCK = threading.Lock()
_EMBED_LIBS: dict[str, Any] = {}
_ARTIFACT_MEM_LOCK = threading.Lock()
_ARTIFACT_MEM_CACHE: dict[str, bytes] = {}
_LIVE_BRIDGES: list[weakref.ref] = []


def _load_embed_library(path: str) -> Any:
    with _EMBED_LIB_LOCK:
        cached = _EMBED_LIBS.get(path)
        if cached is not None:
            return cached
        try:
            lib = ctypes.CDLL(path)
        except OSError as exc:
            raise BridgeError(f"cannot load MNCS embed library {path!r}: {exc}") from exc
        lib.mncs_session_open.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        lib.mncs_session_open.restype = ctypes.c_void_p
        lib.mncs_session_call_batch.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
        lib.mncs_session_call_batch.restype = ctypes.c_void_p
        lib.mncs_session_close.argtypes = [ctypes.c_void_p]
        lib.mncs_session_close.restype = None
        lib.mncs_response_text.argtypes = [ctypes.c_void_p]
        lib.mncs_response_text.restype = ctypes.c_char_p
        lib.mncs_response_free.argtypes = [ctypes.c_void_p]
        lib.mncs_response_free.restype = None
        lib.mncs_last_error.argtypes = []
        lib.mncs_last_error.restype = ctypes.c_char_p
        _EMBED_LIBS[path] = lib
        return lib


def _artifact_cache_root() -> Path:
    configured = os.environ.get("MNCS_INDEX_ARTIFACT_CACHE")
    if configured:
        return Path(configured).expanduser().resolve()
    xdg = os.environ.get("XDG_CACHE_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".cache"
    return base / "mncs-index" / "artifacts"


def _cleanup_all_bridges() -> None:
    for ref in list(_LIVE_BRIDGES):
        bridge = ref()
        if bridge is not None:
            try:
                bridge.close()
            except Exception:
                pass


atexit.register(_cleanup_all_bridges)


class Bridge:
    """MNCS kernel execution driver: retained in-process `libmncs_embed.so` by default,
    with optional CLI fallback (`mode="cli"` or `MNCS_INDEX_BRIDGE=cli`)."""

    def __init__(
        self,
        binary: str | None = None,
        src_dir: str | None = None,
        library_dir: str | None = None,
        step_budget: int = 100000,
        timeout_s: float = 60.0,
        mode: str | None = None,
        embed_lib: str | None = None,
    ):
        self.binary = binary or default_binary()
        if src_dir is None:
            here = os.path.dirname(os.path.abspath(__file__))
            src_dir = os.path.normpath(os.path.join(here, "..", "..", "src"))
        self.src_dir = src_dir
        self.library_dir = library_dir if library_dir is not None else _default_library_dir(self.src_dir)
        self.step_budget = step_budget
        self.timeout_s = timeout_s
        self.stats = BridgeStats()
        self._lock = threading.Lock()
        self._in_flight = 0

        requested_mode = (mode or os.environ.get("MNCS_INDEX_BRIDGE") or "embed").strip().lower()
        resolved_embed = embed_lib or default_embed_lib()
        if requested_mode == "cli" or resolved_embed is None:
            self.mode = "cli"
            self.embed_lib_path: str | None = None
            self._embed_lib = None
        else:
            self.mode = "embed"
            self.embed_lib_path = resolved_embed
            self._embed_lib = _load_embed_library(resolved_embed)

        self._tls = threading.local()
        self._handles_lock = threading.Lock()
        self._handles: list[int] = []
        self._closed = False
        _LIVE_BRIDGES.append(weakref.ref(self))

    def close(self) -> None:
        with self._handles_lock:
            if self._closed:
                return
            self._closed = True
            handles = list(self._handles)
            self._handles.clear()
        if self._embed_lib is not None:
            for handle in handles:
                try:
                    self._embed_lib.mncs_session_close(handle)
                except Exception:
                    pass

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def _track_enter(self, count: int = 1) -> None:
        with self._lock:
            self._in_flight += 1
            self.stats.calls += count
            self.stats.max_in_flight = max(self.stats.max_in_flight, self._in_flight)

    def _track_exit(self, failed: bool) -> None:
        with self._lock:
            self._in_flight -= 1
            if failed:
                self.stats.failures += 1

    def _verify_binary_usable(self) -> tuple[str, int, int]:
        """Verify configured `mncs` binary exists and return stat stamp (path, size, mtime_ns).
        Preserves fail-closed behavior when a broken `binary=` is passed explicitly."""
        resolved = self.binary
        if not os.path.isabs(resolved) and os.sep not in resolved:
            import shutil

            found = shutil.which(resolved)
            if not found:
                raise BridgeError(f"cannot run mncs binary {self.binary!r}: not found in PATH")
            resolved = found
        if not (os.path.isfile(resolved) and os.access(resolved, os.X_OK)):
            raise BridgeError(f"cannot run mncs binary {self.binary!r}: not executable")
        st = os.stat(resolved)
        return os.path.realpath(resolved), st.st_size, st.st_mtime_ns

    def _artifact_bytes(self, src: str) -> bytes:
        src_path = os.path.join(self.src_dir, src)
        try:
            src_bytes = Path(src_path).read_bytes()
        except OSError as exc:
            raise BridgeError(f"cannot read MNCS source {src_path!r}: {exc}") from exc
        bin_path, bin_size, bin_mtime_ns = self._verify_binary_usable()
        key_material = json.dumps(
            {
                "schema": ARTIFACT_CACHE_SCHEMA,
                "src": src,
                "src_sha256": hashlib.sha256(src_bytes).hexdigest(),
                "bin": bin_path,
                "bin_size": bin_size,
                "bin_mtime_ns": bin_mtime_ns,
                "library_dir": self.library_dir or "",
                "target": EMBED_TARGET,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        key = hashlib.sha256(key_material).hexdigest()

        with _ARTIFACT_MEM_LOCK:
            mem = _ARTIFACT_MEM_CACHE.get(key)
            if mem is not None:
                return mem

        cache_entry = _artifact_cache_root() / key
        artifact_file = cache_entry / "backend.json"
        manifest_file = cache_entry / "manifest.json"
        try:
            if artifact_file.is_file() and manifest_file.is_file():
                manifest = json.loads(manifest_file.read_text())
                data = artifact_file.read_bytes()
                if (
                    manifest.get("schema") == ARTIFACT_CACHE_SCHEMA
                    and manifest.get("key") == key
                    and manifest.get("artifact_sha256") == hashlib.sha256(data).hexdigest()
                ):
                    with _ARTIFACT_MEM_LOCK:
                        _ARTIFACT_MEM_CACHE[key] = data
                    return data
        except (OSError, ValueError, TypeError):
            pass

        with _ARTIFACT_MEM_LOCK:
            mem = _ARTIFACT_MEM_CACHE.get(key)
            if mem is not None:
                return mem
            env = dict(os.environ)
            if self.library_dir is not None:
                env["MNCS_LIBRARY_PATH"] = self.library_dir
            with tempfile.TemporaryDirectory(prefix="mncs-index-compile-") as outdir:
                cmd = [
                    bin_path,
                    "compile",
                    src_path,
                    "--emit",
                    "backend",
                    "--output-dir",
                    outdir,
                    "--target",
                    EMBED_TARGET,
                ]
                with self._lock:
                    self.stats.compile_subprocesses += 1
                try:
                    proc = subprocess.run(
                        cmd,
                        capture_output=True,
                        check=False,
                        env=env,
                        timeout=self.timeout_s,
                    )
                except subprocess.TimeoutExpired as exc:
                    raise BridgeError(f"mncs compile timed out for {src}") from exc
                except OSError as exc:
                    raise BridgeError(f"cannot run mncs binary {self.binary!r}: {exc}") from exc
                out_art = Path(outdir) / "backend.json"
                if proc.returncode != 0 or not out_art.is_file():
                    detail = (proc.stderr or proc.stdout).decode("utf-8", errors="replace")[:500]
                    raise BridgeError(
                        f"mncs compile failed rc={proc.returncode} for {src}: {detail}"
                    )
                data = out_art.read_bytes()

            _ARTIFACT_MEM_CACHE[key] = data
            try:
                cache_entry.parent.mkdir(parents=True, exist_ok=True)
                tmp_dir = cache_entry.parent / f".tmp-{os.getpid()}-{secrets.token_hex(8)}"
                tmp_dir.mkdir(mode=0o700, exist_ok=True)
                (tmp_dir / "backend.json").write_bytes(data)
                (tmp_dir / "manifest.json").write_text(
                    json.dumps(
                        {
                            "schema": ARTIFACT_CACHE_SCHEMA,
                            "key": key,
                            "src": src,
                            "artifact_sha256": hashlib.sha256(data).hexdigest(),
                        },
                        sort_keys=True,
                    )
                )
                try:
                    os.replace(tmp_dir, cache_entry)
                except OSError:
                    import shutil

                    if not cache_entry.exists():
                        shutil.move(str(tmp_dir), str(cache_entry))
                    else:
                        shutil.rmtree(tmp_dir, ignore_errors=True)
            except OSError:
                pass
            return data

    def _session_for(self, src: str) -> int:
        if self._closed:
            raise BridgeError("Bridge session is closed")
        sessions: dict[str, int] | None = getattr(self._tls, "sessions", None)
        if sessions is None:
            sessions = {}
            self._tls.sessions = sessions
        handle = sessions.get(src)
        if handle is not None:
            return handle
        artifact = self._artifact_bytes(src)
        handle = self._embed_lib.mncs_session_open(artifact, len(artifact))
        if not handle:
            raw = self._embed_lib.mncs_last_error()
            detail = raw.decode("utf-8", errors="replace") if raw else "unknown session-open failure"
            raise BridgeError(f"mncs_session_open failed for {src}: {detail}")
        with self._handles_lock:
            if self._closed:
                self._embed_lib.mncs_session_close(handle)
                raise BridgeError("Bridge session is closed")
            self._handles.append(handle)
        sessions[src] = handle
        return handle

    def call_batch(self, src: str, calls: list[dict[str, Any]]) -> list[list]:
        """Execute a batch of pure MNCS kernel calls against `src` in a single ABI crossing."""
        if not calls:
            return []
        if self.mode != "embed":
            return [
                self.call(src, c["module"], c["function"], c.get("args", []))
                for c in calls
            ]
        results: list[list] = []
        for offset in range(0, len(calls), EMBED_CALL_BATCH_MAX):
            chunk = calls[offset : offset + EMBED_CALL_BATCH_MAX]
            self._track_enter(len(chunk))
            failed = True
            try:
                handle = self._session_for(src)
                payload = [
                    {
                        "module": c["module"],
                        "function": c["function"],
                        "args": c.get("args", []),
                        "grants": [],
                        "step_budget": c.get("step_budget", self.step_budget),
                    }
                    for c in chunk
                ]
                encoded = json.dumps(payload, separators=(",", ":")).encode()
                with self._lock:
                    self.stats.batches += 1
                response = self._embed_lib.mncs_session_call_batch(handle, encoded)
                if not response:
                    raw = self._embed_lib.mncs_last_error()
                    detail = raw.decode("utf-8", errors="replace") if raw else "unknown call failure"
                    # Missing/unknown function or invalid call shape surfaces as MNCSError
                    if "unknown" in detail.lower() or "not found" in detail.lower() or "callable" in detail.lower():
                        first = chunk[0]
                        raise MNCSError(first["module"], first["function"], "invalid_request", detail)
                    raise BridgeError(f"mncs_session_call_batch failed for {src}: {detail}")
                try:
                    raw_text = self._embed_lib.mncs_response_text(response)
                    decoded = json.loads(raw_text.decode())
                finally:
                    self._embed_lib.mncs_response_free(response)
                if not isinstance(decoded, list) or len(decoded) != len(chunk):
                    raise BridgeError(f"mncs_session_call_batch returned malformed envelope for {src}")
                for req, item in zip(chunk, decoded):
                    status = item.get("status")
                    if status != "returned":
                        detail = json.dumps(item.get("failure") or item.get("failure_reason") or item)
                        raise MNCSError(req["module"], req["function"], str(status), detail)
                    results.append(item.get("returned", []))
                failed = False
            finally:
                self._track_exit(failed)
        return results

    def call(self, src: str, module: str, function: str, args: list) -> list:
        """Invoke one MNCS kernel function; return the decoded `returned` list."""
        if self.mode == "embed":
            return self.call_batch(
                src,
                [
                    {
                        "module": module,
                        "function": function,
                        "args": args,
                        "step_budget": self.step_budget,
                    }
                ],
            )[0]
        request = {
            "schema_version": "0.1",
            "target": {"module": module, "function": function},
            "arguments": args,
            "step_budget": self.step_budget,
        }
        self._track_enter(1)
        failed = True
        try:
            with tempfile.NamedTemporaryFile(
                "w", suffix=".json", delete=True
            ) as req_file:
                json.dump(request, req_file)
                req_file.flush()
                environment = dict(os.environ)
                if self.library_dir is not None:
                    environment["MNCS_LIBRARY_PATH"] = self.library_dir
                with self._lock:
                    self.stats.subprocesses += 1
                try:
                    proc = subprocess.run(
                        [
                            self.binary,
                            "execute",
                            os.path.join(self.src_dir, src),
                            req_file.name,
                        ],
                        capture_output=True,
                        check=False,
                        text=True,
                        env=environment,
                        timeout=self.timeout_s,
                    )
                except subprocess.TimeoutExpired as exc:
                    raise BridgeError(
                        f"mncs execute timed out: {module}::{function}"
                    ) from exc
                except OSError as exc:
                    raise BridgeError(
                        f"cannot run mncs binary {self.binary!r}: {exc}"
                    ) from exc
            try:
                result = json.loads(proc.stdout)
            except json.JSONDecodeError as exc:
                raise BridgeError(
                    f"mncs execute failed rc={proc.returncode} for "
                    f"{module}::{function}: {proc.stderr[:500]}"
                ) from exc
            status = result.get("status")
            if status != "returned":
                raise MNCSError(
                    module, function, str(status), json.dumps(result.get("failure"))
                )
            failed = False
            return result.get("returned", [])
        finally:
            self._track_exit(failed)

    def call_u64(self, src: str, module: str, function: str, args: list) -> int:
        returned = self.call(src, module, function, args)
        return int(returned[0]["integer"]["value"])

    def call_bool(self, src: str, module: str, function: str, args: list) -> bool:
        returned = self.call(src, module, function, args)
        return bool(returned[0]["boolean"]["value"])

    def call_record(self, src: str, module: str, function: str, args: list) -> dict:
        returned = self.call(src, module, function, args)
        return parse_record(returned[0])
