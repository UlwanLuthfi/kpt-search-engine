import atexit
import hashlib
import multiprocessing
import os
import re
import threading
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pymupdf

SUPPORTED_EXTENSIONS = {".txt", ".pdf"}
MAX_SNIPPETS_PER_FILE = 3
MAX_SNIPPET_LEN = 180


def discover_files(doc_dir: Path) -> list[Path]:
    """Return sorted supported files inside the document directory."""
    if not doc_dir.exists():
        return []
    files = [
        path
        for path in doc_dir.iterdir()
        if path.is_file() and path.suffix.lower() in SUPPORTED_EXTENSIONS
    ]
    return sorted(files, key=lambda p: p.name.lower())


def compute_dataset_fingerprint(files: list[Path]) -> str:
    """Compute a fast SHA-256 fingerprint from file names, sizes, and mtimes."""
    hasher = hashlib.sha256()
    for path in files:
        stat = path.stat()
        hasher.update(f"{path.name}|{stat.st_size}|{int(stat.st_mtime)}\n".encode("utf-8"))
    return hasher.hexdigest()[:16]


def _extract_lines(file_path: Path) -> list[str]:
    if file_path.suffix.lower() == ".pdf":
        lines: list[str] = []
        with pymupdf.open(file_path) as doc:
            for page in doc:
                lines.extend(page.get_text("text").splitlines())
        return lines
    return file_path.read_text(encoding="utf-8", errors="replace").splitlines()


def _warmup_worker(_: int) -> int:
    """Ensure a worker process starts and imports this module before timing scans."""
    time.sleep(0.05)
    return os.getpid()


def map_scan_file(task: tuple[str, str, bool, bool]) -> dict[str, Any]:
    """Top-level Map function executed per file in a worker process or thread."""
    file_path_str, query, case_sensitive, whole_word = task
    path = Path(file_path_str)
    started = time.perf_counter()

    try:
        escaped = re.escape(query)
        pattern_str = rf"(?<!\w){escaped}(?!\w)" if whole_word else escaped
        flags = 0 if case_sensitive else re.IGNORECASE
        pattern = re.compile(pattern_str, flags)

        lines = _extract_lines(path)
        count = 0
        snippets: list[str] = []

        for line_no, line in enumerate(lines, start=1):
            matches = pattern.findall(line)
            if matches:
                count += len(matches)
                if len(snippets) < MAX_SNIPPETS_PER_FILE:
                    trimmed = " ".join(line.split())[:MAX_SNIPPET_LEN]
                    snippets.append(f"L{line_no}: {trimmed}")

        size_kb = round(path.stat().st_size / 1024, 2)
        return {
            "file": path.name,
            "extension": path.suffix.lower(),
            "size_kb": size_kb,
            "count": count,
            "snippets": snippets,
            "pid": os.getpid(),
            "tid": threading.get_ident(),
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
            "error": None,
        }
    except Exception as exc:
        return {
            "file": path.name,
            "extension": path.suffix.lower(),
            "size_kb": 0.0,
            "count": 0,
            "snippets": [],
            "pid": os.getpid(),
            "tid": threading.get_ident(),
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
            "error": f"{type(exc).__name__}: {exc}",
        }


def reduce_results(mapped: list[dict[str, Any]]) -> dict[str, Any]:
    """Reduce phase: filter matches, aggregate counts, and sort descending."""
    matched = [row for row in mapped if row["count"] > 0]
    matched.sort(key=lambda row: (-row["count"], row["file"].lower()))
    errors = [row for row in mapped if row["error"] is not None]

    return {
        "results": matched,
        "total_hits": sum(row["count"] for row in matched),
        "files_scanned": len(mapped),
        "files_matched": len(matched),
        "errors": errors,
        "unique_pids": sorted({row["pid"] for row in mapped}),
        "unique_tids": sorted({row["tid"] for row in mapped}),
    }


class ProcessPoolManager:
    """Thread-safe holder for a single persistent ProcessPoolExecutor."""

    def __init__(self, method: str = "spawn") -> None:
        self._method = method
        self._lock = threading.Lock()
        self._executor: ProcessPoolExecutor | None = None
        self._workers = 0
        atexit.register(self.shutdown)

    def _shutdown_unlocked(self) -> None:
        if self._executor is not None:
            self._executor.shutdown(wait=True, cancel_futures=True)
            self._executor = None
            self._workers = 0

    def shutdown(self) -> None:
        with self._lock:
            self._shutdown_unlocked()

    def get_info(self) -> dict[str, Any]:
        with self._lock:
            return {
                "active": self._executor is not None,
                "workers": self._workers,
                "method": self._method,
            }

    def execute_map(
        self,
        tasks: list[tuple[str, str, bool, bool]],
        workers: int,
        chunksize: int,
    ) -> tuple[list[dict[str, Any]], float, float, str]:
        """Run tasks on a persistent pool; recreate only when worker count changes."""
        with self._lock:
            pool_init_ms = 0.0
            pool_state = "warm_reused"

            if self._executor is None or self._workers != workers:
                self._shutdown_unlocked()
                init_started = time.perf_counter()
                ctx = multiprocessing.get_context(self._method)
                executor = ProcessPoolExecutor(max_workers=workers, mp_context=ctx)
                try:
                    warmup_futures = [
                        executor.submit(_warmup_worker, i) for i in range(workers)
                    ]
                    for future in warmup_futures:
                        future.result()
                except Exception:
                    executor.shutdown(wait=True, cancel_futures=True)
                    raise
                self._executor = executor
                self._workers = workers
                pool_init_ms = round((time.perf_counter() - init_started) * 1000, 2)
                pool_state = "warm_created"

            scan_started = time.perf_counter()
            try:
                mapped = list(
                    self._executor.map(map_scan_file, tasks, chunksize=chunksize)
                )
            except Exception:
                # Reset pool after fatal worker errors such as BrokenProcessPool.
                self._shutdown_unlocked()
                raise
            scan_ms = round((time.perf_counter() - scan_started) * 1000, 2)
            return mapped, scan_ms, pool_init_ms, pool_state


_DEFAULT_POOL_MANAGER = ProcessPoolManager(method="spawn")


def run_search(
    files: list[Path],
    query: str,
    mode: str = "process",
    workers: int = 4,
    chunksize: int = 4,
    case_sensitive: bool = False,
    whole_word: bool = False,
    reuse_pool: bool = True,
    pool_manager: ProcessPoolManager | None = None,
) -> dict[str, Any]:
    """Run MapReduce keyword search in serial, thread, or process mode."""
    cleaned_query = query.strip()
    if not cleaned_query:
        raise ValueError("Search query must not be empty.")

    if not files:
        empty = reduce_results([])
        empty.update(
            {
                "query": cleaned_query,
                "mode": mode,
                "workers": 0,
                "chunksize": chunksize,
                "elapsed_ms": 0.0,
                "elapsed_sec": 0.0,
                "pool_init_ms": 0.0,
                "pool_state": "n/a",
            }
        )
        return empty

    effective_workers = max(1, min(int(workers), len(files)))
    effective_chunksize = max(1, int(chunksize))
    tasks = [(str(f), cleaned_query, case_sensitive, whole_word) for f in files]

    pool_init_ms = 0.0
    pool_state = "n/a"

    if mode == "serial":
        started = time.perf_counter()
        mapped = [map_scan_file(task) for task in tasks]
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        effective_workers = 1
    elif mode == "thread":
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=effective_workers) as executor:
            mapped = list(executor.map(map_scan_file, tasks))
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    elif mode == "process":
        if reuse_pool:
            manager = pool_manager or _DEFAULT_POOL_MANAGER
            mapped, elapsed_ms, pool_init_ms, pool_state = manager.execute_map(
                tasks=tasks,
                workers=effective_workers,
                chunksize=effective_chunksize,
            )
        else:
            started = time.perf_counter()
            mp_context = multiprocessing.get_context("spawn")
            with ProcessPoolExecutor(
                max_workers=effective_workers, mp_context=mp_context
            ) as executor:
                mapped = list(
                    executor.map(map_scan_file, tasks, chunksize=effective_chunksize)
                )
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            pool_state = "cold"
    else:
        raise ValueError(f"Unsupported execution mode: {mode}")

    reduced = reduce_results(mapped)
    reduced.update(
        {
            "query": cleaned_query,
            "mode": mode,
            "workers": effective_workers,
            "chunksize": effective_chunksize if mode == "process" else 1,
            "elapsed_ms": elapsed_ms,
            "elapsed_sec": round(elapsed_ms / 1000, 4),
            "pool_init_ms": pool_init_ms,
            "pool_state": pool_state,
        }
    )
    return reduced


def _write_single_file(payload: tuple[str, bytes, Path]) -> str:
    filename, raw_bytes, target_dir = payload
    safe_name = Path(filename).name
    ext = Path(safe_name).suffix.lower()
    if ext not in SUPPORTED_EXTENSIONS:
        raise ValueError(f"Unsupported extension for {safe_name}")
    dest = target_dir / safe_name
    dest.write_bytes(raw_bytes)
    return safe_name


def save_uploaded_files_parallel(
    uploads: list[tuple[str, bytes]], target_dir: Path, max_workers: int = 4
) -> tuple[list[str], list[str]]:
    """Persist uploaded files concurrently using a thread pool (I/O-bound)."""
    target_dir.mkdir(parents=True, exist_ok=True)
    saved: list[str] = []
    failed: list[str] = []

    with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(uploads)))) as executor:
        futures = {
            executor.submit(_write_single_file, (name, data, target_dir)): name
            for name, data in uploads
        }
        for future in futures:
            try:
                saved.append(future.result())
            except Exception as exc:
                failed.append(f"{futures[future]}: {exc}")

    return sorted(saved), failed
