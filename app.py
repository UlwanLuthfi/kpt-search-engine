import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pandas as pd
import plotly.express as px
import streamlit as st

from cache_service import SearchCacheService
from search_core import (
    ProcessPoolManager,
    compute_dataset_fingerprint,
    discover_files,
    run_search,
    save_uploaded_files_parallel,
)

DOCUMENTS_DIR = Path(os.getenv("DOCUMENTS_DIR", "documents"))
CPU_COUNT = os.cpu_count() or 4
SAFE_MAX_WORKERS = min(6, CPU_COUNT)

st.set_page_config(
    page_title="Parallel Document Search Engine (KPT Group 15)",
    layout="wide",
)


@st.cache_resource
def get_cache_service() -> SearchCacheService:
    return SearchCacheService()


@st.cache_resource
def get_pool_manager() -> ProcessPoolManager:
    return ProcessPoolManager(method="spawn")


def _render_search_tab(
    files: list[Path],
    fingerprint: str,
    cache: SearchCacheService,
    pool_manager: ProcessPoolManager,
) -> None:
    st.subheader("Parallel Keyword Search (MapReduce)")

    with st.form("search_form"):
        col_q, col_mode, col_w = st.columns([3, 1.3, 1])
        with col_q:
            query = st.text_input("Keyword", value="mapreduce")
        with col_mode:
            mode = st.selectbox("Execution mode", ["process", "thread", "serial"], index=0)
        with col_w:
            workers = st.slider(
                "Workers",
                min_value=1,
                max_value=SAFE_MAX_WORKERS,
                value=min(4, SAFE_MAX_WORKERS),
            )

        col_c1, col_c2, col_c3, col_chunk = st.columns([1.2, 1.2, 1.2, 1.2])
        with col_c1:
            whole_word = st.checkbox("Whole word", value=True)
        with col_c2:
            case_sensitive = st.checkbox("Case sensitive", value=False)
        with col_c3:
            use_cache = st.checkbox("Use Redis cache", value=True)
        with col_chunk:
            chunksize = st.selectbox("Chunksize (process)", [1, 2, 4, 8], index=2)

        submitted = st.form_submit_button("Search Documents")

    if not submitted:
        return

    if not files:
        st.warning("Document folder is empty. Generate or upload files in the Dataset & System tab.")
        return

    if not query.strip():
        st.error("Keyword must not be empty.")
        return

    def _compute() -> dict[str, Any]:
        return run_search(
            files=files,
            query=query,
            mode=mode,
            workers=workers,
            chunksize=chunksize,
            case_sensitive=case_sensitive,
            whole_word=whole_word,
            reuse_pool=True,
            pool_manager=pool_manager,
        )

    with st.spinner("Scanning documents..."):
        if use_cache:
            cache_key = cache.build_key(
                f"{query}|{mode}|{workers}|{chunksize}",
                case_sensitive,
                whole_word,
                fingerprint,
            )
            payload, cache_meta = cache.execute_with_cache_and_lock(cache_key, _compute)
        else:
            payload = _compute()
            cache_meta = {
                "cache_status": "DISABLED",
                "lock_role": "none",
                "computed": True,
                "wall_ms": payload["elapsed_ms"],
            }

    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("Total Hits", payload["total_hits"])
    m2.metric("Files Matched", f"{payload['files_matched']} / {payload['files_scanned']}")
    m3.metric("Wall Time (ms)", f"{cache_meta['wall_ms']:.2f}")
    m4.metric("Unique PIDs", len(payload["unique_pids"]))
    m5.metric("Cache Status", cache_meta["cache_status"])

    st.caption(
        f"Mode: {payload['mode']} | Workers: {payload['workers']} | "
        f"Chunksize: {payload['chunksize']} | Scan compute time: {payload['elapsed_ms']:.2f} ms | "
        f"Pool: {payload['pool_state']} (init: {payload['pool_init_ms']:.2f} ms) | "
        f"Worker PIDs: {payload['unique_pids']}"
    )

    if cache_meta["cache_status"] == "BYPASS_REDIS_DOWN":
        st.warning("Redis is unavailable. Query executed directly via worker pool fallback.")

    results = payload["results"]
    if results:
        df = pd.DataFrame(
            [
                {
                    "File": r["file"],
                    "Ext": r["extension"],
                    "Size (KB)": r["size_kb"],
                    "Hits": r["count"],
                    "PID": r["pid"],
                    "Scan (ms)": r["elapsed_ms"],
                    "Top Snippet": r["snippets"][0] if r["snippets"] else "",
                }
                for r in results
            ]
        )
        st.dataframe(df, hide_index=True)

        csv_bytes = df.to_csv(index=False).encode("utf-8")
        st.download_button(
            "Download Search Results (CSV)",
            data=csv_bytes,
            file_name="search_results.csv",
            mime="text/csv",
        )

        st.markdown("**Top Matched File Snippets**")
        for row in results[:10]:
            with st.expander(f"{row['file']} ({row['count']} hits, PID {row['pid']})"):
                for snippet in row["snippets"]:
                    st.code(snippet, language=None)
    else:
        st.info("No matching documents found.")

    if payload["errors"]:
        with st.expander(f"Skipped/Corrupted Files ({len(payload['errors'])})"):
            err_df = pd.DataFrame(
                [
                    {"File": e["file"], "PID": e["pid"], "Error": e["error"]}
                    for e in payload["errors"]
                ]
            )
            st.dataframe(err_df, hide_index=True)


def _render_benchmark_tab(files: list[Path], pool_manager: ProcessPoolManager) -> None:
    st.subheader("Benchmark: Serial vs ThreadPool vs ProcessPool")
    st.caption(
        "Runs the same query without Redis cache to measure real execution time, "
        "speedup (T_serial / T_parallel), efficiency, and GIL impact."
    )

    col_q, col_ext, col_w = st.columns([2.2, 1.3, 1.5])
    with col_q:
        bench_query = st.text_input("Benchmark keyword", value="distributed")
    with col_ext:
        subset_filter = st.selectbox("Corpus filter", ["All (.txt + .pdf)", "PDF only", "TXT only"])
    with col_w:
        worker_options = [w for w in [2, 3, 4, 6] if w <= SAFE_MAX_WORKERS]
        selected_workers = st.multiselect(
            "Worker counts",
            options=worker_options,
            default=[w for w in [2, 4] if w in worker_options] or [min(2, SAFE_MAX_WORKERS)],
        )

    bench_chunk = st.selectbox("ProcessPool chunksize", [1, 2, 4, 8], index=2, key="bench_chunk")
    run_chunk_sweep = st.checkbox("Also sweep chunksize (1, 4, 8) using max selected workers")
    compare_cold = st.checkbox("Also include cold-start ProcessPool runs (spawn overhead)")

    if not st.button("Run Benchmark"):
        return

    if subset_filter == "PDF only":
        target_files = [f for f in files if f.suffix.lower() == ".pdf"]
    elif subset_filter == "TXT only":
        target_files = [f for f in files if f.suffix.lower() == ".txt"]
    else:
        target_files = list(files)

    if not target_files:
        st.warning("No matching files for the selected filter.")
        return

    if not bench_query.strip():
        st.error("Benchmark keyword must not be empty.")
        return

    configs: list[tuple[str, str, int, bool]] = [("serial", "serial", 1, True)]
    for w in sorted(selected_workers):
        configs.append(("thread", "thread", w, True))
    for w in sorted(selected_workers):
        configs.append(("process", "process", w, True))
    if compare_cold:
        for w in sorted(selected_workers):
            configs.append(("process_cold", "process", w, False))

    rows: list[dict[str, Any]] = []
    progress = st.progress(0.0)
    baseline_sec: float | None = None

    for idx, (label_group, mode, w, reuse_pool) in enumerate(configs, start=1):
        res = run_search(
            files=target_files,
            query=bench_query,
            mode=mode,
            workers=w,
            chunksize=bench_chunk,
            whole_word=True,
            reuse_pool=reuse_pool,
            pool_manager=pool_manager,
        )
        elapsed_sec = max(res["elapsed_sec"], 0.0001)
        if mode == "serial":
            baseline_sec = elapsed_sec
        speedup = round((baseline_sec or elapsed_sec) / elapsed_sec, 2)
        efficiency = round((speedup / w) * 100, 1)

        if label_group == "process":
            bar_label = f"process warm ({w}w)"
        elif label_group == "process_cold":
            bar_label = f"process cold ({w}w)"
        else:
            bar_label = f"{label_group} ({w}w)"

        rows.append(
            {
                "Label": bar_label,
                "Mode": label_group,
                "Workers": w,
                "Chunksize": res["chunksize"],
                "Pool State": res["pool_state"],
                "Pool Init (ms)": res["pool_init_ms"],
                "Time (s)": elapsed_sec,
                "Speedup (x)": speedup,
                "Efficiency (%)": efficiency,
                "Unique PIDs": len(res["unique_pids"]),
                "Unique TIDs": len(res["unique_tids"]),
                "Hits": res["total_hits"],
            }
        )
        progress.progress(idx / len(configs))

    bench_df = pd.DataFrame(rows)
    st.dataframe(bench_df, hide_index=True)

    c1, c2 = st.columns(2)
    with c1:
        fig_time = px.bar(
            bench_df,
            x="Label",
            y="Time (s)",
            color="Mode",
            title=f"Execution Time on {len(target_files)} files (Lower is Better)",
            text_auto=".3f",
        )
        st.plotly_chart(fig_time)

    with c2:
        fig_speed = px.bar(
            bench_df,
            x="Label",
            y="Speedup (x)",
            color="Mode",
            title="Speedup Relative to Serial (Higher is Better)",
            text_auto=".2f",
        )
        st.plotly_chart(fig_speed)

    st.download_button(
        "Download Benchmark CSV",
        data=bench_df.to_csv(index=False).encode("utf-8"),
        file_name="kpt_benchmark_results.csv",
        mime="text/csv",
    )

    if run_chunk_sweep and selected_workers:
        sweep_w = max(selected_workers)
        sweep_rows = []
        for cs in [1, 4, 8]:
            res = run_search(
                files=target_files,
                query=bench_query,
                mode="process",
                workers=sweep_w,
                chunksize=cs,
                whole_word=True,
                reuse_pool=True,
                pool_manager=pool_manager,
            )
            sweep_rows.append(
                {
                    "Chunksize": cs,
                    "Workers": sweep_w,
                    "Time (s)": res["elapsed_sec"],
                    "Unique PIDs": len(res["unique_pids"]),
                }
            )
        st.markdown(f"**Chunksize Sweep (ProcessPool, {sweep_w} workers)**")
        st.dataframe(pd.DataFrame(sweep_rows), hide_index=True)


def _render_stampede_tab(
    files: list[Path],
    fingerprint: str,
    cache: SearchCacheService,
    pool_manager: ProcessPoolManager,
) -> None:
    st.subheader("Distributed Lock & Anti-Cache-Stampede Demo")
    st.caption(
        "Fires 4 simultaneous identical queries after clearing the key. Only 1 leader "
        "runs MapReduce; 3 followers wait on Redis lock and reuse the cached result."
    )

    status = cache.get_status()
    if not status["connected"]:
        st.warning("Redis is offline. Start the Redis container to run the distributed lock simulation.")
        return

    sim_query = st.text_input("Simulation keyword", value="fault-tolerance")
    sim_workers = st.slider("Leader ProcessPool workers", 1, min(4, SAFE_MAX_WORKERS), 2)

    if not st.button("Simulate 4 Concurrent Identical Queries"):
        return

    if not files:
        st.warning("Document folder is empty.")
        return

    cache_key = cache.build_key(
        f"stampede|{sim_query}|process|{sim_workers}|4",
        False,
        True,
        fingerprint,
    )
    cache.client.delete(cache_key)

    def _caller(caller_id: int) -> dict[str, Any]:
        def _compute() -> dict[str, Any]:
            return run_search(
                files=files,
                query=sim_query,
                mode="process",
                workers=sim_workers,
                chunksize=4,
                whole_word=True,
                reuse_pool=True,
                pool_manager=pool_manager,
            )

        payload, meta = cache.execute_with_cache_and_lock(cache_key, _compute)
        return {
            "Request": f"Client-{caller_id}",
            "Cache Status": meta["cache_status"],
            "Lock Role": meta["lock_role"],
            "Computed Scan?": meta["computed"],
            "Wall Time (ms)": meta["wall_ms"],
            "Hits": payload["total_hits"],
        }

    with ThreadPoolExecutor(max_workers=4) as executor:
        results = list(executor.map(_caller, [1, 2, 3, 4]))

    res_df = pd.DataFrame(results)
    compute_count = int(res_df["Computed Scan?"].sum())
    st.metric("Actual MapReduce Executions", f"{compute_count} / 4 requests")
    st.dataframe(res_df, hide_index=True)


def _render_dataset_tab(
    files: list[Path],
    fingerprint: str,
    cache: SearchCacheService,
    pool_manager: ProcessPoolManager,
) -> None:
    st.subheader("Dataset & System Health")

    txt_files = [f for f in files if f.suffix.lower() == ".txt"]
    pdf_files = [f for f in files if f.suffix.lower() == ".pdf"]
    total_mb = round(sum(f.stat().st_size for f in files) / (1024 * 1024), 2)

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("TXT Files", len(txt_files))
    c2.metric("PDF Files", len(pdf_files))
    c3.metric("Total Size (MB)", total_mb)
    c4.metric("CPU Logical Cores", CPU_COUNT)
    st.caption(f"Documents directory: {DOCUMENTS_DIR.resolve()} | Fingerprint: {fingerprint}")

    st.markdown("**Redis Status**")
    status = cache.get_status()
    if status["connected"]:
        st.success(
            f"Connected | Cached search keys: {status['key_count']} | "
            f"Used memory: {status['used_memory_human']}"
        )
        if st.button("Clear Search Cache"):
            deleted = cache.clear_cache()
            st.info(f"Cleared {deleted} cached entries.")
    else:
        st.error(f"Disconnected ({status['error']}). Search falls back to direct worker pool.")

    st.markdown("**Persistent Worker Pool Status**")
    pool_info = pool_manager.get_info()
    if pool_info["active"]:
        st.info(
            f"Active | Workers: {pool_info['workers']} | Start method: {pool_info['method']}"
        )
        if st.button("Release Worker Pool"):
            pool_manager.shutdown()
            st.success("Worker pool released.")
            st.rerun()
    else:
        st.caption(f"Idle (no spawned workers yet) | Start method: {pool_info['method']}")

    st.markdown("**Parallel File Upload (ThreadPoolExecutor, I/O-bound)**")
    uploads = st.file_uploader(
        "Upload .txt or .pdf documents",
        type=["txt", "pdf"],
        accept_multiple_files=True,
    )
    if uploads and st.button("Save Uploaded Files in Parallel"):
        payloads = [(f.name, f.getvalue()) for f in uploads]
        saved, failed = save_uploaded_files_parallel(payloads, DOCUMENTS_DIR, max_workers=4)
        if saved:
            st.success(f"Saved {len(saved)} files concurrently.")
        if failed:
            st.error("Failed files: " + "; ".join(failed))
        st.rerun()


def main() -> None:
    st.title("Parallel Document Search Engine")
    st.caption("KPT Group 15 | Theme 21: MapReduce + ProcessPoolExecutor + Redis Lock & Cache")

    DOCUMENTS_DIR.mkdir(parents=True, exist_ok=True)
    files = discover_files(DOCUMENTS_DIR)
    fingerprint = compute_dataset_fingerprint(files) if files else "empty"
    cache = get_cache_service()
    pool_manager = get_pool_manager()

    tab_search, tab_bench, tab_lock, tab_data = st.tabs(
        ["Search", "Benchmark", "Distributed Lock Demo", "Dataset & System"]
    )

    with tab_search:
        _render_search_tab(files, fingerprint, cache, pool_manager)
    with tab_bench:
        _render_benchmark_tab(files, pool_manager)
    with tab_lock:
        _render_stampede_tab(files, fingerprint, cache, pool_manager)
    with tab_data:
        _render_dataset_tab(files, fingerprint, cache, pool_manager)


if __name__ == "__main__":
    main()
