# Mesin Pencari Kata Paralel (KPT Kelompok 15)

Aplikasi web mesin pencari kata kunci di banyak file `.txt` dan `.pdf` yang dibuat untuk proyek UAS mata kuliah **Komputasi Paralel dan Terdistribusi (KPT)** (**Tema 21**). Aplikasi ini mengimplementasikan arsitektur **MapReduce** paralel menggunakan `ProcessPoolExecutor`, serta diperluas dengan dasbor benchmark langsung, caching Redis, *distributed lock* anti-*cache-stampede*, *circuit breaker* untuk *fault tolerance*, dan deployment multi-container menggunakan rootless Podman.

## Fitur Utama

### Skenario Inti (Tema 21)

* **Pemindaian MapReduce Paralel (`search_core.py`):** mencari seluruh file `.txt` dan `.pdf`, mengirimkan hanya *path* file ke proses worker (meminimalkan overhead serialisasi IPC/`pickle`), memindai setiap dokumen secara paralel pada fase **Map** (`map_scan_file`), serta menggabungkan dan mengurutkan hasil berdasarkan frekuensi kemunculan tertinggi pada fase **Reduce** (`reduce_results`).

* **Opsi Pencarian:** mendukung pencocokan kata utuh (*whole word*), sensitivitas huruf besar/kecil (*case sensitive*), pengaturan jumlah worker, pengaturan `chunksize`, ekspor hasil ke CSV, dan cuplikan baris (*snippet* `L<baris>: <teks>`).

* **Isolasi Error per File:** dokumen PDF yang korup, terenkripsi, atau tidak dapat dibaca ditangani di dalam masing-masing worker dan dilaporkan pada bagian **Skipped/Corrupted Files** tanpa menghentikan keseluruhan proses pencarian.

### Konsep KPT Tambahan (Di Luar Skenario)

* **Dasbor Benchmark Interaktif:** membandingkan mode `serial`, `ThreadPoolExecutor`, `ProcessPoolExecutor (warm)`, dan opsional `ProcessPoolExecutor (cold)` pada dataset yang sama tanpa cache Redis. Menampilkan waktu eksekusi, *speedup* ($S = T_{\text{serial}} / T_{\text{paralel}}$), efisiensi, jumlah PID/TID unik, serta fitur *sweep* `chunksize` (`1, 4, 8`).

* **Redis Caching & Distributed Lock (`cache_service.py`):** menyimpan hasil pencarian berdasarkan kombinasi parameter kueri dan *fingerprint* SHA-256 dataset (nama file, ukuran, dan waktu modifikasi). Permintaan identik yang datang bersamaan saat cache kosong dikoordinasikan menggunakan kunci terdistribusi `SET NX EX` dan pelepasan kunci atomik berbasis Lua script agar hanya satu *leader* yang menjalankan MapReduce sementara *follower* menunggu dan memakai hasil cache.

* **Circuit Breaker & Graceful Fallback:** mendeteksi saat layanan Redis mati, mengaktifkan *circuit breaker* di memori dengan masa *cooldown*, dan langsung mengalihkan pencarian ke worker pool tanpa membuat aplikasi crash.

* **Unggah File Paralel (I/O-Bound):** menyimpan banyak file `.txt`/`.pdf` yang diunggah sekaligus secara paralel menggunakan `ThreadPoolExecutor`.

* **Deployment Multi-Container (`Containerfile`, `compose.yaml`):** memisahkan layanan aplikasi Streamlit dan Redis 7 dengan batas memori eksplisit serta konfigurasi `shm_size` untuk semaphore multiprocessing.

## Arsitektur Sistem

![Diagram Arsitektur Sistem](evidence/screenshots/14_architecture_diagram.png)

*Catatan: Pastikan file gambar `14_architecture_diagram.png` tersedia pada path `evidence/screenshots/14_architecture_diagram.png` (atau sesuaikan path-nya jika diletakkan di root repo/folder `docs/`).*

```mermaid
flowchart LR
    U[Pengguna / Browser] --> S[UI Streamlit<br/>app.py]
    S --> CB{SearchCacheService<br/>Circuit Breaker}
    CB -->|GET / SET NX EX / Lua Unlock| RD[(Container Redis 7<br/>kpt-redis)]
    RD -->|Cache HIT| CB
    CB -->|HIT / HIT_AFTER_WAIT| S
    CB -->|Cache MISS Leader atau Fallback| PM[ProcessPoolManager<br/>persistent spawn pool]
    PM --> W1[Worker Process 1<br/>map_scan_file]
    PM --> W2[Worker Process 2<br/>map_scan_file]
    PM --> W3[Worker Process N<br/>map_scan_file]
    D[(documents/<br/>.txt dan .pdf)] --> W1
    D --> W2
    D --> W3
    W1 --> R[Reducer<br/>filter, total, urutkan desc]
    W2 --> R
    W3 --> R
    R -->|SETEX + TTL| RD
    R --> S
```

## Struktur Proyek

```text
kpt-search-engine/
  pyproject.toml          # Metadata proyek dan dependensi (uv)
  uv.lock                 # Versi dependensi terkunci
  Containerfile           # Image aplikasi Python 3.12-slim + uv
  compose.yaml            # Stack multi-container rootless Podman (redis + app)
  search_core.py          # Mesin MapReduce, ProcessPoolManager, upload paralel
  cache_service.py        # Redis cache, distributed lock Lua, circuit breaker
  generate_dataset.py     # Generator dataset sintetis TXT/PDF (reproducible)
  app.py                  # Antarmuka web Streamlit (4 tab)
  documents/              # Folder dokumen lokal (bind-mount ke container)
  evidence/               # Bukti pengujian, CSV benchmark, log, dan screenshot
  .gitignore
```

## Prasyarat

* **Rootless Podman** beserta `podman compose` (`podman-compose`) untuk deployment container
* **Python 3.12+** dan **uv** untuk membuat dataset dan pengujian lokal

## Panduan Cepat (Rootless Podman)

### 1. Buat Dataset Dokumen

Buat dataset yang konsisten (`seed=42`) berisi 120 file `.txt`, 40 file `.pdf`, dan 1 file PDF rusak yang disengaja (`corrupted_sample.pdf`) untuk menguji isolasi error:

```sh
uv run python generate_dataset.py --txt-count 120 --pdf-count 40 --pages-max 6 --clean
```

Opsi argumen generator:
* `--out-dir` (bawaan: `documents`)
* `--txt-count` (bawaan: `120`)
* `--pdf-count` (bawaan: `40`)
* `--pages-max` (bawaan: `6`)
* `--seed` (bawaan: `42`)
* `--clean` (hapus file `.txt` dan `.pdf` lama di folder tujuan sebelum membuat ulang)

### 2. Build dan Jalankan Container

```sh
podman compose up -d --build
podman compose ps
```

Buka `http://127.0.0.1:8501` di browser.

> **Catatan rebuild pada `podman-compose`:** Karena file Python disalin ke dalam image saat proses build (`COPY` di `Containerfile`), perintah `podman compose up -d --build` terkadang membuat image baru tanpa me-recreate container `kpt-search-app` yang sedang berjalan apabila `compose.yaml` tidak berubah. Setelah mengubah kode Python, jalankan recreate secara eksplisit:
>
> ```sh
> podman rm -f kpt-search-app
> podman compose up -d app
> ```

### 3. Alternatif Menjalankan Lokal (Tanpa Container)

```sh
uv sync --frozen
uv run streamlit run app.py
```

Jika tidak ada server Redis yang aktif di `127.0.0.1:6379`, aplikasi tetap dapat digunakan dan akan menjalankan pencarian langsung ke worker pool (`BYPASS_REDIS_DOWN`).

## Konfigurasi

Variabel lingkungan yang diatur di `compose.yaml`:

| Variabel | Nilai di `compose.yaml` | Keterangan |
| :--- | :--- | :--- |
| `REDIS_URL` | `redis://redis:6379/0` | Alamat koneksi Redis untuk `SearchCacheService`. |
| `DOCUMENTS_DIR` | `/app/documents` | Lokasi folder dokumen `.txt` dan `.pdf` yang dipindai. |
| `RES_OPTIONS` | `timeout:1 attempts:1` | Mempercepat timeout DNS glibc saat `kpt-redis` mati (menghindari jeda bawaan ~10 detik). |
| `REDIS_CIRCUIT_COOLDOWN_SEC` | `5` | Lama *cooldown* (detik) sebelum mencoba menghubungi Redis kembali setelah gagal. |

Batas resource pada `compose.yaml`:
* `kpt-redis` (`redis:7-alpine`): `mem_limit: 128m`, `--maxmemory 96mb --maxmemory-policy allkeys-lru --save ""`, port `127.0.0.1:6379`.
* `kpt-search-app`: `mem_limit: 1536m`, `shm_size: 256m` (dibutuhkan oleh semaphore multiprocessing), port `127.0.0.1:8501`, volume `./documents:/app/documents`.

## Panduan Live Demo (5–7 Menit)

Persiapan sebelum share screen:
* Pastikan `podman compose up -d` berjalan normal dan buka `http://127.0.0.1:8501`.
* Tutup tab browser atau container lain yang tidak diperlukan agar RAM laptop 8 GB tetap lega dan gunakan maksimal **4 worker**.
* Siapkan terminal untuk perintah `podman stop kpt-redis`, `podman start kpt-redis`, dan `podman stats --no-stream`.

Urutan presentasi daring:
1. **Menit 0–1 (Arsitektur):** Tampilkan diagram arsitektur (`14_architecture_diagram.png`) dan jelaskan alur singkat dari UI → Circuit Breaker/Redis → `ProcessPoolManager` → Map → Reduce.
2. **Menit 1–2 (Core Tema 21):** Buka tab **Search**, cari kata `"mapreduce"` dengan mode `process` (4 workers). Tunjukkan `Cache Status: MISS`, status pool `warm_created`, kolom **Unique PIDs** (4 PID berbeda), hasil terurut descending, cuplikan baris (*snippet*), serta expander **Skipped/Corrupted Files (1)** (`corrupted_sample.pdf`).
3. **Menit 2–3 (Redis Cache):** Klik **Search Documents** sekali lagi dengan kata kunci yang sama. Tunjukkan `Cache Status: HIT` dan turunnya `Wall Time (ms)` secara drastis.
4. **Menit 3–4 (Distributed Lock):** Buka tab **Distributed Lock Demo**, klik **Simulate 4 Concurrent Identical Queries**. Buktikan `Actual MapReduce Executions: 1 / 4 requests` (1 `leader`, 3 `follower_waited` dengan status `HIT_AFTER_WAIT`).
5. **Menit 4–6 (Benchmark & GIL):** Buka tab **Benchmark**, pilih `All (.txt + .pdf)` (atau `PDF only`), centang opsi *cold-start*, lalu klik **Run Benchmark**. Tunjukkan kontras waktu `serial`, `thread`, `process warm`, dan `process cold`, serta jelaskan dampak GIL dan overhead `spawn`.
6. **Menit 6–7 (Fault Tolerance & Resource):** Jalankan `podman stop kpt-redis` di terminal, lalu klik **Search Documents** di UI untuk membuktikan aplikasi tetap berjalan lewat `BYPASS_REDIS_DOWN`. Hidupkan lagi `podman start kpt-redis` dan tutup dengan `podman stats --no-stream kpt-redis kpt-search-app`.

## Persiapan Tanya Jawab (Q&A Penguji)

Daftar pertanyaan kunci berdasarkan bank soal rubrik penilaian beserta jawaban singkatnya:

1. **Bagian mana yang berjalan di proses terpisah dan mana yang di proses utama?**
   * Fungsi `map_scan_file` dijalankan secara paralel di *child processes* terpisah oleh `ProcessPoolExecutor`. Pemindaian daftar file (`discover_files`), agregasi total hit, pengurutan hasil (`reduce_results`), manajemen cache Redis, dan rendering UI Streamlit berjalan di *main process*.
2. **Mengapa memakai `ProcessPoolExecutor`, bukan `ThreadPoolExecutor` atau `asyncio`? Apa hubungannya dengan GIL?**
   * Pada CPython, **Global Interpreter Lock (GIL)** hanya mengizinkan satu thread mengeksekusi bytecode Python pada satu waktu dalam satu proses. Walaupun I/O disk dan panggilan C di PyMuPDF sempat melepas GIL, iterasi baris dan pencocokan regex tetap bersifat *CPU-bound* di Python. `ProcessPoolExecutor` membuat beberapa proses OS dengan interpreter dan GIL terpisah sehingga benar-benar berjalan paralel di banyak core.
3. **Mengapa yang dikirim ke worker hanya *path* file, bukan isi/bytes dokumennya?**
   * Mengirim *path* menjaga ukuran data IPC (`pickle`) antar proses tetap sangat kecil dan menghindari duplikasi isi file besar di RAM proses utama.
4. **Apa yang terjadi jika satu file PDF korup atau rusak?**
   * Exception ditangkap di dalam `map_scan_file` per file (`try...except`), dicatat pada field `error`, dan ditampilkan di expander **Skipped/Corrupted Files** tanpa menggagalkan proses worker atau membatalkan file lainnya.
5. **Mengapa `process cold` bisa lebih lambat dari `serial`?**
   * Di bawah `streamlit run`, setiap proses baru dengan metode `spawn` harus mengimpor ulang `streamlit.web.cli` dan `pymupdf`. Pada dataset kecil, overhead *cold start* tersebut jauh lebih besar dari waktu scan murni sehingga `ProcessPoolManager` menyimpan satu pool persisten (*warm*) untuk dipakai ulang.
6. **Apa fungsi Redis, Lua script, dan apa yang terjadi jika Redis mati?**
   * Redis berfungsi sebagai cache hasil pencarian dan penyimpan kunci terdistribusi (`SET NX EX`) untuk mencegah *cache stampede*. Lua script memastikan pelepasan kunci bersifat atomik (hanya pemilik *token* yang boleh menghapus lock). Jika Redis mati, `RES_OPTIONS="timeout:1 attempts:1"` mempercepat timeout DNS dan *circuit breaker* langsung mengalihkan pencarian ke worker pool (`BYPASS_REDIS_DOWN`) tanpa crash.

## Catatan Penguasaan Materi per Anggota

Karena komponen **Penguasaan Materi (25%)** dinilai secara **individu**, pastikan setiap anggota menguasai fokus masing-masing serta memahami gambaran besar arsitektur:

| Anggota | Fokus Penguasaan Materi | Konsep & File Wajib Dipahami |
| :--- | :--- | :--- |
| **ABDUL AZIZ AL FARIJI** | **Dataset, Benchmark & Analisis Performa** | Memahami `generate_dataset.py`, isi CSV di `evidence/data/`, rumus *speedup* ($S = T_{\text{serial}}/T_{\text{paralel}}$) & efisiensi, alasan `thread` mentok di GIL, serta penjelasan *superlinear speedup* semu (efek OS page cache) dan *startup skew* pada `process cold`. |
| **MUHAMAD HAFIZ HIBATULLAH** | **Arsitektur, Fault Tolerance & Container** | Memahami diagram arsitektur (`14_architecture_diagram.png`), konfigurasi `compose.yaml` (`mem_limit`, `shm_size`, `RES_OPTIONS`), peran `Containerfile`, serta alur *circuit breaker* dan fallback `BYPASS_REDIS_DOWN` saat `kpt-redis` dimatikan. |
| **MUHAMMAD ULWAN LUTHFI JAWAD** | **Core MapReduce, Worker Pool & Redis Lock** | Menguasai seluruh kode (`search_core.py`, `cache_service.py`, `app.py`), alasan memisahkan `search_core.py`, desain `ProcessPoolManager` (`spawn` persisten vs `forkserver`), mekanisme `SET NX EX` + Lua unlock anti-*cache-stampede*, dan `ThreadPoolExecutor` pada unggah file paralel. |
| **FIRZA FADILLAH** | **Alur UI, Live Demo & QA Pengujian** | Memahami alur 4 tab di `app.py` (`Search`, `Benchmark`, `Distributed Lock Demo`, `Dataset & System`), hasil bukti uji di `evidence/`, isolasi `corrupted_sample.pdf`, penggunaan tombol **Release Worker Pool** untuk manajemen RAM 8 GB, dan skenario tanya jawab umum GIL vs `ProcessPoolExecutor`. |

## Catatan Teknis & Trade-off

* **GIL dan `ProcessPoolExecutor`:** pada CPython, GIL hanya mengizinkan satu thread mengeksekusi bytecode Python per proses pada satu waktu. Pembacaan disk dan panggilan pustaka C di PyMuPDF sempat melepas GIL, tetapi iterasi baris dan pencocokan regex tetap bersifat *CPU-bound* di Python sehingga `ThreadPoolExecutor` cepat mentok sementara `ProcessPoolExecutor` memanfaatkan banyak core CPU secara nyata.
* **Persistent `spawn` pool vs *cold start*:** di bawah `streamlit run`, setiap proses anak baru yang dibuat lewat `spawn` ikut mengimpor ulang `streamlit.web.cli` dan `pymupdf`. Membuat pool baru pada setiap pencarian menimbulkan overhead *cold start* besar yang bisa membuat mode `process` lebih lambat dari `serial` pada dataset kecil. `ProcessPoolManager` menyimpan satu pool `spawn` aktif untuk dipakai ulang dan memisahkan metrik `pool_init_ms` dari `elapsed_ms`.
* **Konsumsi memori pada laptop 8 GB:** setiap proses worker memiliki interpreter Python dan salinan pustaka sendiri (~150 MB per worker saat aktif). Pada perangkat dengan RAM 8 GB, disarankan menggunakan maksimal **4 worker** dan menekan tombol **Release Worker Pool** di tab **Dataset & System** setelah selesai menguji.
* **Mitigasi timeout DNS:** saat `kpt-redis` dihentikan, panggilan `socket.getaddrinfo("redis", 6379)` tertahan oleh resolver glibc sebelum `socket_connect_timeout` milik `redis-py` bekerja. Kombinasi `RES_OPTIONS="timeout:1 attempts:1"` dan *circuit breaker* memangkas jeda fallback dari ~10 detik menjadi ~1 detik pada kegagalan pertama dan di bawah 1 ms selama masa *cooldown*.
* **Interpretasi hasil benchmark:** pengujian *single-run* dapat menampilkan *speedup* semu di atas batas ideal (efisiensi > 100%) ketika run `serial` pertama masih membayar latensi dingin *OS page cache*. Pada pengujian *cold start* di dataset kecil dengan `chunksize=4`, jumlah PID unik juga dapat lebih sedikit dari jumlah worker yang diminta karena fenomena *startup skew* (worker yang selesai impor lebih dulu langsung menghabiskan antrean tugas).

## Pemecahan Masalah

* **Perubahan kode belum tampil di browser:** lakukan rebuild dan recreate container (`podman compose up -d --build && podman rm -f kpt-search-app && podman compose up -d app`), lalu lakukan *hard refresh* (`Ctrl+Shift+R`).
* **`Cache Status: BYPASS_REDIS_DOWN`:** pastikan `kpt-redis` aktif lewat `podman compose ps`, lalu tunggu hingga masa *cooldown* 5 detik selesai setelah Redis dijalankan kembali.
* **Pemakaian RAM meningkat saat demo:** batasi jumlah worker di angka `2` atau `4`, tutup container lain yang tidak digunakan, dan klik **Release Worker Pool** setelah pengujian.

## Menghentikan Layanan

```sh
podman compose down
```

## Anggota Kelompok 15

| Nama | Peran |
| :--- | :--- |
| ABDUL AZIZ AL FARIJI | Data & Benchmark Analyst |
| MUHAMAD HAFIZ HIBATULLAH | Laporan & Diagram Arsitektur |
| MUHAMMAD ULWAN LUTHFI JAWAD | Lead Developer (MapReduce, Redis Lock/Cache, Podman, UI) |
| FIRZA FADILLAH | Slide Presentasi, QA & Live Demo |

## Konteks Mata Kuliah

Dikembangkan untuk memenuhi Ujian Akhir Semester (UAS) mata kuliah **Komputasi Paralel dan Terdistribusi (KPT)**, Tema 21: *Mesin Pencari Kata Sederhana di Banyak File Teks/PDF*.