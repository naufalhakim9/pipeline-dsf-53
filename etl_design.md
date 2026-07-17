# ETL Pipeline Design: E-Commerce Orders (Containerized with Airflow & Docker)

## 1. Overview

Pipeline ini memproses data transaksi e-commerce harian secara otomatis di dalam lingkungan terisolasi menggunakan **Docker** dan diorkestrasi oleh **Apache Airflow**. Proses ini mengambil data mentah, membersihkannya dari anomali (seperti duplikasi dan format tidak standar), melakukan rekayasa fitur (fitur kategori harga dan bulan), serta menyimpan hasil akhirnya ke dalam bentuk yang siap digunakan oleh analis data maupun tim bisnis untuk pelaporan.

---

## 2. Infrastructure & Environment (Docker Setup)

Untuk memastikan kemudahan replikasi (_reproducibility_) di berbagai lingkungan (lokal maupun production), seluruh komponen pipeline dideploy menggunakan kontainerisasi:

- **Custom Docker Image (`Dockerfile`):** Menggunakan base image resmi Apache Airflow (`apache/airflow:2.10.0-python3.11`) yang telah dimodifikasi (menggunakan user `root`) untuk memasang utilitas sistem tambahan seperti `git`.
- **Docker Compose (`docker-compose.yaml`):**
  - **Executor:** `SequentialExecutor` (cocok untuk kebutuhan _lightweight development_ menggunakan database SQLite).
  - **Volume Mounts:**
    - `./dags:/opt/airflow/dags` ➔ Sinkronisasi otomatis kode DAG dari lokal ke dalam kontainer Airflow.
    - `./data:/opt/airflow/data` ➔ Folder terisolasi untuk meletakkan file input CSV dan menampung hasil output ETL.

---

## 3. Extract

- **Sumber:** File CSV lokal yang diletakkan di folder volume kontainer:
  - `/opt/airflow/data/raw_orders.csv`
  - `/opt/airflow/data/raw_products.csv`
- **Format:** Comma-Separated Values (CSV) berisikan data relasional.
- **Volume:** Dataset sampel berskala kecil (130 baris awal untuk tabel pesanan).

---

## 4. Transform

Seluruh logika transformasi ditulis menggunakan pustaka **Pandas** di dalam Python yang dijalankan melalui `PythonOperator` di Airflow:

- **Langkah 1: Menghapus duplikasi baris.**
  - _Kenapa:_ Mencegah terjadinya _double-counting_ (perhitungan ganda) pada total pendapatan perusahaan maupun jumlah pesanan pelanggan.
- **Langkah 2: Membuang data anomali (harga negatif).**
  - _Kenapa:_ Total harga belanja dengan nilai di bawah nol tidak masuk akal dalam konteks bisnis e-commerce normal dan mengindikasikan adanya _error_ sistem pada saat perekaman data.
- **Langkah 3: Mengisi _missing values_ (Imputasi).**
  - _Kenapa:_ Kolom `customer_email` yang kosong diseragamkan dengan _placeholder_ (`unknown@placeholder.com`), sedangkan `total_harga` diisi menggunakan nilai median agar analisis agregat tidak gagal akibat nilai _Null/NaN_.
- **Langkah 4: Standardisasi format tanggal.**
  - _Kenapa:_ Mengonversi string waktu yang beragam menjadi tipe _datetime_ standar agar validasi lebih mudah dan memungkinkan ekstraksi atribut waktu (seperti hari, bulan, tahun).
- **Langkah 5: Standardisasi nilai teks (Kota dan Channel).**
  - _Kenapa:_ Penulisan kota diubah menjadi format _Title Case_ yang rapi. Nama saluran diubah menjadi _lowercase_ dengan _underscore_ agar fungsi agregasi (_Group By_) berjalan akurat.
- **Langkah 6: Penambahan _Feature Engineering_.**
  - _Kenapa:_ Menciptakan kolom baru (`bulan` dan `kategori_harga`) secara otomatis di _backend_ agar tim bisnis bisa langsung melakukan segmentasi pelanggan tanpa perlu membuat formula kalkulasi dari nol.

---

## 5. Load

- **Tujuan:** Data tersimpan dengan aman di dalam volume kontainer `/opt/airflow/data/` (yang langsung tersinkronisasi ke folder `./data` di laptop lokal Anda).
- **Format Output:**
  - `orders_clean.csv` ➔ Dataset transaksi bersih yang siap dianalisis.
  - `summary_report.csv` ➔ Tabel agregasi berskala kategori yang mencakup metrik `total_orders`, `total_revenue`, dan `avg_revenue` untuk kebutuhan pelaporan bisnis.

---

## 6. Orchestration (Airflow DAG)

Pipeline diatur oleh DAG bernama `etl_ecommerce_daily` dengan rincian berikut:

- **Schedule:** Setiap hari jam 06:00 WIB (`0 6 * * *`).
- **Catchup:** `False` (mengabaikan eksekusi jadwal historis yang terlewat saat DAG pertama kali diaktifkan).
- **Tags:** `['etl', 'ecommerce', 'daily']`
- **DAG Flow:**

  ```text
  [start] ➔ [extract_orders] ➔ [transform_and_clean] ➔ [validate_quality] ➔ [load_to_warehouse] ➔ [generate_report] ➔ [send_notification] ➔ [end]
  ```

  - `start` / `end`: `EmptyOperator` sebagai penanda batas alur kerja.
  - `extract_orders` s.d `send_notification`: `PythonOperator` yang mengeksekusi modular fungsi Python dari pipeline ETL.

---

## 7. Error Handling & Reliability

- **Skenario 1: Kegagalan Menjalankan Task.**
  - _Penanganan:_ Setiap task dilengkapi konfigurasi `retries: 3` dengan `retry_delay: timedelta(minutes=5)`. Jika terjadi kegagalan jaringan atau resource, Airflow akan mencoba kembali secara otomatis hingga 3 kali dengan jeda 5 menit.
- **Skenario 2: Kegagalan Fatal pada Pipeline.**
  - _Penanganan:_ Jika _retry_ habis dan pipeline tetap gagal, parameter `email_on_failure: True` akan mengirimkan notifikasi email otomatis ke `alert@company.com`. Task `send_notification` juga dikonfigurasi untuk mengirimkan pesan peringatan instan ke Slack tim Data Engineer.

---

## 8. Monitoring & Quality Assurance

- **Monitoring Status:** Tim menggunakan **Airflow Web UI** (diakses melalui `http://localhost:8080`) untuk memantau visualisasi Gantt Chart, Tree View, dan memeriksa log eksekusi setiap kontainer secara _real-time_.
- **Data Quality Gates (Validation):** Sebelum data dimasukkan ke fase Load, task `validate_quality` menerapkan 5 pemeriksaan ketat (Toleransi 0 Duplikat, 0 Missing Value, 0 Harga Negatif, konsistensi tipe datetime, dan maksimum 3 variasi _Channel_). Jika salah satu gate gagal, pipeline akan langsung berhenti (_fail-fast_) sebelum sempat merusak data di _warehouse_.
