# 🚀 E-Commerce Orders ETL Pipeline

[![Python](https://img.shields.io/badge/Python-3.11+-blue.svg?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Pandas](https://img.shields.io/badge/Pandas-2.0+-darkblue.svg?style=flat-square&logo=pandas&logoColor=white)](https://pandas.pydata.org/)
[![Docker](https://img.shields.io/badge/Docker-Container-blue.svg?style=flat-square&logo=docker&logoColor=white)](https://www.docker.com/)
[![Airflow](https://img.shields.io/badge/Apache_Airflow-2.10.0-pin.svg?style=flat-square&logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)

Pipeline ETL (Extract, Transform, Load) otomatis yang dikemas dalam kontainer **Docker** dan diorkestrasi menggunakan **Apache Airflow** untuk membersihkan, memvalidasi, dan mengagregasi data transaksi harian dari platform e-commerce.

Proyek ini memastikan bahwa data mentah (_raw data_) yang masuk dari berbagai sumber dikonversi menjadi data siap pakai (_analytics-ready data_) dengan standar kualitas data (DQ) yang ketat secara terjadwal.

---

## 🧭 Ringkasan Proyek

- Ekstraksi data dari `data/raw_orders.csv` dan `data/raw_products.csv`
- Pembersihan data duplikat dan transaksi negatif
- Validasi kualitas data: duplikat, missing values, harga negatif, format tanggal, dan konsistensi channel
- Penyimpanan keluaran: `orders_clean.csv` dan `summary_report.csv`
- Orkestrasi otomatis menggunakan Airflow dengan DAG `etl_ecommerce_daily`

---

## 🏗️ Arsitektur & Alur Data

Pipeline ETL mengikuti alur berikut:

```text
[Start] ➔ [Extract Orders] ➔ [Transform & Clean] ➔ [Validate Quality] ➔ [Load to Warehouse] ➔ [Generate Report] ➔ [Send Notification] ➔ [End]
```

### Langkah utama

- **Extract**: membaca file CSV mentah dan memuat data ke memori.
- **Transform**: menghapus duplikat, memperbaiki nilai negatif, mengisi nilai kosong, dan menstandarisasi format.
- **Validate**: memastikan kualitas data sebelum output disimpan.
- **Load**: menulis hasil bersih ke `orders_clean.csv` dan menyimpan ringkasan laporan ke `summary_report.csv`.

---

## 📁 Struktur Folder

```text
pipeline-dsf-53/
├── dags/
│   └── etl_ecommerce_dag.py
├── data/
│   ├── raw_orders.csv
│   └── raw_products.csv
├── screenshot/
│   ├── 1.png
│   ├── 2.png
│   ├── 3.png
│   ├── diagram arsitektur.png
│   ├── orchestrator.png
│   └── ss airflow.png
├── docker-compose.yaml
├── Dockerfile
├── etl_pipeline.py
├── orchestrator.py
├── orders_clean.csv
├── summary_report.csv
└── README.md
```

---

## 🚀 Cara Menjalankan Secara Lokal

1. Pastikan prasyarat terpasang:
   - Docker Desktop (dengan Docker Compose)
   - Git (opsional)

2. Pastikan file input sudah berada di folder `data/`.

3. Jalankan container:

```bash
docker compose up --build -d
```

4. Periksa status container:

```bash
docker compose ps
```

5. Buka Airflow Web UI dengan browser di `http://localhost:8080` (atau port yang ditentukan oleh konfigurasi Anda).

6. Aktifkan DAG `etl_ecommerce_daily`, lalu tekan tombol Trigger untuk menjalankan pipeline.

7. Setelah selesai, hentikan layanan jika tidak diperlukan lagi:

```bash
docker compose down
```

---

## 📸 Dokumentasi Visual

### 1. Hasil Eksekusi ETL di Terminal

![Output ETL 1](screenshot/1.png)

### 2. Detail Run dan Validasi Data

![Output ETL 2](screenshot/2.png)

### 3. Ringkasan Pipeline dan Notifikasi

![Output ETL 3](screenshot/3.png)

### 4. Diagram Arsitektur Pipeline

![Diagram Arsitektur](screenshot/diagram%20arsitektur.png)

### 5. Tampilan Orchestrator

![Orchestrator](screenshot/orchestrator.png)

### 6. Tampilan DAG Airflow

![Airflow DAG](screenshot/ss%20airflow.png)

---

## ✅ Hasil Output

- `orders_clean.csv`: data transaksi bersih yang siap analisis
- `summary_report.csv`: ringkasan metrik, total order, total revenue, dan rata-rata revenue per kategori

---

## 📌 Catatan

- Pastikan seluruh file input tersedia sebelum menjalankan pipeline.
- File screenshot saat ini berada di folder `screenshot/` dan ditampilkan di README sebagai dokumentasi visual.
- Gunakan `python etl_pipeline.py` atau Airflow untuk menjalankan proses ETL secara manual jika diperlukan.
