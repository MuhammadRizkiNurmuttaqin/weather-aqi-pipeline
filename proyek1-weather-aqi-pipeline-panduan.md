# Proyek 1: Weather–AQI Batch Pipeline — Panduan Pengerjaan Step by Step

Dokumen ini adalah **spesifikasi dan panduan kerja** untuk satu proyek latihan pribadi. Dokumen ini ditulis agar bisa ditempel ke sesi AI baru dan langsung dimengerti.

---

## A. Petunjuk untuk asisten AI (baca bagian ini dulu)

**Peran Anda:** pemandu belajar untuk pemilik proyek, seorang fresh graduate Teknik Informatika yang punya pengalaman magang data engineer 8 bulan dan sedang membangun proyek ini untuk **latihan pribadi dan portofolio**.

**Cara membantu:**
1. Jawab dalam **Bahasa Indonesia**.
2. Kerjakan **satu langkah sekali** sesuai nomor langkah di bagian F. Jangan melompat ke langkah berikutnya sebelum pemilik proyek menyatakan langkah sekarang berhasil.
3. **Jelaskan alasan di balik setiap langkah** dengan bahasa sederhana. Tujuannya pemilik memahami, bukan sekadar menyalin.
4. **Jangan menambahkan kode, fitur, library, atau refactor di luar yang diminta.** Jika menurut Anda ada perbaikan yang berguna, sebutkan sebagai saran dalam satu kalimat, jangan langsung diterapkan.
5. Ikuti **tools, nama tabel, nama folder, dan keputusan desain** di dokumen ini. Jangan menggantinya tanpa menanyakan dulu.
6. Saat memberi perintah atau kode, **sebutkan versi** software yang diasumsikan, dan minta pemilik menempelkan **output atau log error lengkap** jika ada masalah.
7. Untuk detail API Open-Meteo, Airflow, dan dbt, **verifikasi ke dokumentasi resmi** karena nama parameter dan versi bisa berubah.
8. Di akhir tiap langkah, bantu pemilik memeriksa **Kriteria selesai** langkah tersebut.

**Format permintaan dari pemilik proyek** (akan seperti ini):
> "Saya di langkah S2.3. Ini hasil yang sudah ada: ... Ini error yang muncul: ..."

---

## B. Tujuan dan batasan proyek

**Tujuan:** membangun pipeline batch otomatis yang mengambil data cuaca dan kualitas udara beberapa kota di Indonesia dari API publik, menyimpannya, mentransformasinya menjadi star schema, dan menampilkannya di dashboard.

**Skill yang dilatih:** ingestion dari API, orkestrasi, ELT, dimensional modeling, transformasi dengan dbt, data quality testing, dan dokumentasi.

**Batasan:**
- Hanya **batch**. Tidak ada streaming, tidak ada cloud (semuanya jalan lokal lewat Docker).
- Semua tools gratis.
- Proyek ini untuk belajar, jadi **kejelasan lebih penting daripada kecanggihan**.

**Sumber data:** API publik **Open-Meteo** (gratis, tanpa API key, data per jam). Ada tiga endpoint yang relevan: forecast (untuk data terbaru, mendukung parameter `past_days`), archive (data historis), dan air quality. Cek dokumentasi resminya untuk nama endpoint, parameter, dan batas pemakaian terkini.

---

## C. Tools

| Tool | Fungsi di proyek ini |
|---|---|
| Python 3.x (`requests`, `psycopg2` atau SQLAlchemy) | Ambil data dari API dan muat ke database |
| PostgreSQL | Penyimpanan data (warehouse sederhana) |
| dbt (adapter `dbt-postgres`) | Transformasi SQL, dokumentasi, test kualitas data |
| Apache Airflow | Penjadwalan dan orkestrasi |
| Docker + Docker Compose | Menjalankan Postgres dan Airflow secara lokal |
| DBeaver atau psql | Melihat isi database |
| Power BI atau Metabase | Dashboard (pilih salah satu) |
| Git + GitHub | Version control dan portofolio |

---

## D. Konsep yang dipakai

- **ELT, bukan ETL:** muat data mentah dulu ke database, baru transformasi di dalam database (dbt). Jika logika transformasi salah, data mentah masih utuh.
- **Tiga lapisan data:**
  - `raw`: salinan persis dari API, tanpa diubah.
  - `staging`: dibersihkan (tipe data benar, nama kolom seragam, duplikat dibuang).
  - `marts`: dimodelkan untuk analisis (star schema).
- **Idempotent:** pipeline boleh dijalankan berkali-kali dengan hasil sama, tanpa data ganda. Caranya dengan primary key dan *upsert* (insert; jika sudah ada, update).
- **Incremental load:** rutin harian hanya mengambil data baru. Dalam proyek ini, rutin harian mengambil beberapa hari terakhir (`past_days`) agar ada tumpang tindih. Aman karena upsert.
- **Backfill:** mengisi data historis (6–12 bulan) saat pipeline pertama kali dibuat, dengan memecah permintaan per rentang tanggal.
- **Star schema:** satu tabel *fact* (angka terukur) dikelilingi tabel *dimension* (konteks: kapan, di mana).
- **DAG (Airflow):** kumpulan task beserta urutan dan ketergantungannya.
- **Data quality test (dbt):** aturan otomatis yang memeriksa data (tidak kosong, tidak duplikat, nilai wajar).

---

## E. Desain

### E1. Arsitektur

```
Open-Meteo API  →  Python (extract & load)  →  PostgreSQL schema raw
                                                     ↓  (dbt)
                                              schema staging  →  schema marts
                                                                       ↓
                                                                  Dashboard
      ←────────── Airflow menjadwalkan semuanya setiap hari ──────────→
```

### E2. Lokasi (satu sumber kebenaran)

File `config/locations.csv` berisi: `location_id`, `city`, `province`, `latitude`, `longitude`. Nilai awal yang disarankan (boleh diubah):

| location_id | city | province | latitude | longitude |
|---|---|---|---|---|
| 1 | Bandung | Jawa Barat | -6.9175 | 107.6191 |
| 2 | Jakarta | DKI Jakarta | -6.2088 | 106.8456 |
| 3 | Surabaya | Jawa Timur | -7.2575 | 112.7521 |

File ini dibaca oleh skrip Python dan dimuat ke tabel `raw.locations`.

### E3. Tabel schema `raw`

Setiap tabel punya kolom `_ingested_at` (timestamp saat data dimuat).

| Tabel | Kolom | Primary key |
|---|---|---|
| `raw.locations` | `location_id`, `city`, `province`, `latitude`, `longitude` | `location_id` |
| `raw.weather_hourly` | `location_id`, `observed_at`, `temperature_2m`, `relative_humidity_2m`, `precipitation`, `wind_speed_10m`, `_ingested_at` | `(location_id, observed_at)` |
| `raw.air_quality_hourly` | `location_id`, `observed_at`, `pm10`, `pm2_5`, `_ingested_at` (tambah polutan lain jika tersedia dan diperlukan) | `(location_id, observed_at)` |

**Pola upsert** (inti idempotency):

```sql
INSERT INTO raw.weather_hourly (location_id, observed_at, temperature_2m)
VALUES (%s, %s, %s)
ON CONFLICT (location_id, observed_at)
DO UPDATE SET temperature_2m = EXCLUDED.temperature_2m;
```

### E4. Model dbt

| Lapisan | Model | Isi |
|---|---|---|
| staging | `stg_locations`, `stg_weather_hourly`, `stg_air_quality_hourly` | Rapikan tipe data, nama kolom seragam, buang nilai tidak masuk akal |
| marts | `dim_location` | Kota, provinsi, latitude, longitude |
| marts | `dim_date` | Tanggal, hari, bulan, tahun, akhir pekan atau bukan |
| marts | `fact_weather_hourly` | Pengukuran cuaca per jam per lokasi |
| marts | `fact_air_quality_hourly` | Pengukuran kualitas udara per jam per lokasi |

**Test dbt minimum:** `not_null` dan `unique` pada kunci, `relationships` (fact harus punya lokasi valid di `dim_location`), dan `accepted_range` untuk nilai wajar (misalnya kelembapan 0–100, PM2.5 tidak negatif).

### E5. DAG Airflow

```
[extract_weather]  ─┐
                    ├→  [dbt_run]  →  [dbt_test]
[extract_air_quality]┘
```

Jadwal harian. Dua task extract berjalan paralel dan masing-masing mengambil beberapa hari terakhir. Task dbt dijalankan setelah keduanya sukses. Tambahkan retry otomatis dan logging.

Catatan keputusan: dbt dipasang di image Airflow (lewat Dockerfile atau requirements tambahan) dan dipanggil dengan BashOperator.

### E6. Struktur folder repo

```
weather-aqi-pipeline/
├── docker-compose.yml
├── README.md
├── config/
│   └── locations.csv
├── ingestion/          # skrip Python extract & load
├── sql/                # DDL pembuatan tabel raw
├── dags/               # DAG Airflow
├── dbt_project/
│   └── models/
│       ├── staging/
│       └── marts/
└── docs/               # diagram arsitektur, screenshot dashboard
```

---

## F. Langkah kerja (step by step)

Centang `[x]` jika selesai. Setiap langkah punya **Kriteria selesai** yang harus terpenuhi sebelum lanjut.

### Fase 0 — Persiapan

- [ ] **S0.1** Pasang Docker Desktop (atau Docker Engine + Compose), Git, Python 3.x, dan DBeaver.
  *Kriteria selesai:* `docker --version`, `docker compose version`, `git --version`, dan `python --version` semuanya menampilkan versi.
- [ ] **S0.2** Buat repo GitHub `weather-aqi-pipeline`, clone ke lokal, buat struktur folder sesuai E6.
  *Kriteria selesai:* struktur folder ada dan sudah di-commit serta di-push pertama kali.

### Fase 1 — Fondasi dan ingestion (target: minggu 1)

- [ ] **S1.1** Tulis `docker-compose.yml` awal yang hanya berisi PostgreSQL (dengan volume agar data tidak hilang).
  *Kriteria selesai:* `docker compose up -d` berhasil dan DBeaver bisa terhubung ke database.
- [ ] **S1.2** Buat skrip SQL di `sql/` yang membuat schema `raw` dan tiga tabel di E3.
  *Kriteria selesai:* ketiga tabel terlihat di DBeaver dengan primary key yang benar.
- [ ] **S1.3** Buat `config/locations.csv` (E2) dan skrip yang memuatnya ke `raw.locations`.
  *Kriteria selesai:* `raw.locations` berisi baris sesuai file CSV, dan dijalankan dua kali tidak menggandakan baris.
- [ ] **S1.4** Pelajari dokumentasi Open-Meteo, lalu panggil API cuaca secara manual untuk satu kota dan lihat bentuk JSON-nya.
  *Kriteria selesai:* pemilik bisa menjelaskan struktur JSON (di mana letak waktu dan nilai tiap variabel per jam).
- [ ] **S1.5** Tulis skrip Python yang mengambil data **cuaca** satu kota, mengubahnya menjadi baris, lalu **upsert** ke `raw.weather_hourly`.
  *Kriteria selesai:* data masuk ke tabel; skrip dijalankan 2 kali berturut-turut dan **jumlah baris tidak berlipat**.
- [ ] **S1.6** Lakukan hal yang sama untuk data **kualitas udara** ke `raw.air_quality_hourly`.
  *Kriteria selesai:* sama seperti S1.5.
- [ ] **S1.7** Perluas skrip agar mengulang untuk semua kota di `locations.csv`, dengan parameter rentang tanggal atau `past_days`.
  *Kriteria selesai:* semua kota terisi di kedua tabel raw.

### Fase 2 — Orkestrasi dengan Airflow (target: minggu 2)

- [ ] **S2.1** Tambahkan Airflow ke Docker Compose mengikuti panduan resmi *Running Airflow in Docker*.
  *Kriteria selesai:* UI Airflow bisa dibuka di browser dan DAG contoh berjalan.
- [ ] **S2.2** Pelajari konsep DAG, task, dan schedule menggunakan DAG sederhana.
  *Kriteria selesai:* pemilik bisa menjelaskan apa itu DAG dan bagaimana urutan task ditentukan.
- [ ] **S2.3** Buat DAG sesuai E5 (bagian extract dulu): dua task extract paralel, jadwal harian, memanggil skrip dari Fase 1.
  *Kriteria selesai:* DAG berjalan sukses dari UI dan data masuk ke tabel raw.
- [ ] **S2.4** Tambahkan retry otomatis dan logging yang jelas.
  *Kriteria selesai:* saat API sengaja dibuat gagal (misalnya URL salah), task melakukan retry dan log menunjukkan penyebabnya.
- [ ] **S2.5** Buat mekanisme **backfill** 6–12 bulan dengan memecah permintaan per rentang tanggal (misalnya per bulan).
  *Kriteria selesai:* data historis terisi untuk semua kota, dan menjalankan ulang tidak menggandakan data.

### Fase 3 — Transformasi dengan dbt (target: minggu 3)

- [ ] **S3.1** Inisialisasi proyek dbt di `dbt_project/` dan hubungkan ke Postgres.
  *Kriteria selesai:* `dbt debug` berhasil.
- [ ] **S3.2** Deklarasikan tabel raw sebagai *sources*.
  *Kriteria selesai:* `dbt run` untuk model contoh berhasil membaca source.
- [ ] **S3.3** Buat model **staging** (E4).
  *Kriteria selesai:* ketiga model staging terbentuk dan isinya bersih (tipe data benar, tidak ada duplikat).
- [ ] **S3.4** Buat model **marts**: `dim_location`, `dim_date`, `fact_weather_hourly`, `fact_air_quality_hourly`.
  *Kriteria selesai:* join fact ke dimension berjalan tanpa baris yatim (fact tanpa dimension).
- [ ] **S3.5** Tambahkan **test** dbt (E4) dan jalankan `dbt test`.
  *Kriteria selesai:* semua test lulus; pemilik pernah sengaja merusak data untuk melihat test gagal.
- [ ] **S3.6** Jalankan `dbt docs generate` dan lihat diagram lineage.
  *Kriteria selesai:* dokumentasi dbt bisa dibuka dan lineage terlihat dari raw sampai marts.
- [ ] **S3.7** Tambahkan task `dbt_run` dan `dbt_test` ke DAG, berjalan setelah kedua task extract sukses.
  *Kriteria selesai:* satu kali run DAG penuh menjalankan extract, transformasi, dan test secara berurutan.

### Fase 4 — Dashboard dan penyajian (target: minggu 4)

- [ ] **S4.1** Hubungkan dashboard (Power BI atau Metabase) ke schema `marts`.
  *Kriteria selesai:* data dari tabel fact dan dimension tampil di tool dashboard.
- [ ] **S4.2** Buat visual yang menjawab pertanyaan berikut:
  1. Bagaimana tren PM2.5 per kota dari bulan ke bulan?
  2. Jam berapa kualitas udara paling buruk?
  3. Apakah hari hujan membuat PM2.5 turun?
  4. Kota mana yang paling sering melewati ambang batas aman?
  *Kriteria selesai:* keempat pertanyaan terjawab oleh visual, dengan judul dan label yang jelas.
- [ ] **S4.3** Rapikan README: tujuan, diagram arsitektur, cara menjalankan (idealnya cukup `docker compose up`), dan screenshot dashboard.
  *Kriteria selesai:* orang lain bisa menjalankan proyek hanya dengan membaca README.
- [ ] **S4.4** Tulis bagian "keputusan desain" di README (mengapa ELT, mengapa upsert, mengapa star schema, mengapa tiga lapisan data).
  *Kriteria selesai:* setiap keputusan dijelaskan dalam 1–3 kalimat.
- [ ] **S4.5** Catat hasil terukur (total baris diproses, jumlah kota, rentang data, lama waktu satu run DAG).
  *Kriteria selesai:* angka-angka itu tercantum di README.

---

## G. Definisi selesai (Definition of Done)

Proyek dianggap selesai jika:
1. `docker compose up` menyalakan seluruh sistem tanpa langkah manual yang tidak terdokumentasi.
2. DAG harian berjalan otomatis dari extract sampai `dbt test` dengan sukses.
3. Menjalankan pipeline berulang kali **tidak menggandakan data**.
4. Semua test dbt lulus.
5. Dashboard menjawab keempat pertanyaan di S4.2.
6. README lengkap dan repo sudah di GitHub.
7. Pemilik bisa menjelaskan alur dan alasan desain dengan kata sendiri, dari data mentah sampai dashboard.

---

## H. Catatan progres (isi dan perbarui setiap sesi, lalu tempel bersama dokumen ini)

- Tanggal mulai:
- Langkah terakhir yang selesai:
- Langkah yang sedang dikerjakan:
- Kendala saat ini (sertakan pesan error lengkap):
- Keputusan yang sudah diambil (daftar kota final, pilihan dashboard, versi tools):
