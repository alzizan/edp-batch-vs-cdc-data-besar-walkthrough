# Walkthrough — Memindahkan Tabel Besar: Batch Tanpa CDC vs CDC

Tabel jutaan baris di database operasional perlu masuk ke Lakehouse atau ClickHouse untuk analitik. Ada dua
cara di Enterprise Data Platform: **batch terjadwal** (tanpa CDC) dan **CDC** (Change Data Capture, real-time).
Walkthrough ini membandingkan keduanya dengan angka hasil uji nyata, bukan perkiraan.

## Lingkungan uji

- Satu laptop: Intel Core i7-9750H (12 thread), RAM 24 GB. Semua komponen platform (Kafka, Kafka Connect,
  ClickHouse, Trino, Lakehouse, OpenSearch, Postgres) berjalan di mesin yang sama.
- Sumber: PostgreSQL dan MariaDB 11 (binlog ROW + GTID). Tabel uji 1 juta baris (±107 MB) dan 5 juta baris (±535 MB).
- Tanggal uji: 2 Desember 2026. Di server produksi dengan CPU & disk terpisah, angka throughput akan lebih tinggi;
  yang penting di sini adalah **perbandingannya**.

## Kapan pakai yang mana

| Kebutuhan | Pilih |
|---|---|
| Laporan harian/jam-an, data boleh tertinggal beberapa jam | Batch terjadwal |
| Dashboard/alert yang harus segar dalam hitungan detik | CDC |
| Sumber tidak bisa diberi binlog/replication slot | Batch terjadwal |
| Tabel tanpa kolom `updated_at` tapi butuh update & delete ikut terbawa | CDC |

## Bagian 1 — Batch tanpa CDC (Orchestration + Trino)

Buka **Orchestration → Job Baru**, pilih target **Trino (federated)**, isi SQL, lalu jadwalkan dengan cron (mis. `0 2 * * *`).
Job punya retry, notifikasi gagal, dan lineage tercatat otomatis.

**Muat penuh pertama kali (CTAS):**

```sql
CREATE TABLE lakehouse.analitik.orders AS
SELECT * FROM "sumber_pg".public.orders;
```

**Muat inkremental berikutnya (MERGE dengan watermark `updated_at`):**

```sql
MERGE INTO lakehouse.analitik.orders t
USING (
  SELECT * FROM "sumber_pg".public.orders
  WHERE updated_at > TIMESTAMP '2026-12-02 09:00:00'   -- watermark terakhir
) s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET amount = s.amount, note = s.note, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT (id, amount, note, updated_at) VALUES (s.id, s.amount, s.note, s.updated_at);
```

### Hasil (5 juta baris, PostgreSQL → Lakehouse Iceberg)

| Langkah | Waktu | Catatan |
|---|---|---|
| Muat penuh (CTAS) | **75,8 dtk** | ±66.000 baris/dtk, 5.000.000 baris masuk |
| Inkremental, watermark sebagai subquery `max(updated_at)` dari tabel tujuan | 9,4 dtk | 10.000 baris berubah/baru |
| Inkremental, watermark sebagai **nilai tetap** (literal) | **1,8 dtk** | 5.000 baris berubah |

**Pelajaran penting:** tulis watermark sebagai nilai tetap, bukan subquery. Dengan literal, filter `updated_at > …`
diteruskan ke PostgreSQL dan memakai index; dengan subquery, Trino membaca lebih banyak data dari sumber.
Caranya: simpan watermark terakhir (mis. di tabel kecil), lalu buat SQL job dengan nilai itu. Pastikan kolom
`updated_at` di sumber punya index.

**Batasan batch:**
- Baris yang **dihapus** di sumber tidak ikut terhapus (pakai soft delete, atau CDC).
- Butuh kolom `updated_at` yang selalu diisi aplikasi sumber.
- Muat penuh ratusan juta baris lewat satu query JDBC tetap lambat; untuk awal yang sangat besar, pecah per
  rentang ID atau pakai CDC dengan backfill bertahap (Bagian 2).

## Bagian 2 — CDC untuk tabel besar

Buka **CDC → Pipeline Baru**, pilih koneksi sumber dan tabel. Platform memilih strategi snapshot otomatis dari
estimasi ukuran tabel di Data Catalog:

| Kondisi | Strategi |
|---|---|
| Semua tabel kecil | **initial**: baca semua data lama dulu, baru streaming |
| Ada tabel > 5 juta baris **atau** > 2 GiB (PostgreSQL 13+, MySQL GTID, MariaDB) | **incremental**: streaming langsung jalan, data lama di-backfill per potongan primary key (10.000 baris) |

Di MySQL/MariaDB snapshot berjalan **tanpa global read lock**, dan user database cukup read-only.

### Hasil (1 juta baris, PostgreSQL → Kafka → ClickHouse)

| Strategi | Perubahan baru pertama tiba | Semua data lama masuk | Throughput | Transaksi terlama di sumber |
|---|---|---|---|---|
| initial | 141 dtk | 184 dtk | ±5.400 baris/dtk | **139 dtk** |
| incremental | **6,5 dtk** | 181 dtk | ±5.500 baris/dtk | **1,6 dtk** |

- Total waktu memuat data lama hampir sama. Bedanya: dengan **incremental**, perubahan baru langsung mengalir
  dalam hitungan detik, tidak menunggu backfill selesai.
- Transaksi panjang di sumber turun dari 139 dtk ke 1,6 dtk. Transaksi panjang menahan vacuum (PostgreSQL) dan
  memperbesar risiko di database produksi.

### Kenapa lock global berbahaya (MariaDB, 1 juta baris)

Pengujian dengan mode lock lama (`minimal`, global read lock singkat di awal snapshot) sambil aplikasi terus menulis:

| | Nilai |
|---|---|
| Write ke database sumber selama snapshot | 783 |
| Latensi write median | 5 ms |
| Latensi write p99 | **12,4 dtk** |
| Latensi write terlama | **34,2 dtk** |

Artinya sebagian transaksi aplikasi sempat tertahan sampai 34 detik. Karena itu platform kini selalu memakai
snapshot **tanpa lock** untuk MySQL/MariaDB.

## Bagian 3 — Tahu ukuran tabel sebelum memilih

Scan di **Data Catalog** mengisi estimasi jumlah baris dan ukuran tabel dari metadata database, tanpa `COUNT(*)`:

| 5 juta baris | Hasil |
|---|---|
| Estimasi dari metadata | 5.000.100 baris (selisih 0,0%), ±502 MB |
| `COUNT(*)` asli | 5.000.000 baris, 60 dtk |

**Profiling** tabel besar otomatis memakai sampel 100.000 baris pertama (halaman tabel menampilkan keterangan bahwa statistik dihitung dari sampel):

| Mode | Waktu | Persentase NULL kolom `category` | Nilai unik |
|---|---|---|---|
| Penuh (5 juta baris) | 86,9 dtk | 14,29% | 13 |
| Sampel (100.000 baris) | **0,6 dtk** | 14,29% | 13 |

Pada data uji ini hasil sampel identik dengan hasil penuh, 145× lebih cepat dan jauh lebih ringan untuk database
produksi. Catatan: sampel = baris pertama, bukan acak; untuk data yang urutannya berpola, cek ulang dengan mode penuh.

## Yang belum terukur di uji ini

- **CDC 5 juta baris** dan **MariaDB mode tanpa lock**: uji gagal karena ClickHouse dan OpenSearch kehabisan
  waktu respons saat semua komponen berbagi satu laptop. Bukan hasil yang bisa dipakai, jadi tidak ditulis.
  Akan diulang di server terpisah.

## Ringkasan

- **Batch** cocok untuk laporan periodik: 5 juta baris dimuat penuh dalam ±76 dtk, inkremental 5.000 baris dalam
  1,8 dtk, asalkan watermark ditulis sebagai nilai tetap.
- **CDC incremental** cocok untuk tabel besar yang harus segar: perubahan baru tiba dalam ±6 dtk sejak pipeline
  dibuat, tanpa transaksi panjang dan tanpa lock di sumber.
- Mulai dari **Data Catalog**: estimasi ukuran tabel menentukan strategi, dan profiling bersampel menjaga database
  produksi tetap ringan.

---

Coba gratis, tanpa sales call: https://alzizan.co.id/register
Mau lihat dengan kasus tim Anda? Minta demo, atau sesi in-house gratis "Big Data & AI Tech Update" di kantor Anda:
sales@alzizan.co.id
