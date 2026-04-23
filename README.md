# Tugas 2 - Implementasi Pipeline Pemrosesan Batch
## Hadoop MapReduce vs Apache Spark pada NASA HTTP Server Log

**Mata Kuliah:** IT Platform and Infrastructure  
**Dosen:** Dr. Ir. Ferry Wahyu Wibowo, S.Si., M.Cs.  
**Program Studi:** Magister Teknik Informatika  

| NIM | Nama |
|---|---|
| 25.51.1738 | Muhammad Abiyyu Rahman |
| 25.51.1735 | Muhammad Gufron Hawaly |

---

## Deskripsi Tugas

Tugas ini mengimplementasikan dua versi pipeline pemrosesan batch untuk dataset yang sama, yaitu NASA HTTP Server Access Log. Pipeline pertama menggunakan Hadoop MapReduce dan pipeline kedua menggunakan Apache Spark dengan dua pendekatan: RDD API dan DataFrame API. Hasil eksperimen kemudian dibandingkan dari sisi waktu eksekusi, penggunaan memori, dan throughput.

---

## Dataset

**NASA HTTP Server Access Log (Juli - Agustus 1995)**

Dataset ini merupakan log akses HTTP server milik NASA Kennedy Space Center yang bersifat publik dan sering digunakan dalam penelitian big data.

| Properti | Detail |
|---|---|
| Sumber | NASA Kennedy Space Center |
| Periode | 1 Juli 1995 - 31 Agustus 1995 |
| Total Records | 3.461.612 baris |
| Format | Common Log Format (CLF) |
| Ukuran | sekitar 300 MB (gabungan Jul + Aug) |

Format tiap baris:
```
host - - [date] "METHOD /endpoint HTTP/version" status bytes
```

Contoh:
```
199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245
```

---

## Struktur Repository

```
.
README.md
notebook/
    batch_pipeline_comparison.ipynb
results/
    performance_comparison.png
    result_execution_time.csv
    result_memory_usage.csv
    result_throughput.csv
references/
    jurnal_referensi.md
```

---

## Task Analisis yang Dijalankan

Lima task analisis dijalankan secara identik pada ketiga pipeline untuk memastikan perbandingan yang adil.

| Task | Deskripsi |
|---|---|
| T1: Top Hosts | Menemukan 10 host/IP dengan request terbanyak |
| T2: Status Distribution | Menghitung distribusi HTTP status code (200, 301, 404, 500, dst) |
| T3: Daily Traffic | Menghitung total request per hari selama periode log |
| T4: Top Endpoints | Menemukan 10 URL endpoint yang paling sering diakses |
| T5: Error Rate | Menghitung persentase request dengan status 4xx dan 5xx |

---

## Hasil Eksperimen

### Ringkasan Performa Keseluruhan

| Metrik | MapReduce | Spark RDD | Spark DataFrame |
|---|---|---|---|
| Total Execution Time | 433.14 detik | 78.08 detik | 8.65 detik |
| Average Memory Peak | 5.46 MB | 0.20 MB | 0.13 MB |
| Speedup vs MapReduce | 1.00x | 5.55x | 50.05x |

### Execution Time per Task (detik)

| Task | MapReduce | Spark RDD | Spark DataFrame |
|---|---|---|---|
| T1: Top Hosts | 89.53 | 18.80 | 3.78 |
| T2: Status Distribution | 93.84 | 14.42 | 1.34 |
| T3: Daily Traffic | 83.18 | 13.07 | 1.20 |
| T4: Top Endpoints | 83.91 | 14.26 | 1.35 |
| T5: Error Rate | 82.67 | 17.53 | 0.98 |

### Grafik Perbandingan Performa

![Perbandingan Performa MapReduce vs Spark RDD vs Spark DataFrame](results/performance_comparison.png)

*Grafik menampilkan perbandingan execution time, memory peak usage, dan throughput dari ketiga pipeline pada kelima task analisis.*

---

## Analisis dan Pembahasan

### 1. Execution Time

MapReduce membutuhkan total waktu 433.14 detik untuk menyelesaikan kelima task. Hal ini disebabkan oleh cara kerja MapReduce yang bersifat disk-based, di mana setiap tahap Map, Shuffle, dan Reduce menulis hasil sementara ke disk sebelum tahap berikutnya dapat dimulai. Operasi I/O yang berulang ini menjadi bottleneck utama terutama pada dataset sebesar 3.4 juta records.

Spark RDD menyelesaikan kelima task dalam 78.08 detik, sekitar 5.55 kali lebih cepat dari MapReduce. Peningkatan ini berasal dari kemampuan Spark menyimpan data intermediate di RAM sehingga tidak perlu menulis ke disk di setiap tahap. Namun Spark RDD tetap membutuhkan waktu lebih lama dibanding DataFrame karena tidak mendapat manfaat dari optimasi otomatis Spark.

Spark DataFrame menjadi yang tercepat dengan total waktu hanya 8.65 detik, atau 50.05 kali lebih cepat dari MapReduce. Catalyst Optimizer pada Spark SQL secara otomatis mengoptimalkan execution plan, termasuk predicate pushdown, projection pruning, dan pemilihan join strategy terbaik sebelum eksekusi dimulai.

### 2. Memory Usage

MapReduce menggunakan memory rata-rata 5.46 MB per task karena menyimpan seluruh key-value pairs dalam Python dictionary di memori Python sebelum diproses. Spark RDD (0.20 MB) dan Spark DataFrame (0.13 MB) lebih efisien karena komputasi didistribusikan ke executor dan hanya hasil akhir yang dikembalikan ke driver.

Catatan penting: pengukuran memory di sini menggunakan tracemalloc yang hanya mengukur alokasi memori di sisi Python driver, bukan total memori yang digunakan oleh seluruh cluster Spark. Pada deployment cluster nyata, Spark akan menggunakan lebih banyak memori secara keseluruhan karena data di-cache di RAM worker nodes.

### 3. Throughput

Spark DataFrame menghasilkan throughput tertinggi hingga 3.5 juta records per detik pada T5 (Error Rate), dibandingkan Spark RDD sekitar 200 ribu records per detik dan MapReduce sekitar 40 ribu records per detik. Perbedaan ini konsisten di semua task dan menunjukkan keunggulan DataFrame API untuk operasi aggregasi pada data log.

### 4. Kemudahan Implementasi

Dari sisi jumlah kode yang ditulis, MapReduce membutuhkan pendekatan paling verbose karena setiap task harus mendefinisikan class mapper dan reducer secara eksplisit. Spark RDD lebih ringkas dengan functional API seperti map, filter, dan reduceByKey. Spark DataFrame adalah yang paling ringkas karena sintaksnya menyerupai SQL query dan mudah dibaca bahkan oleh orang yang tidak familiar dengan distributed computing.

---

## Kesimpulan

Berdasarkan hasil eksperimen pada dataset NASA HTTP Server Access Log dengan 3.461.612 records, diperoleh kesimpulan sebagai berikut:

1. **Spark DataFrame** adalah pilihan terbaik untuk batch processing log data dari sisi kecepatan dan efisiensi kode, dengan speedup hingga 50x dibandingkan MapReduce berkat Catalyst Optimizer.

2. **Spark RDD** cocok digunakan ketika dibutuhkan kontrol low-level atas transformasi data yang tidak tersedia di DataFrame API, dengan speedup sekitar 5.5x dibandingkan MapReduce.

3. **Hadoop MapReduce** tetap relevan pada skenario di mana dataset sangat besar melebihi kapasitas RAM cluster, karena model disk-based processing-nya lebih toleran terhadap keterbatasan memori.

4. Untuk kasus penggunaan umum seperti analisis log server, laporan harian, dan agregasi data batch, **Apache Spark dengan DataFrame API** adalah rekomendasi utama karena menggabungkan kecepatan tinggi, kemudahan implementasi, dan efisiensi resource.

---

## Cara Menjalankan

### Prasyarat

- Google Colab (direkomendasikan) atau Jupyter Notebook dengan Python 3.10+
- Koneksi internet untuk download dataset dan library

### Langkah Eksekusi

1. Buka file `notebook/batch_pipeline_comparison.ipynb` di Google Colab
2. Jalankan setiap cell secara berurutan dari Cell 1 hingga Cell 17
3. Cell 1 akan menginstall semua library yang diperlukan (pyspark, mrjob, psutil)
4. Cell 3 akan mengunduh dataset NASA HTTP Log secara otomatis
5. Hasil grafik dan CSV akan tersimpan otomatis setelah Cell 15 dan 16 selesai

### Library yang Digunakan

| Library | Versi | Fungsi |
|---|---|---|
| pyspark | 3.5.0 | Spark RDD dan DataFrame engine |
| mrjob | latest | Simulasi Hadoop MapReduce |
| psutil | latest | Monitoring memory usage |
| pandas | latest | Tabel dan analisis data |
| matplotlib | latest | Visualisasi grafik |

---

## Referensi Jurnal

**[1]** Abdalla, H. B., Kumar, Y., Zhao, Y., and Tosi, D. (2025). A Comprehensive Survey of MapReduce Models for Processing Big Data. *Big Data and Cognitive Computing*, 9(4), 77. DOI: https://doi.org/10.3390/bdcc9040077

**[2]** Gabdullin, M. T., et al. (2024). Comparative Analysis of Hadoop and Spark Performance for Real-time Big Data Smart Platforms Utilizing IoT Technology in Electrical Facilities. *Journal of Electrical Engineering and Technology*, 19, 4595-4606. DOI: https://doi.org/10.1007/s42835-024-01937-1

**[3]** Empirical Evaluation of Big Data Stacks: Performance and Design Analysis of Hadoop, Modern, and Cloud Architectures. (2026). *Big Data and Cognitive Computing*, 10(1), 7. DOI: https://doi.org/10.3390/bdcc10010007

**[4]** Theodorakopoulos, L., Karras, A., and Krimpas, G. A. (2025). Optimizing Apache Spark MLlib: Predictive Performance of Large-Scale Models for Big Data Analytics. *Algorithms*, 18(2), 74. DOI: https://doi.org/10.3390/a18020074

---

*Tugas 2 IT Platform and Infrastructure - Magister Teknik Informatika*
