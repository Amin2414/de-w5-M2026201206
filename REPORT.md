# Hesabat — Həftə 5: PySpark, skew və data lake

**Amin İsmayılov** · ID **M2026201206** · qrup **M656a2**
AzTU — Python ilə Data Mühəndisliyi (magistr)
Repo: <https://github.com/Amin2414/de-w5-M2026201206>

> Bütün rəqəmlər bu maşında, bu repo-dakı `src/w5_pipeline.py` skriptinin bir bütöv icrası ilə alınıb
> (`reports/measurements.json`, `logs/w5.log`). Ölçmə qaydası: hər variant üçün **1 qızdırma (warmup) + 3 ölçülmüş icra**,
> hər təkrar üçün **təzə DataFrame** qurulur, cədvəllərdə **median** göstərilir.

---

## 0. Qısa xülasə

| Addım | Nəticə |
|---|---|
| Dataset (ID `2026201206`) | 5,079,458 sətir, 3 Parquet faylı (yanvar–mart 2026), 84 gün, 126 zona |
| 1. Hazırlıq | `rdd.getNumPartitions()` = **12**, sxem: `trip_id bigint, pickup_ts timestamp_ntz, pickup_zone bigint, distance_km double, fare double, payment string` |
| 2. Təmizləmə | **10,205** etibarsız gediş atıldı (0.2009 %), qaldı **5,069,253**; `'CARD '` → `'card'`; **Python UDF yoxdur** |
| 3. Join | Broadcast (DF **0.981 s**, SQL **0.797 s**) SortMergeJoin-dan (**2.170 s**) **2.21×** sürətli; 1008 sətir = 12 rayon × 84 gün |
| 4. Skew | Hot zona **24** — 2,103,680 gediş = **41.50 %** (2-ci zonadan 87.5× çox); 200 task-lıq stage-də max task **513 ms**, median **36 ms** (14.2×) |
| Salting (N=16) | Nəticə eynidir (126 zona); 16 partition + AQE off: **1.640 s → 0.723 s (2.27×)**, max task **791 → 310 ms**; 200 partition + AQE off: **əksinə, 3× yavaş** |
| 5. `shuffle.partitions` | 200 → 8: AQE on **0.839 → 0.494 s**, AQE off **0.943 → 0.362 s** |
| 5. `cache()` | 2 aqreqasiya üçün **özünü doğrultmur**: cache qurma 6.6–8.2 s, qənaət 0.09–1.22 s/raund → zərərsizlik 70 / 7 raund |
| 6. Lake | 84 qovluq (`trip_day=…`), 84 Parquet faylı (1/gün), yazma 5.465 s; pruning: 12 → **1** partition, filtr vaxtı **0.058 s** |
| 6. DuckDB | Xam 5M sətirdə eyni aqreqasiya **0.208 s** vs Spark **0.981 s** → DuckDB **4.72×** sürətli; nəticələr eyni |

---

## 1. Maşın və mühit

| Göstərici | Dəyər |
|---|---|
| CPU | **13th Gen Intel(R) Core(TM) i5-1335U** — **10 fiziki / 12 məntiqi nüvə** |
| RAM | **7.6 GB** |
| OS | Windows 11 (10.0.26300) |
| Python | 3.12.10 |
| Spark | PySpark **3.5.5** (`pip`), Java 1.8.0_503 (Oracle) |
| DuckDB | 2.0.1 |
| Spark sessiyası | `appName("w5_M2026201206")`, `master("local[*]")`, `spark.driver.memory=3g`, UI `:4040` |
| Default konfiqurasiya | `spark.sql.shuffle.partitions=200`, `spark.sql.adaptive.enabled=true` |
| Sessiyanın qurulması | **4.778 s** (JVM + SparkContext) |
| Bütün pipeline (6 addım) | **194.0 s** (10:33:47 → 10:37:01) |

**Ölçmə qaydası və niyə belədir.** İlk cəhdlərdə eyni DataFrame obyekti təkrar `collect()` ediləndə Spark 3.5-in AQE-si
əvvəlki icradan materiallaşmış shuffle stage-lərini (`TableCacheQueryStage`) təkrar istifadə edirdi və vaxtlar 0.05–0.1 s kimi
görünürdü. Ona görə `run_timed()` hər təkrar üçün `builder()` funksiyası ilə **yeni DataFrame** qurur; `spark.conf` dəyişiklikləri
də DataFrame qurulmazdan əvvəl edilir. Hər nəticə `reports/measurements.json`-da xam run-larla (`runs_s`) saxlanılır.

**Windows əlavəsi.** Spark Windows-da Hadoop fayl sistemi üçün `winutils.exe` tələb edir; `scripts/setup_windows.ps1`
`tools/hadoop/bin/`-ə `winutils.exe` və `hadoop.dll` endirir, `src/w5_pipeline.py` isə `HADOOP_HOME` və `PATH`-i özü qurur.

---

## 2. Dataset (ID `2026201206`)

```powershell
cd data
python ..\scripts\gen_w5.py 2026201206
```

Nəticə (repo-ya commit olunmur, `.gitignore`-dadır):

- `data/trips_2026201206/month=01.parquet` (1,998,435 sətir), `month=02.parquet` (1,561,915), `month=03.parquet` (1,519,108)
- `data/zones_2026201206.csv` — 126 zona (`zone_id:int, district:string`)

Generatorun ID-dən çıxardığı xüsusiyyətlər: `n_zones = 120 + 2026201206 % 80 = 126`, `hot_share = 0.35 + 6/100 = 0.41`,
hot zona = `Random(2026201206).integers(1, 127)` = **24**. Hər ay 28 gün, 3 ay = **84 gün**.

---

## 3. Addım 1 — Hazırlıq

| Göstərici | Dəyər |
|---|---|
| Sətir sayı | **5,079,458** (`count()` 1.071 s) |
| Fayl sayı | 3 Parquet (+ 1 CSV) |
| `trips.rdd.getNumPartitions()` | **12** (`defaultParallelism` = 12, yəni 12 məntiqi nüvə) |
| Sxem | `struct<trip_id:bigint,pickup_ts:timestamp_ntz,pickup_zone:bigint,distance_km:double,fare:double,payment:string>` |
| Aylar | 2026-01: 1,998,435 · 2026-02: 1,561,915 · 2026-03: 1,519,108 |
| Gün sayı | **84** |
| Zonalar | 126 |

Qeyd: 3 fayl 12 partition-a bölünür — Spark Parquet fayllarını row group sərhədlərinə görə hissələrə (split) bölür, ona görə
partition sayı fayl sayından çoxdur və `local[*]`-da 12 nüvənin hamısı işlədilir.

Ekran görüntüsü: `screenshots/03_prep.png`.

---

## 4. Addım 2 — Təmizləmə (Python UDF yoxdur)

### 4.1. Ödəniş yazılışları

| Xam dəyər | Say | Qayda sonrası |
|---|---:|---|
| `cash` | 1,269,176 | `cash` |
| `app` | 1,270,707 | `app` |
| `card` | 1,269,744 | `card` |
| `CARD ` (sonda boşluq, böyük hərf) | 1,269,831 | `card` |

Təmizləmədən sonra: **cash 1,266,636 · app 1,268,132 · card 2,534,485** (naməlum dəyər qalmadı).
Qayda: `F.lower(F.trim(F.col("payment")))` → `payment_norm` sütunu. `'CARD '` ilə `'card'` birləşir, cəmi 2,534,485 = 1,269,744 + 1,269,831 − (atılan sətirlər).

### 4.2. Etibarsız gedişlər

| Qayda | Sətir sayı |
|---|---:|
| `fare < 0` | 10,189 |
| `distance_km <= 0` | 16 |
| `fare < 0` **və ya** `distance_km <= 0` (birlikdə) | **10,205** |
| Açar sütunlarda `NULL` (`trip_id`, `pickup_ts`, `pickup_zone`, `payment`, `fare`, `distance_km`) | 0 |

- Qayda 1 (etibarsız gediş): `fare > 0 AND distance_km > 0 AND pickup_ts IS NOT NULL AND pickup_zone IS NOT NULL AND payment IS NOT NULL` — əks halda sətir atılır.
- Qayda 2 (ödəniş): `lower(trim(payment))` → `card` / `cash` / `app`.
- **Atılan: 10,205 (0.2009 %) → qalan təmiz sətir: 5,069,253.**
- Yalnız `pyspark.sql.functions` (`F.when`, `F.lower`, `F.trim`, `F.to_date`, `F.col`) — **Python UDF yoxdur**.
- `clean` DataFrame-i `MEMORY_AND_DISK` ilə cache-lənir (`count()` ilə materiallaşdırma 6.621 s).

Ekran görüntüsü: `screenshots/04_clean.png`.

---

## 5. Addım 3 — Broadcast join və Spark SQL

Tapşırıq: hər **rayon × gün** üçün gediş sayı, gəlir (`SUM(fare)`), orta məsafə (`AVG(distance_km)`).
`zones` cədvəli 126 sətirdir, `clean` 5,069,253 sətir.

| Variant | Join tipi (explain) | 3 run (s) | Median (s) |
|---|---|---|---:|
| DataFrame API + `F.broadcast(zones)` | `BroadcastHashJoin Inner BuildRight` | 1.298, 0.917, 0.981 | **0.981** |
| Spark SQL + `/*+ BROADCAST(z) */` | `BroadcastHashJoin Inner BuildRight` | 0.790, 0.802, 0.797 | **0.797** |
| Broadcast-sız (`autoBroadcastJoinThreshold=-1`) | `SortMergeJoin Inner` | 2.170, 2.198, 2.118 | **2.170** |

- **Broadcast / SMJ = 2.21×** (median 0.981 s vs 2.170 s).
- Hər üç variantın nəticəsi eynidir: `df_equals_sql = True`, `df_equals_non_broadcast = True`, 1008 sətir = 12 rayon × 84 gün.
- Ən yüksək gəlirli gün: `rayon_1`, `2026-01-04` — 32,659 gediş, 213,204.37 gəlir.
- Planlarda nə görünür (`reports/explain/`):
  - broadcast: `BroadcastExchange (HashedRelationBroadcastMode(...))` + `BroadcastHashJoin Inner BuildRight`, bir `Exchange` (yalnız aqreqasiya üçün);
  - SMJ: hər iki tərəf üçün `Exchange` + `SortMergeJoin Inner`, sonra aqreqasiya üçün daha bir `Exchange` (cəmi 3 exchange) — 5M sətri həm shuffle, həm də sort etmək lazım gəlir.
- Spark SQL-un DataFrame-dən bir az sürətli görünməsi (0.797 vs 0.981 s) planın eyni olması fonunda ölçmə səs-küyüdür
  (hər ikisi `BroadcastHashJoin`-dır); vacib olan broadcast-in SMJ-dan 2.2× sürətli olmasıdır.
- Plan faylları: `reports/explain/step3_broadcast.txt`, `step3_sql.txt`, `step3_nobroadcast.txt` (+ `*_executed.txt` icra planları, `step3_query.sql`).

Ekran görüntüsü: `screenshots/05_join.png`, Spark UI: `screenshots/ui_08_broadcast_stage.png`.

---

## 6. Addım 4 — Skew və salting

### 6.1. Hot zona və payı

`clean.groupBy("pickup_zone").agg(count, sum(fare), avg(distance_km))` — 126 zona, cəmi 5,069,253 gediş, median **0.457 s**.

| Sıra | Zona | Gediş | Pay |
|---:|---:|---:|---:|
| 1 | **24** | **2,103,680** | **41.50 %** |
| 2 | 31 | 24,034 | 0.47 % |
| 3 | 12 | 24,029 | 0.47 % |
| 4 | 25 | 24,022 | 0.47 % |
| 5 | 41 | 24,021 | 0.47 % |

Hot zona (24) ikinci zonadan **87.5×** çoxdur; gəliri 13,672,762.02-dir.

### 6.2. Skew-i Spark UI-da görünən etmək

Adi `groupBy(zone).agg(...)` planında Spark map tərəfdə **qismən aqreqasiya** (partial `HashAggregate`) edir: hər map partition
öz zonası üzrə cəmi 126 sətir çıxarır, ona görə reduce tərəfdə hot zona heç bir task-ı partlatmır (12 task-lıq map stage: median 404 ms,
max 497 ms; son yığım 1 task). Yəni bu sorğuda skew **gizlənir**.

Skew-i açmaq üçün eyni məntiqi aqreqasiya `clean.repartition("pickup_zone")` + `groupBy("pickup_zone")` şəklində işlədilir
(və `spark.sql.adaptive.enabled=false`, `shuffle.partitions=200`): `repartition` bütün 5M sətri zona üzrə hash-partition edir,
hot zonanın 2.1M sətri **bir** partition-a düşür və həmin task həm yazma, həm oxuma mərhələsində qalan 199 task-dan qat-qat uzun çəkir.

**Reduce stage (200 task, `reports/skew_tasks.json`, Spark UI stage 123):**

| min | median | p90 | max | max / median |
|---:|---:|---:|---:|---:|
| 11 ms | 36 ms | 69 ms | **513 ms** | **14.2×** |

Histoqram (ms): 0–20 → 32 task · 20–50 → 103 · 50–100 → 60 · 100–200 → 4 · 200–400 → 0 · 400+ → **1 task** (513 ms).
Ən uzun 5 task: 115, 122, 135, 135, **513** ms. Həmin task 22.5 MiB / **2,103,680 sətir** oxuyub — bu, hot zonanın özüdür
(Spark UI stage 123 səhifəsində `Shuffle Read Size / Records` sütununun max-ı: 22.5 MiB / 2103680).

### 6.3. Salting ilə iki mərhələli aqreqasiya

```python
salt = F.pmod(F.xxhash64("trip_id"), F.lit(16))
# 1-ci mərhələ: (pickup_zone, salt) üzrə count / sum(fare) / sum(distance_km)
# 2-ci mərhələ: pickup_zone üzrə sum(trips), sum(revenue_sum), sum(dist_sum)/sum(trips)
```

Hot zonanın 2.1M sətri 16 fərqli salt dəyəri ilə 16 ayrı (zone, salt) açarına bölünür — bir task əvəzinə 16 task işləyir.
**Nəticə tam eynidir:** 126 zonanın `(trips, revenue, avg_distance_km)` üçlükləri plain variantla üst-üstə düşür (`results_equal = True`).

**Müqayisə (median, 3 run):**

| Konfiqurasiya | Plain | Salted (N=16) | Nəticə | Plain max task | Salted max task |
|---|---:|---:|---:|---:|---:|
| AQE **off**, `shuffle.partitions=200` | 1.753 s | 5.303 s | **0.33×** (salted 3× yavaş) | 513 ms | 366 ms |
| AQE **off**, `shuffle.partitions=16` | 1.640 s | **0.723 s** | **2.27× sürətli** | 791 ms | **310 ms** (2.55× az) |
| AQE **on**, `shuffle.partitions=200` | 0.957 s | **0.653 s** | **1.47× sürətli** | — | — |

Şərh:

- **16 partition + AQE off** — salting öz işini görür: max task 791 → 310 ms, ümumi vaxt 2.27× azalır. Burada hər iki variantda
  shuffle fayl sayı azdır (16×16), ona görə salting-in əlavə exchange-i (3 exchange: map partial → (zone,salt) → zone) ucuz başa gəlir.
- **200 partition + AQE off** — salting **əksinə yavaşladır**: salted plan 3 exchange edir və hər exchange 200×200 = 40,000 kiçik shuffle
  faylı yaradır; fayl sistemi xərci task qazancını üstələyir. Bu, "salting həmişə sürətləndirir" fikrinin yanlış olduğunu göstərir:
  salting **shuffle.partitions** düzgün seçildikdə (nüvə sayına uyğun, burada 16) faydalıdır.
- **AQE on, 200** — AQE özü coalesce edib kiçik partition-ları birləşdirir, ona görə salted 1.47× sürətlidir, amma fərq AQE off + 16-dakı qədər
  dramatik deyil.

Ekran görüntüləri: `screenshots/06_skew.png` (cədvəl + histoqram), Spark UI: `screenshots/ui_06_skew_stage.png` (stage 123 — 200 task,
median 15 ms, max 0.5 s, 22.5 MiB / 2,103,680 sətir oxuyan task) və `screenshots/ui_07_salted_stage.png` (stage 134 — salted, 200 task,
median 0.2 s, max 0.3 s, hər task 12–156 sətir).

### 6.4. Maraqlı müşahidə: `F.spark_partition_id()`

Cache-lənmiş `clean` üzərində `groupBy(F.spark_partition_id()).count()`: **6 partition**, sətir sayı 469,575 … 1,046,490.
Yəni AQE coalesce nəticəsində 12 partition-dan 6-sı qalıb, amma sətirlər bərabər paylanmayıb (2.2× fərq) — partition sayını
təxmin etmək əvəzinə ölçmək lazımdır.

---

## 7. Addım 5 — Performans parametrləri

### 7.1. `spark.sql.shuffle.partitions`: 200 vs 8

Eyni sorğu (rayon × gün aqreqasiyası, broadcast join), hər run təzə DataFrame, median (3 run):

| AQE | 200 partition | 8 partition | Qazanc |
|---|---:|---:|---:|
| `true` | 0.839 s (0.839, 0.814, 0.968) | **0.494 s** (0.494, 0.608, 0.411) | **1.70×** |
| `false` | 0.943 s (0.864, 0.946, 0.943) | **0.362 s** (0.312, 0.363, 0.362) | **2.60×** |

Şərh: maşında 12 məntiqi nüvə var, məlumat isə 5M sətir (~77 MB Parquet). 200 shuffle partition hər biri cəmi ~25 min sətir olan
200 kiçik task və 200×200 shuffle faylı deməkdir; 8 partition isə hər task-a ~630 min sətir verir və task planlaşdırma / fayl açma
xərcini azaldır. `local[*]` mühitində 8 (və ya 16) 200-dən qat-qat münasibdir; AQE açıq olduqda fərq bir az azalır, çünki AQE
kiçik partition-ları özü birləşdirir, amma yenə də 200-ün xərci qalır.

### 7.2. `cache()` ilə və onsuz — eyni DataFrame-dən iki aqreqasiya

Baza: xam Parquet oxu → filtr (`fare > 0`, `distance_km > 0`, null yox) → `payment_norm = lower(trim(payment))`, `trip_day = to_date(pickup_ts)`.
İki aqreqasiya: (1) `payment_norm` üzrə gediş sayı + gəlir, (2) `pickup_zone` üzrə gediş sayı + orta məsafə.
Hər raundda hər iki aqreqasiya təzə DataFrame ilə qurulur (cache-siz halda baza hər dəfə yenidən oxunur).
`clean` cache-i testdən əvvəl `unpersist(blocking=True)` + `clearCache()` ilə boşaldılır.

| AQE | Variant | 3 raund (s) | Median (s) | Cache qurma (s) | Qənaət (s/raund) | Zərərsizlik (raund) |
|---|---|---:|---:|---:|---:|---:|
| `true` | cache() olmadan | 1.596, 1.243, 1.202 | 1.243 | — | — | — |
| `true` | cache() ilə | 1.613, 1.149, 1.141 | 1.149 | 6.572 | 0.094 | **69.9** |
| `false` | cache() olmadan | 3.358, 2.964, 2.567 | 2.964 | — | — | — |
| `false` | cache() ilə | 1.465, 1.743, 1.806 | 1.743 | 8.170 | 1.221 | **6.7** |

Nəticələr eynidir (`results_equal = True`), cache-lənən sətir sayı 5,069,253.

**Nəticə və əsaslandırma.**

- **İki aqreqasiya üçün `cache()` özünü doğrultmur.** Cache qurmağın özü 6.6–8.2 s çəkir (5M sətri oxumaq + filter + `lower/trim` + `to_date`
  + yaddaşa yazmaq). Cache-siz halda hər raundda iki aqreqasiya cəmi 1.2–3.0 s çəkir; cache ilə qənaət AQE açıqda cəmi 0.09 s/raund,
  AQE bağlıda 1.22 s/raund olur. Yəni cache qurma xərci özünü **AQE açıqda ~70 raunddan, AQE bağlıda ~7 raunddan** sonra çıxarır.
  İki aqreqasiyalıq iş üçün bu, xalis itkidir (cəmi vaxt: AQE on 6.57 + 1.15 = 7.72 s vs 1.24 s; AQE off 8.17 + 1.74 = 9.91 s vs 2.96 s).
- **Niyə qənaət kiçikdir?** Çünki Parquet sütunlu (columnar) formatdır və 5M sətir üçün yalnız 6 sütunun 4-ü oxunur; filtr və
  `lower/trim`/`to_date` əməliyyatları çox ucuzdur. Cache isə sətirləri deserializasiya edilmiş formada saxlayır və `InMemoryRelation`
  ətrafında AQE-nin `TableCacheQueryStage` əlavəsi var — AQE açıqda qazanc demək olar ki, yox olur.
- **Nə vaxt cache lazımdır?** Eyni baza üzərində çoxsaylı (7+ AQE off, 70+ AQE on) aqreqasiya/iterativ ML dövrü olduqda, yaxud baza
  bahalı hesablamadan (mürəkkəb join, regex, UDF) sonra gələndə. Tək-iki sorğu üçün cache əlavə yaddaş və vaxt itkisidir.
- Qeyd: təkrar icralarda rəqəmlər ±0.1–0.5 s dəyişir (əvvəlki run-da AQE on üçün qənaət 0.52 s/raund, zərərsizlik 13 raund alınmışdı) —
  yəni AQE açıqda cache-in qazancı sabit deyil, amma nəticə eynidir: 2 aqreqasiya üçün cache qurma xərci çıxmır.

Ekran görüntüsü: `screenshots/07_perf.png`.

---

## 8. Addım 6 — Data lake və DuckDB müqayisəsi

### 8.1. Gün üzrə partitionlanmış Parquet

```python
agg.select("district", "trip_day", "trips", "revenue", "avg_distance_km") \
   .write.mode("overwrite").partitionBy("trip_day").parquet("data/lake/district_day")
```

| Göstərici | Dəyər |
|---|---|
| Yazma vaxtı | **5.465 s** |
| Qovluq sayı | **84** (`trip_day=2026-01-01` … `trip_day=2026-03-28`) |
| Parquet fayl sayı | **84** (hər gündə **1** fayl) |
| Bütün fayllar (`.crc` + `_SUCCESS` daxil) | 170 |
| Lake sətir sayı | 1008 (12 rayon × 84 gün) |
| Partition açarı | `trip_day` (niyə — `DECISIONS.md`, Qərar 3) |

### 8.2. Partition pruning

Sorğu: `spark.read.parquet("data/lake/district_day").filter(col("trip_day") == "2026-02-14")`

- Plan (`reports/explain/step6_pruning.txt`):
  `PartitionFilters: [isnotnull(trip_day#18723), (trip_day#18723 = 2026-02-14)]`, `ReadSchema` yalnız 4 sütun, `Location: InMemoryFileIndex [.../data/lake/district_day]`.
- **Sübut:** lake-in default oxunuşu `rdd.getNumPartitions()` = 12, filtrdən sonra = **1**; yəni Spark yalnız bir günün faylını oxuyur.
  Nəticə: 12 sətir, `trip_day=2026-02-14` qovluğunda 1 Parquet faylı.
- Spark vaxtı (3 run): 0.087, 0.042, 0.058 s → median **0.058 s**.
- Qeyd: `inputFiles()` pruning-i göstərmir (plan qurulanda hələ 84 fayl qaytarır) — ona görə sübut kimi plan + partition sayı istifadə olunub.

### 8.3. DuckDB ilə müqayisə (eyni nəticə, öz ölçmələrimiz)

| Sorğu | DuckDB 3 run (s) | DuckDB median (s) | Spark median (s) | Nisbət |
|---|---:|---:|---:|---:|
| Xam 5M sətir: rayon × gün aqreqasiyası (join + filtr + groupBy) | 0.518, 0.187, 0.208 | **0.208** | 0.981 (broadcast, Addım 3) | DuckDB **4.72×** sürətli |
| Xam 5M sətir: bir gün (`2026-02-14`) üzrə rayon aqreqasiyası | 0.124, 0.127, 0.097 | **0.124** | — | — |
| Lake-dən bir gün (yalnız 1 fayl) | 0.050, 0.047, 0.049 | **0.049** | 0.058 (pruning ilə) | təxminən bərabər |

- DuckDB `read_parquet('data/trips_2026201206/*.parquet')` + `read_csv_auto('data/zones_2026201206.csv')` ilə xam faylları birbaşa oxuyur;
  SQL faylları: `reports/explain/step6_duckdb.sql`, `step6_duckdb_day.sql`.
- **Nəticələr eynidir:** DuckDB `trips = 5,069,253`, `revenue = 32,948,153.34`; Spark `trips = 5,069,253`, `revenue = 32,948,153.34` (`duckdb_equals_spark = True`).
- **Spark lazım idimi?** Bu həcm üçün **xeyr**: 5M sətir (~77 MB Parquet) tək maşının yaddaşına rahat sığır, DuckDB eyni nəticəni
  0.2 s-də (Spark-ın 0.98 s-inə qarşı) və **heç bir sessiya qurma xərci olmadan** verir. Spark-ın özü bu pipeline-da:
  sessiya qurulması 4.778 s + bütün addımlar 194 s; JVM, shuffle və UI xərcləri tək maşında 5M sətir üçün əsas xərcdir.
  Spark yalnız o zaman haqlıdır ki: data tək maşına sığmır (TB-lar), klasterə paylanmalıdır, mürəkkəb transformasiya/ML/streaming
  və ya lakehouse ekosistemi (Delta/Iceberg, Hive metastore, orkestrasiya) lazımdır. Tapşırıq Spark-ı tələb etdiyi üçün hər iki alət
  qurulub və müqayisə real ölçmələrlə göstərilib: **kiçik/tək maşın data üçün DuckDB, paylanmış/böyük data üçün Spark**.

Ekran görüntüsü: `screenshots/08_lake.png`.

---

## 9. Maraqlı məsləhətlər (sınanıb, bir cümlə dərs)

1. **`df.explain("formatted")`** — planı ağac şəklində, `BroadcastHashJoin` / `SortMergeJoin`, `Exchange` sayı və `PartitionFilters` ilə göstərir.
   *Dərs: optimallaşdırmaya başlamazdan əvvəl planı oxumaq ilk addımdır.*
2. **`F.spark_partition_id()`** — cache-lənmiş DataFrame-in real partition paylanmasını göstərir (6 partition, 469,575 … 1,046,490 sətir).
   *Dərs: partition sayını və balansını təxmin etmək əvəzinə ölçmək lazımdır.*
3. **`spark.sparkContext.setJobDescription(...)`** — Spark UI-da hər addımın adı görünür (`ui_01_jobs.png`).
   *Dərs: ölçmələri etiketləmək sonradan UI-də və log-da analizi xeyli asanlaşdırır.*
4. **AQE-ni söndürmək (`spark.sql.adaptive.enabled=false`)** — 200 partition ilə 200×200 shuffle faylı yaranır və hər şey yavaşlayır;
   eyni iş 8–16 partition-la 2–3× sürətli olur. *Dərs: default `shuffle.partitions=200` hər maşın üçün optimal deyil.*
5. **DuckDB ilə müqayisə** — 5M sətirdə eyni aqreqasiya DuckDB-də 0.208 s, Spark-da 0.981 s (4.72×). *Dərs: aləti data həcminə və məqsədə görə seçmək lazımdır.*
6. **"16 nüvəli maşın olsaydı?"** — bu maşında 10 fiziki / 12 məntiqi nüvə var; 16 nüvədə `shuffle.partitions` 8 əvəzinə ~16 (və ya 2–3× nüvə)
   seçilərdi, amma bu datasetdə dar boğaz CPU deyil, JVM/shuffle/planlaşdırma xərcidir (200 partition-la 8-in fərqi 1.7–2.6×, halbuki nüvə sayı 1.33× artır).
   *Dərs: nüvə sayını artırmaq avtomatik sürət demək deyil — əvvəlcə dar boğazı ölçmək lazımdır.*
7. **AQE stage reuse (əlavə kəşf)** — eyni DataFrame obyektini təkrar `collect()` edəndə Spark 3.5 əvvəlki shuffle stage-lərini təkrar istifadə edir və
   vaxt 0.05–0.1 s kimi görünür. *Dərs: düzgün benchmark üçün hər run təzə DataFrame ilə qurulmalıdır.*

---

## 10. Təkrar istehsal

```powershell
# 1) Asılılıqlar (Python 3.12, Java 8+)
python -m pip install -r requirements.txt

# 2) Windows-da Hadoop winutils (bir dəfə)
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\setup_windows.ps1

# 3) Dataset (ID ilə)
cd data; python ..\scripts\gen_w5.py 2026201206; cd ..

# 4) Bütün 6 addım (ölçmələr -> reports/measurements.json, planlar -> reports/explain/, log -> logs/w5.log)
$env:PYTHONIOENCODING = "utf-8"
python -u -m src.w5_pipeline

# 5) Yalnız seçilmiş addımlar / Spark UI-ı açıq saxlamaq
python -u -m src.w5_pipeline --steps 1,2
python -u -m src.w5_pipeline --hold 600     # Spark UI http://localhost:4040

# 6) Köməkçi skriptlər
python scripts\show_measurements.py         # bütün cədvəllər
python scripts\skew_tasks.py                # task müddəti histoqramı
python scripts\capture_ui.py                # Spark UI ekran görüntüləri (--hold rejimində)
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\capture_shots.ps1   # terminal görüntüləri
```

## 11. Repo strukturu

```
de-w5-M2026201206/
├── src/w5_pipeline.py            # 6 addım, ölçmələr, explain, DuckDB müqayisəsi
├── scripts/
│   ├── gen_w5.py                 # dataset generatoru (tapşırıqla verilib)
│   ├── setup_windows.ps1         # winutils.exe + hadoop.dll
│   ├── show_measurements.py      # measurements.json -> cədvəllər
│   ├── skew_tasks.py             # skew_tasks.json -> histoqram
│   ├── capture_ui.py             # Spark UI görüntüləri (REST + Brave CDP)
│   └── capture_shots.ps1         # terminal görüntüləri (whoami + tarix + ID)
├── reports/
│   ├── measurements.json         # bütün xam ölçmələr (runs_s, median, stage-lər)
│   ├── skew_tasks.json           # 200 task-ın müddətləri
│   ├── ui_stages.json            # UI görüntüləri üçün stage/job id-ləri
│   └── explain/                  # step3_*.txt, step3_query.sql, step6_pruning.txt, step6_duckdb*.sql
├── logs/w5.log                   # son icranın tam loqu
├── screenshots/                  # 9 terminal + 8 Spark UI görüntüsü
├── REPORT.md · DECISIONS.md · AI_USAGE.md · README.md
├── requirements.txt · .gitignore
└── data/, tools/                 # git-ə daxil deyil (generator + setup ilə bərpa olunur)
```

### Ekran görüntüləri

| Fayl | Nə göstərir |
|---|---|
| `screenshots/01_env_id.png` | `whoami`, tarix, ID/qrup, maşın (CPU/RAM), repo faylları |
| `screenshots/02_gen_data.png` | Dataset generasiyası və fayllar |
| `screenshots/03_prep.png` | Addım 1: sətir sayı, partition sayı, sxem |
| `screenshots/04_clean.png` | Addım 2: ödəniş yazılışları, etibarsız gedişlər, təmiz sətir |
| `screenshots/05_join.png` | Addım 3: broadcast / SQL / SMJ vaxtları, join tipləri |
| `screenshots/06_skew.png` | Addım 4: hot zona, payı, salting müqayisəsi, task histoqramı |
| `screenshots/07_perf.png` | Addım 5: shuffle.partitions 200 vs 8, cache() cədvəli |
| `screenshots/08_lake.png` | Addım 6: lake, pruning planı, DuckDB müqayisəsi |
| `screenshots/09_git_log.png` | Git commit tarixçəsi |
| `screenshots/ui_01_jobs.png` | Spark UI Jobs — `w5_M2026201206`, addım etiketləri |
| `screenshots/ui_02_stages.png` | Spark UI Stages |
| `screenshots/ui_03_sql.png` | Spark UI SQL / DataFrame sorğuları |
| `screenshots/ui_04_environment.png` | Spark UI Environment — `spark.app.name = w5_M2026201206` |
| `screenshots/ui_05_executors.png` | Spark UI Executors |
| `screenshots/ui_06_skew_stage.png` | Skew stage 123 — 200 task, median 15 ms, max 0.5 s, 22.5 MiB / 2,103,680 sətir |
| `screenshots/ui_07_salted_stage.png` | Salted stage 134 — 200 task, median 0.2 s, max 0.3 s |
| `screenshots/ui_08_broadcast_stage.png` | Broadcast join stage (Addım 3) |
