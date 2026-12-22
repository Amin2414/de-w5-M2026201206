# Qərarlar (DECISIONS) — Həftə 5, ID M2026201206

Bu sənəddə layihə boyu verilən əsas texniki qərarlar, hər biri üçün **rədd edilən alternativ** və **səbəb** göstərilib.
Rəqəmlər `reports/measurements.json` və `logs/w5.log`-dandır (1 warmup + 3 run, median).

---

## Qərar 1 — `spark.sql.shuffle.partitions`: 8 (və salting müqayisəsində 16) — default 200 deyil

- **Qərar:** pipeline-ın işçi konfiqurasiyası `shuffle.partitions = 16` (salting müqayisəsi) və tövsiyə olunan dəyər **8** (12 məntiqi nüvə üçün);
  `200` yalnız tapşırıq tələb etdiyi müqayisə üçün saxlanılır.
- **Rədd edilən alternativ:** Spark-ın default dəyəri `200`.
- **Səbəb (ölçmə):** eyni rayon × gün aqreqasiyası, 3 run medianı:

  | AQE | 200 | 8 | Qazanc |
  |---|---:|---:|---:|
  | `true` | 0.839 s | **0.494 s** | 1.70× |
  | `false` | 0.943 s | **0.362 s** | 2.60× |

  Maşında 12 məntiqi nüvə, data isə 5M sətir / ~77 MB Parquet-dir. 200 partition hər biri ~25 min sətirlik 200 kiçik task və
  200×200 shuffle faylı yaradır; 8 partition isə hər task-a ~630 min sətir verir. `local[*]` üçün 8–16 optimaldır, 200 isə
  klaster üçün nəzərdə tutulmuş default-dur və burada yalnız əlavə planlaşdırma / fayl xərcidir.
- **Nəticə:** 200-ə nisbətən 1.7–2.6× sürət; salting testində də 16 partition seçildiyi üçün salting-in faydası görünə bildi (Qərar 4).

---

## Qərar 2 — Join strategiyası: **broadcast hash join** (`F.broadcast` / `/*+ BROADCAST */`), sort-merge join deyil

- **Qərar:** `zones` (126 sətir) `clean` (5.07M sətir) ilə birləşdirilərkən kiçik tərəf açıq şəkildə broadcast edilir;
  Spark SQL variantında `/*+ BROADCAST(z) */` hint-i istifadə olunur.
- **Rədd edilən alternativ:** `spark.sql.autoBroadcastJoinThreshold = -1` ilə **sort-merge join** (SMJ).
- **Səbəb (ölçmə):**

  | Variant | Join tipi (explain) | Median | Nisbət |
  |---|---|---:|---:|
  | DataFrame + broadcast | `BroadcastHashJoin Inner BuildRight` | **0.981 s** | 1× |
  | Spark SQL + `BROADCAST` hint | `BroadcastHashJoin Inner BuildRight` | **0.797 s** | ~1× |
  | Broadcast-sız (SMJ) | `SortMergeJoin Inner` | 2.170 s | 2.21× yavaş |

  SMJ planında hər iki tərəf üçün `Exchange` + `SortMergeJoin` + aqreqasiya üçün daha bir `Exchange` (3 exchange) var:
  5M sətri həm shuffle, həm də sort etmək lazımdır. Broadcast-də isə 126 sətirlik `zones` hər executor-a kiçik hash cədvəli kimi
  göndərilir, böyük tərəf heç shuffle olunmur. 126 sətir `autoBroadcastJoinThreshold`-dan (default 10 MB) qat-qat kiçikdir,
  ona görə bu, həm də Spark-ın özünün seçəcəyi plandır; hint yalnız planı açıq təsdiqləyir.
- **Nəticə:** 2.21× sürət və daha sadə plan; hər üç variantın nəticəsi eynidir (1008 sətir, `DF == SQL == SMJ`).

---

## Qərar 3 — Data lake partition açarı: **`trip_day`** (gün üzrə), başqa açar deyil

- **Qərar:** nəticə cədvəli (rayon × gün, 1008 sətir) `partitionBy("trip_day")` ilə Parquet kimi yazılır:
  `data/lake/district_day/trip_day=YYYY-MM-DD/part-*.parquet`.
- **Rədd edilən alternativlər:**
  1. **`district` üzrə partitionlamaq** (12 qovluq) — rayonlar üzrə hesabatlar üçün cəlbedicidir, amma əsas sorğu gün üzrə filtrdir
     (`WHERE trip_day = '2026-02-14'`); rayon üzrə partitionlamada gün filtri bütün 12 qovluğu oxuyardı, yəni pruning olmazdı.
  2. **Partitionlamadan tək fayl** — 84 günlük sorğuda bütün fayl oxunur, gün filtri üçün heç bir qazanc yoxdur.
  3. **`payment_norm` və ya `pickup_zone`** — nəticə cədvəlində bu sütunlar yoxdur (aqreqasiya onları artıq itirib); əlavə etsək
     dənəvərlik artar (126 zona × 84 gün = minlərlə kiçik fayl — "small files" problemi).
- **Səbəb (ölçmə):** `trip_day` ilə:
  - 84 qovluq, hər gündə 1 fayl (84 Parquet faylı, 170 fayl `.crc`/`_SUCCESS` daxil), yazma 5.465 s;
  - `filter(trip_day == '2026-02-14')` planında `PartitionFilters: [isnotnull(trip_day), (trip_day = 2026-02-14)]`;
  - lake-in default oxunuşu **12** partition, filtrdən sonra **1** partition → sübut ki, yalnız 1 fayl oxunur;
  - filtr sorğusu median **0.058 s**, 12 sətir.
  - DuckDB-də də eyni fayl üzərində bir gün 0.049 s, xam 5M sətirdən bir gün 0.124 s — lake gün filtrlərini ~2× sürətləndirir.
- **Nəticə:** gün üzrə filtr ən çox istifadə olunan sorğu olduğu üçün açar `trip_day` seçildi; günə 1 fayl kiçik fayl problemini də yaratmır.

---

## Qərar 4 — Skew həlli: **iki mərhələli salting, N = 16** (`pmod(xxhash64(trip_id), 16)`)

- **Qərar:** hot zonanın (24, payı 41.50 %) sətirlərini 16 salt dəyəri ilə bölüb əvvəlcə `(pickup_zone, salt)` üzrə qismən aqreqasiya,
  sonra `pickup_zone` üzrə yekun aqreqasiya etmək.
- **Rədd edilən alternativlər:**
  1. **Heç nə etməmək (plain `groupBy`)** — default planda map-side qismən aqreqasiya skew-i gizlədir, amma `repartition(pickup_zone)`
     kimi bir shuffle tələb olunan halda hot zona bir task-a düşür: 200 task-da max 513 ms vs median 36 ms (14.2×).
  2. **`countDistinct` ilə skew göstərmək** — ilkin təcrübələrdə (AQE off, 200 partition) plain `countDistinct` ~12 s, salted isə ~27 s çəkdi;
     səbəb skew deyil, 200×200 shuffle fayllarının xərcidir. Ona görə bu yanaşma demo üçün yararsız sayıldı və atıldı.
  3. **Salting-i 200 partition + AQE off ilə işlətmək** — ölçmə göstərdi ki, bu halda salted variant plain-dan **3× yavaşdır** (5.303 s vs 1.753 s),
     çünki 3 exchange × 200×200 shuffle faylı yaranır.
- **Səbəb (ölçmə):**

  | Konfiqurasiya | Plain | Salted (N=16) | Nəticə | Max task |
  |---|---:|---:|---:|---:|
  | AQE off, 200 | 1.753 s | 5.303 s | 0.33× | 513 → 366 ms |
  | AQE off, 16 | 1.640 s | **0.723 s** | **2.27×** | 791 → **310 ms** (2.55× az) |
  | AQE on, 200 | 0.957 s | **0.653 s** | **1.47×** | — |

  Salting yalnız **ağıllı shuffle sayı (16)** ilə və ya **AQE açıq** olduqda qazanc verir; hər iki halda nəticə plain ilə eynidir (126 zona).
  N = 16 seçildi, çünki 12 nüvədə hər (zone, salt) qrupu bir task-a düşür və 41.5 % pay 16 hissəyə bölünəndə hər hissə ~2.6 % olur —
  qalan zonaların payı ilə (~0.5–1 %) eyni səviyyəyə gəlir.
- **Nəticə:** 16 partition + AQE off mühitində 2.27× sürət və 2.55× daha balanslı task müddətləri; 200 partition + AQE off-da isə salting
  əks göstəricidir — bu, qərarın konfiqurasiyadan asılı olduğunu göstərir.

---

## Qərar 5 — Ölçmə metodikası: hər təkrar üçün **təzə DataFrame** + 1 warmup + 3 run medianı

- **Qərar:** `run_timed(spark, label, builder)` hər run üçün `builder()` çağırır; `spark.conf` dəyişiklikləri DF qurulmazdan əvvəl edilir;
  nəticə kimi median (və xam `runs_s`) saxlanılır.
- **Rədd edilən alternativ:** bir dəfə qurulmuş DataFrame-i 3 dəfə `collect()` etmək (sadə və "az xərcli" görünür).
- **Səbəb (kəşf):** Spark 3.5-də AQE eyni DataFrame obyektini təkrar icra edəndə əvvəlki materiallaşmış shuffle stage-lərini
  (`TableCacheQueryStage`) təkrar istifadə edir — vaxtlar 0.05–0.1 s kimi görünür, yəni ölçmə real işi əks etdirmir.
  Həmçinin `spark.conf.set("spark.sql.shuffle.partitions", ...)` artıq qurulmuş DataFrame-in planına təsir etmir.
  `scripts/diag*.py` ilə REST-dən stage ID-lərin təkrarlandığı təsdiqləndi; ona görə bütün ölçmələr təzə DF ilə yenidən aparıldı.
- **Nəticə:** rəqəmlər təkrar olunandır (məs. SMJ 2.170 / 2.198 / 2.118 s; 8 partition 0.494 / 0.608 / 0.411 s) və real işi göstərir.

---

## Qərar 6 — Data lake formatı: **Parquet + `partitionBy("trip_day")`** (CSV və ya Delta deyil)

- **Qərar:** nəticə Parquet formatında, gün üzrə qovluqlara bölünərək yazılır (`snappy` sıxılma, Spark default).
- **Rədd edilən alternativlər:**
  1. **CSV** — sütunlu oxuma yoxdur, sxem itir, pruning yalnız qovluq səviyyəsində mümkündür, həcm daha böyükdür.
  2. **Delta Lake / Iceberg** — ACID və time-travel verir, amma bu tapşırıq üçün əlavə asılılıq və konfiqurasiya tələb edir;
     Spark 3.5 + `pip` mühitində Parquet kifayətdir və `PartitionFilters` ilə pruning eyni şəkildə işləyir.
- **Səbəb:** Parquet sütunlu formatdır (plan `ReadSchema` yalnız 4 sütun oxuyur), 84 fayl cəmi bir neçə yüz KB-dır, yazma 5.465 s;
  DuckDB də eyni Parquet fayllarını birbaşa oxuya bilir (0.049 s bir gün) — yəni lake həm Spark, həm də DuckDB üçün açıqdır.
- **Nəticə:** sadə, daşınan, alət-asılı olmayan lake; gələcəkdə ACID lazım olsa, Delta-ya keçid bir `format("delta")` dəyişikliyidir.

---

## Qərar 7 — Alət seçimi: pipeline **Spark** ilə (tapşırıq tələbi), müqayisə üçün **DuckDB**

- **Qərar:** 6 addımın hamısı PySpark ilə yazılır (`w5_M2026201206` sessiyası); DuckDB yalnız "Spark lazım idimi?" sualına
  obyektiv cavab üçün eyni sorğunu xam Parquet üzərində işlədib ölçmə aparır.
- **Rədd edilən alternativ:** bütün işi yalnız DuckDB ilə etmək (daha sürətli olardı: 0.208 s vs 0.981 s), yaxud Spark-ı yalnız
  "göstərmək" üçün işlədib rəqəmləri DuckDB-dən götürmək.
- **Səbəb:** tapşırıq PySpark, skew və data lake addımlarını tələb edir; amma dürüst mühəndislik yanaşması odur ki, alətin nə vaxt
  artıq yük olduğunu ölçüb göstərək. Nəticə: 5M sətir / 77 MB üçün DuckDB 4.72× sürətlidir və sessiya qurma xərci yoxdur (Spark: 4.778 s);
  Spark isə TB-lar, klaster, mürəkkəb transformasiyalar və lakehouse ekosistemi üçün lazımdır.
- **Nəticə:** hər iki alətin nəticələri eynidir (trips 5,069,253; revenue 32,948,153.34) və hesabatda hər ikisinin real ölçmələri var.
