# de-w5-M2026201206 — PySpark, skew və data lake

**Amin İsmayılov** · ID **M2026201206** · qrup **M656a2** · AzTU, Python ilə Data Mühəndisliyi (magistr)
Həftə 5 fərdi tapşırığı: PySpark ilə böyük dataset, broadcast join, skew + salting, performans parametrləri və gün üzrə partitionlanmış data lake.

Repo: <https://github.com/Amin2414/de-w5-M2026201206>

## Dataset (fərdi, ID-dən)

```powershell
cd data
python ..\scripts\gen_w5.py 2026201206
cd ..
```

- `data/trips_2026201206/month=01..03.parquet` — 3 fayl, **5,079,458** sətir (yanvar–mart 2026, hər ay 28 gün → **84 gün**)
- `data/zones_2026201206.csv` — **126** zona (`zone_id, district`)
- Hot zona (generatorun ID ilə seçdiyi): **24**, payı ~41 %
- `data/` və `tools/` repo-ya commit olunmur (`.gitignore`); generator deterministikdir (seed = ID).

Sxem: `trip_id bigint, pickup_ts timestamp_ntz, pickup_zone bigint, distance_km double, fare double, payment string`

## Mühit

| Komponent | Versiya |
|---|---|
| OS / CPU / RAM | Windows 11 · Intel Core i5-1335U (10 fiziki / 12 məntiqi nüvə) · 7.6 GB |
| Python | 3.12 |
| PySpark | 3.5.5 (`pip`), Java 8 (`1.8.0_503`) |
| DuckDB | 2.0.1 |
| Spark sessiyası | `appName("w5_M2026201206")`, `master("local[*]")`, `spark.driver.memory=3g`, UI `http://localhost:4040` |

```powershell
python -m pip install -r requirements.txt
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\setup_windows.ps1   # Windows: winutils.exe + hadoop.dll -> tools\hadoop\bin
```

## İşə salma

```powershell
$env:PYTHONIOENCODING = "utf-8"
python -u -m src.w5_pipeline                 # bütün 6 addım (~3 dəqiqə)
python -u -m src.w5_pipeline --steps 1,2     # yalnız seçilmiş addımlar
python -u -m src.w5_pipeline --hold 600      # sonda Spark UI-ı 600 saniyə açıq saxla
```

Nəticələr: `reports/measurements.json` (bütün xam run-lar, medianlar, stage/task statistikaları), `reports/explain/*.txt`
(`explain("formatted")` planları), `reports/skew_tasks.json` (200 task-ın müddətləri), `logs/w5.log`, lake: `data/lake/district_day/`.

Köməkçilər:

```powershell
python scripts\show_measurements.py     # bütün cədvəllər
python scripts\skew_tasks.py            # task müddəti histoqramı
python scripts\capture_ui.py            # Spark UI görüntüləri (--hold rejimində, REST + Brave CDP)
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\capture_shots.ps1   # terminal görüntüləri
```

## Addımlar və əsas nəticələr

| # | Addım | Nəticə |
|---|---|---|
| 1 | Hazırlıq | 5,079,458 sətir; `rdd.getNumPartitions()` = **12**; sxem yuxarıdakı kimi; 84 gün, 126 zona |
| 2 | Təmizləmə | `fare < 0` 10,189; `distance_km <= 0` 16; birlikdə **10,205** atıldı (0.2009 %) → **5,069,253** təmiz sətir; `'CARD '` → `'card'` (`lower(trim(payment))`); **Python UDF yoxdur** |
| 3 | Join + SQL | Rayon × gün (1008 sətir): broadcast DF **0.981 s**, Spark SQL **0.797 s**, SMJ **2.170 s** → broadcast **2.21×** sürətli; explain: `BroadcastHashJoin` vs `SortMergeJoin`; `DF == SQL == SMJ` |
| 4 | Skew | Hot zona **24** = 2,103,680 gediş (**41.50 %**), 2-ci zonadan 87.5× çox; 200 task-lıq stage: min 11 / median 36 / p90 69 / **max 513 ms** (14.2×) — bir task 22.5 MiB / 2,103,680 sətir oxuyur |
| 4 | Salting | N=16, `pmod(xxhash64(trip_id), 16)`, iki mərhələli aqreqasiya, nəticə eyni (126 zona); AQE off + 16 partition: **1.640 → 0.723 s (2.27×)**, max task 791 → 310 ms; AQE off + 200: 1.753 → 5.303 s (əksinə yavaş); AQE on + 200: 0.957 → 0.653 s (1.47×) |
| 5 | `shuffle.partitions` | 200 → 8: AQE on **0.839 → 0.494 s** (1.70×); AQE off **0.943 → 0.362 s** (2.60×) |
| 5 | `cache()` | İki aqreqasiya üçün özünü doğrultmur: qurma 6.57 / 8.17 s, qənaət 0.094 / 1.221 s-raund → zərərsizlik **70 / 7 raund** (AQE on / off) |
| 6 | Lake | 84 qovluq (`trip_day=…`), 84 Parquet faylı (1/gün), yazma 5.465 s; `trip_day='2026-02-14'` → `PartitionFilters`, partition 12 → **1**, 12 sətir, **0.058 s** |
| 6 | DuckDB | Xam 5M sətirdə eyni aqreqasiya **0.208 s** vs Spark **0.981 s** → DuckDB **4.72×** sürətli; bir gün xam 0.124 s, lake-dən 0.049 s; nəticələr eyni (5,069,253 / 32,948,153.34) |

Tam izah, cədvəllər və "maraqlı məsləhətlər" → **[REPORT.md](REPORT.md)**.
Qərarlar və rədd edilən alternativlər → **[DECISIONS.md](DECISIONS.md)**.
AI istifadəsi → **[AI_USAGE.md](AI_USAGE.md)**.

## Ölçmə qaydası (vacib)

Spark 3.5-də AQE eyni DataFrame obyektini təkrar icra edəndə əvvəlki shuffle stage-lərini təkrar istifadə edir və vaxtı süni şəkildə
qısaldır; həmçinin `spark.conf` dəyişikliyi artıq qurulmuş DF-in planına təsir etmir. Ona görə `run_timed()` hər təkrar üçün
**təzə DataFrame** qurur, `spark.conf` dəyişikliklərini DF qurulmazdan əvvəl edir; hər variant üçün **1 warmup + 3 run**, median göstərilir.

## Repo strukturu

```
src/w5_pipeline.py          # 6 addım, ölçmələr, explain, DuckDB müqayisəsi
scripts/gen_w5.py           # dataset generatoru (tapşırıqla verilib)
scripts/setup_windows.ps1   # winutils.exe + hadoop.dll
scripts/show_measurements.py
scripts/skew_tasks.py
scripts/capture_ui.py       # Spark UI görüntüləri (REST + Brave CDP)
scripts/capture_shots.ps1   # terminal görüntüləri (whoami + tarix + ID başlığı)
reports/                    # measurements.json, skew_tasks.json, ui_stages.json, explain/
logs/w5.log                 # son icranın loqu
screenshots/                # 9 terminal (01…09) + 8 Spark UI (ui_01…ui_08)
REPORT.md · DECISIONS.md · AI_USAGE.md
```

## Ekran görüntüləri

| Terminal | Spark UI |
|---|---|
| `01_env_id.png` — mühit, `whoami`, tarix, maşın | `ui_01_jobs.png` — jobs, `w5_M2026201206` |
| `02_gen_data.png` — dataset generasiyası | `ui_02_stages.png` — stages |
| `03_prep.png` — say, partition, sxem | `ui_03_sql.png` — SQL / DataFrame |
| `04_clean.png` — təmizləmə | `ui_04_environment.png` — `spark.app.name` |
| `05_join.png` — broadcast / SQL / SMJ | `ui_05_executors.png` — executors |
| `06_skew.png` — hot zona, histoqram | `ui_06_skew_stage.png` — skew stage 123 (200 task, max 0.5 s, 2,103,680 sətir) |
| `07_perf.png` — shuffle 200 vs 8, cache | `ui_07_salted_stage.png` — salted stage 134 |
| `08_lake.png` — lake, pruning, DuckDB | `ui_08_broadcast_stage.png` — broadcast join stage |
| `09_git_log.png` — commit tarixçəsi | |

## Qeydlər

- Bütün cavablar, şərhlər və sənədlər Azərbaycan dilindədir; texniki terminlər ingilis dilində saxlanılıb.
- Token, şifrə və API açarı repo-da yoxdur.
- Data faylları (`data/`, `trips_*`, `zones_*.csv`) və `tools/` commit olunmur; `gen_w5.py` və `setup_windows.ps1` ilə bərpa olunur.
