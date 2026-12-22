# AI istifadəsi — Həftə 5 (M2026201206)

## Hansı alət

- **Model:** DeepSeek V4.1 Flash (OpenCode agent mühiti)
- **Rol:** kodun yazılması, ölçmə metodunun qurulması, xətaların aradan qaldırılması və hesabatın strukturlaşdırılması.
- **Prinsip:** bütün rəqəmlər bu maşında real icra ilə alınıb; heç bir ölçmə nəticəsi uydurulmayıb, AI-ın təklif etdiyi hər ölçmə skriptin çıxışı ilə yoxlanılıb.

## AI-dan istifadə olunan yerlər

1. **Dataset generatoru** (`scripts/gen_w5.py` tapşırıqla verilib) — dəyişdirilmədən istifadə olundu; ID `2026201206` ilə işə salındı.
2. **Pipeline (`src/w5_pipeline.py`)** — AI tərəfindən yazıldı və addım-addım yoxlanıldı:
   - hər addımın nəticəsi terminala və `logs/w5.log`-a yazılır, `reports/measurements.json`-a yığılır;
   - hər ölçmə üçün **1 qızdırma + 3 təkrar**, median götürülür;
   - hər təkrar üçün DataFrame **yenidən qurulur** (aşağıdakı kəşfə bax).
3. **Spark UI ekran görüntüləri (`scripts/capture_ui.py`)** — Spark REST API + Brave CDP ilə; `--hold` rejimində işləyən sessiyadan çəkilir.
4. **Terminal ekran görüntüləri (`scripts/capture_shots.ps1`)** — hər görüntüdə `whoami`, tarix, `ID: M2026201206 · qrup: M656a2` başlığı var.
5. **Hesabat və qərarlar** — rəqəmlər `reports/measurements.json` və `logs/w5.log`-dan götürülüb.

## AI-ın köməyi ilə tapılan vacib texniki incəliklər (və yoxlanması)

| Məsələ | Nə oldu | Necə yoxlanıldı |
|---|---|---|
| **AQE stage reuse** | Spark 3.5-də eyni DataFrame obyektini təkrar `collect()` edəndə AQE artıq materiallaşmış shuffle stage-lərini təkrar istifadə edir və vaxt 0.05–0.1 s kimi görünür | `scripts/diag*.py` ilə stage ID-lərin təkrarlandığı görüldü; hər təkrar üçün təzə DataFrame qurulduqdan sonra vaxtlar real oldu |
| **`spark.conf` dəyişikliyi planı yeniləmir** | Artıq qurulmuş DataFrame üçün `shuffle.partitions` dəyişmək plana təsir etmir | Aynı DF ilə fərqli konfiqurasiyada eyni vaxt alındı; DF builder funksiyası ilə həll olundu |
| **Skew-in gizlənməsi** | Adi `groupBy(zone).agg(...)` map-side qismən aqreqasiya sayəsində hot zonanı reduce-da partlatmır (200 task, max 56 ms) | `repartition("pickup_zone")` + `groupBy` (AQE off) ilə hot zona bir task-a düşür və max task 16× median olur |
| **`inputFiles()` pruning-i göstərmir** | `spark.read.parquet(lake).filter(...).inputFiles()` hələ də 84 fayl qaytarır | Əsl sübut: `PartitionFilters` planda + `one_day.rdd.getNumPartitions()` = 1 (12 əvəzinə) |
| **Windows-da Hadoop** | winutils olmadan parquet oxuma `UnsatisfiedLinkError` verir | `tools/hadoop/bin/winutils.exe` + `hadoop.dll`, `HADOOP_HOME` pipeline-da qurulur |
| **`clean.unpersist()` bloklamır** | cache() müqayisəsində əvvəlki cache yaddaşda qalıb nəticəni korlayırdı | `unpersist(blocking=True)` + `spark.catalog.clearCache()` ilə təmizləndi |

## Yoxlama siyahısı

- [x] Bütün 6 addım bir skriptlə (`python -u -m src.w5_pipeline`) işləyir
- [x] Python UDF istifadə olunmur (`grep -n "udf" src/w5_pipeline.py` — yalnız şərh/sətirdə qeyd)
- [x] Nəticələrin ekvivalentliyi proqramla yoxlanılır (DF == SQL == SMJ; plain == salted; DuckDB == Spark)
- [x] Bütün ölçmələr `reports/measurements.json`-da xam run-larla saxlanılır
- [x] Heç bir token/şifrə repo-da yoxdur
