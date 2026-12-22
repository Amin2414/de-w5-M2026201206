"""Həftə 5 — PySpark, skew və data lake (ID M2026201206).

Bir skriptlə tapşırığın 6 addımı:
    1. Hazırlıq      — say, partition sayı, sxem
    2. Təmizləmə     — etibarsız gedişlər, ödəniş yazılışları (Python UDF yoxdur)
    3. Join & aqreq. — broadcast join, Spark SQL, broadcast-sız (SMJ) müqayisə
    4. Skew          — zona üzrə groupBy, hot zona, salting ilə iki mərhələli aqreqasiya
    5. Performans    — shuffle.partitions 200 vs 8, cache() ilə / onsuz
    6. Data lake     — gün üzrə partitionlanmış Parquet, partition pruning, DuckDB müqayisəsi

Ölçmə qaydası: hər təkrar üçün DataFrame **yenidən qurulur** (Spark 3.5 AQE eyni DataFrame
obyektini təkrar icra edəndə materiallaşmış shuffle stage-lərini təkrar istifadə edir və
vaxtı süni şəkildə qısaldır). Hər variant üçün 1 qızdırma (warmup) + 3 ölçülmüş icra.

Ölçmələr `reports/measurements.json`, planlar `reports/explain/`, task müddətləri
`reports/skew_tasks.json` fayllarına yazılır. Spark UI-ı ekran görüntüsü üçün açıq saxlamaq:
`python -m src.w5_pipeline --hold 300`.
"""

from __future__ import annotations

import argparse
import ctypes
import gc
import io
import json
import logging
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import time
from contextlib import redirect_stdout
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Windows-da Spark Hadoop fayl sistemi üçün winutils.exe tələb edir (tools/hadoop/bin).
_HADOOP = ROOT / "tools" / "hadoop"
if _HADOOP.is_dir():
    os.environ.setdefault("HADOOP_HOME", str(_HADOOP))
    os.environ["PATH"] = str(_HADOOP / "bin") + os.pathsep + os.environ.get("PATH", "")
os.environ.setdefault("PYSPARK_SUBMIT_ARGS", "--driver-memory 3g pyspark-shell")

from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import requests  # noqa: E402

APP_NAME = "w5_M2026201206"
STUDENT_ID = "M2026201206"
DATA_SUFFIX = "2026201206"  # gen_w5.py 2026201206 -> trips_2026201206, zones_2026201206.csv

DATA_DIR = ROOT / "data"
TRIPS_DIR = DATA_DIR / f"trips_{DATA_SUFFIX}"
TRIPS_GLOB = (TRIPS_DIR / "*.parquet").as_posix()
ZONES_CSV = (DATA_DIR / f"zones_{DATA_SUFFIX}.csv").as_posix()
LAKE_DIR = DATA_DIR / "lake" / "district_day"
FILTER_DAY = "2026-02-14"

REPORTS = ROOT / "reports"
EXPLAIN_DIR = REPORTS / "explain"
LOG_FILE = ROOT / "logs" / "w5.log"
MEASUREMENTS = REPORTS / "measurements.json"
SKEW_TASKS = REPORTS / "skew_tasks.json"

log = logging.getLogger("w5")


# --------------------------------------------------------------------------- #
# Köməkçilər
# --------------------------------------------------------------------------- #
def setup_logging() -> None:
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    log.setLevel(logging.INFO)
    log.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(name)-10s %(message)s", "%Y-%m-%d %H:%M:%S")
    fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    log.addHandler(fh)
    log.addHandler(sh)


class _MEMORYSTATUSEX(ctypes.Structure):
    _fields_ = [
        ("dwLength", ctypes.c_ulong),
        ("dwMemoryLoad", ctypes.c_ulong),
        ("ullTotalPhys", ctypes.c_ulonglong),
        ("ullAvailPhys", ctypes.c_ulonglong),
        ("ullTotalPageFile", ctypes.c_ulonglong),
        ("ullAvailPageFile", ctypes.c_ulonglong),
        ("ullTotalVirtual", ctypes.c_ulonglong),
        ("ullAvailVirtual", ctypes.c_ulonglong),
        ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
    ]


def hardware() -> dict:
    """Bu kompüterin prosessoru, nüvə sayı və RAM-ı (hesabat üçün)."""
    logical = os.cpu_count()
    physical, cpu_name = None, platform.processor() or platform.machine()
    try:
        out = subprocess.run(
            ["powershell", "-NoProfile", "-Command",
             "$c = Get-CimInstance Win32_Processor | Select-Object -First 1; "
             "Write-Output ($c.Name + '|' + $c.NumberOfCores + '|' + $c.NumberOfLogicalProcessors)"],
            capture_output=True, text=True, timeout=25,
        )
        parts = out.stdout.strip().split("|")
        if len(parts) == 3:
            cpu_name = parts[0].strip()
            physical = int(parts[1])
            logical = int(parts[2])
    except Exception:  # pragma: no cover - yalnız məlumat üçün
        pass
    ram_gb = None
    if os.name == "nt":
        st = _MEMORYSTATUSEX()
        st.dwLength = ctypes.sizeof(_MEMORYSTATUSEX)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(st)):
            ram_gb = round(st.ullTotalPhys / 1024 ** 3, 1)
    return {
        "cpu": cpu_name,
        "physical_cores": physical,
        "logical_cpus": logical,
        "ram_gb": ram_gb,
        "os": platform.platform(),
        "python": platform.python_version(),
    }


def _json_default(o):
    if isinstance(o, (date, datetime)):
        return o.isoformat()
    if isinstance(o, set):
        return sorted(o)
    return str(o)


def save_measurements(m: dict) -> None:
    REPORTS.mkdir(parents=True, exist_ok=True)
    tmp = MEASUREMENTS.with_suffix(".tmp")
    tmp.write_text(json.dumps(m, ensure_ascii=False, indent=2, default=_json_default), encoding="utf-8")
    tmp.replace(MEASUREMENTS)


def explain_text(df: DataFrame) -> str:
    """`df.explain("formatted")` çıxışını sətir kimi qaytarır."""
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain("formatted")
    return buf.getvalue()


def save_explain(name: str, text: str) -> str:
    EXPLAIN_DIR.mkdir(parents=True, exist_ok=True)
    p = EXPLAIN_DIR / name
    p.write_text(text, encoding="utf-8")
    return p.relative_to(ROOT).as_posix()


# ---- Spark REST API (task müddətlərini rəqəmlə götürmək üçün) ------------- #
def _rest_base(spark: SparkSession) -> str:
    url = spark.sparkContext.uiWebUrl or "http://localhost:4040"
    return re.sub(r"//[^:/]+", "//localhost", url)


def _rest(spark: SparkSession, path: str):
    r = requests.get(_rest_base(spark) + path, timeout=25)
    r.raise_for_status()
    return r.json()


def _app_id(spark: SparkSession) -> str:
    return _rest(spark, "/api/v1/applications")[0]["id"]


def _max_stage_id(spark: SparkSession) -> int:
    try:
        stages = _rest(spark, f"/api/v1/applications/{_app_id(spark)}/stages")
        return max([s["stageId"] for s in stages] or [-1])
    except Exception:
        return -1


def _task_summary(durations_ms: list[int]) -> dict:
    d = sorted(durations_ms)
    n = len(d)
    if n == 0:
        return {}
    return {
        "tasks": n,
        "min_ms": d[0],
        "p25_ms": d[n // 4],
        "median_ms": d[n // 2],
        "p75_ms": d[(3 * n) // 4],
        "p90_ms": d[int(n * 0.9)],
        "max_ms": d[-1],
        "avg_ms": round(sum(d) / n, 1),
        "durations_ms": d,
    }


def new_stage_summaries(spark: SparkSession, since_stage: int) -> list[dict]:
    """`since_stage`-dan sonra bitən stage-lərin task müddəti paylanması.

    AQE aktiv olduqda bəzi plan stage-ləri SKIPPED olur — onlar buraxılır.
    """
    try:
        app = _app_id(spark)
        out = []
        for s in _rest(spark, f"/api/v1/applications/{app}/stages"):
            if s["stageId"] <= since_stage or s.get("status") != "COMPLETE":
                continue
            if s.get("numCompleteTasks", 0) <= 0:
                continue
            tasks = _rest(
                spark,
                f"/api/v1/applications/{app}/stages/{s['stageId']}/{s['attemptId']}"
                "/taskList?offset=0&length=10000",
            )
            durs = [t["duration"] for t in tasks if t.get("duration") is not None]
            if not durs:
                continue
            item = {
                "stage_id": s["stageId"],
                "attempt": s["attemptId"],
                "name": s["name"],
                "num_tasks": s.get("numTasks"),
            }
            item.update(_task_summary(durs))
            out.append(item)
        return sorted(out, key=lambda x: x["stage_id"])
    except Exception as exc:  # REST əlçatan deyilsə ölçməni dayandırmırıq
        log.warning("Spark REST oxunmadı: %s", exc)
        return []


def run_timed(
    spark: SparkSession,
    label: str,
    builder,
    repeats: int = 3,
    *,
    stages: bool = False,
    warmup: bool = True,
    pause: float = 1.0,
    action: str = "collect",
    plan_file: Path | None = None,
):
    """`builder()` hər təkrar üçün təzə DataFrame qaytarır.

    Qaytarır: (son nəticə sətirləri, ölçmə lüğəti).
    """
    def _exec(df: DataFrame):
        return df.collect() if action == "collect" else df.count()

    if warmup:
        # warmup da ayrıca etiketlənir ki, Spark UI-da sonrakı addımın etiketi ilə qarışmasın
        spark.sparkContext.setJobDescription(f"{label} — warmup")
        _exec(builder())
        time.sleep(0.4)

    runs, stage_info, rows, last_df = [], [], None, None
    for i in range(repeats):
        df = builder()
        since = _max_stage_id(spark)
        spark.sparkContext.setJobDescription(label)
        t0 = time.perf_counter()
        rows = _exec(df)
        dt = time.perf_counter() - t0
        runs.append(round(dt, 3))
        last_df = df
        log.info("TIME %-46s run=%d  %.3f s", label, i + 1, dt)
        if stages and i == repeats - 1:
            time.sleep(pause)
            stage_info = new_stage_summaries(spark, since)

    res = {
        "runs_s": runs,
        "median_s": round(statistics.median(runs), 3),
        "min_s": min(runs),
        "max_s": max(runs),
        "warmup": warmup,
    }
    if stage_info is not None:
        res["stages"] = stage_info
    if plan_file is not None and last_df is not None:
        text = last_df._jdf.queryExecution().executedPlan().toString()
        plan_file.write_text(text, encoding="utf-8")
        res["executed_plan_file"] = plan_file.relative_to(ROOT).as_posix()
        res["executed_join_type"] = _join_type(text)
    return rows, res


def build_session(shuffle_partitions: int = 200) -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .master("local[*]")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", "4040")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _join_type(plan: str) -> str:
    found = re.findall(r"(BroadcastHashJoin|SortMergeJoin|BroadcastNestedLoopJoin|ShuffledHashJoin)", plan)
    return found[0] if found else "naməlum"


# --------------------------------------------------------------------------- #
# 1. Hazırlıq
# --------------------------------------------------------------------------- #
def step1_prep(spark: SparkSession, m: dict) -> tuple[DataFrame, DataFrame]:
    log.info("=== ADDIM 1: Hazırlıq ===")
    spark.sparkContext.setJobDescription("addım 1 — hazırlıq: say, partition, sxem")
    trips = spark.read.parquet(TRIPS_GLOB)
    zones = spark.read.option("header", True).option("inferSchema", True).csv(ZONES_CSV)

    t0 = time.perf_counter()
    rows = trips.count()
    dt = round(time.perf_counter() - t0, 3)
    partitions = trips.rdd.getNumPartitions()

    per_month = {
        r["month"]: r["count"]
        for r in trips.groupBy(F.date_format("pickup_ts", "yyyy-MM").alias("month"))
        .count().orderBy("month").collect()
    }
    days = trips.select(F.to_date("pickup_ts").alias("d")).distinct().count()
    zone_rows = zones.count()

    m["step1"] = {
        "trips_files": sorted(p.name for p in TRIPS_DIR.glob("*.parquet")),
        "rows": rows,
        "count_time_s": dt,
        "rdd_partitions": partitions,
        "schema_ddl": trips.schema.simpleString(),
        "columns": trips.columns,
        "per_month": per_month,
        "distinct_days": days,
        "zones_rows": zone_rows,
        "zones_schema": zones.schema.simpleString(),
        "spark_version": spark.version,
        "app_name": spark.sparkContext.appName,
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "aqe": spark.conf.get("spark.sql.adaptive.enabled"),
        "driver_memory": os.environ.get("PYSPARK_SUBMIT_ARGS", ""),
    }
    log.info("rows=%d partitions=%d days=%d zones=%d schema=%s",
             rows, partitions, days, zone_rows, trips.schema.simpleString())
    print(f"\n[1] Sətir sayı: {rows:,} | partition (rdd.getNumPartitions): {partitions}")
    print(f"    Aylar: {per_month}")
    print(f"    Sxem: {trips.schema.simpleString()}")
    print(f"    Gün sayı: {days} | Zonalar: {zone_rows} | Spark {spark.version} / {spark.sparkContext.master}")
    return trips, zones


# --------------------------------------------------------------------------- #
# 2. Təmizləmə
# --------------------------------------------------------------------------- #
def step2_clean(spark: SparkSession, trips: DataFrame, m: dict) -> DataFrame:
    log.info("=== ADDIM 2: Təmizləmə ===")
    spark.sparkContext.setJobDescription("addım 2 — təmizləmə: etibarsız gedişlər, ödəniş")

    pay_raw = {r["payment"]: r["count"] for r in trips.groupBy("payment").count().collect()}
    inv = trips.agg(
        F.count("*").alias("total"),
        F.count(F.when(F.col("fare") < 0, 1)).alias("fare_negative"),
        F.count(F.when(F.col("distance_km") <= 0, 1)).alias("distance_nonpositive"),
        F.count(F.when((F.col("fare") < 0) | (F.col("distance_km") <= 0), 1)).alias("invalid_either"),
        F.count(F.when(
            F.col("trip_id").isNull() | F.col("pickup_ts").isNull() | F.col("pickup_zone").isNull()
            | F.col("payment").isNull() | F.col("fare").isNull() | F.col("distance_km").isNull(), 1
        )).alias("null_keys"),
    ).collect()[0].asDict()

    # Qaydalar (yalnız Spark SQL funksiyaları — Python UDF yoxdur):
    #   - fare <= 0 və ya distance_km <= 0 → etibarsız gediş, atılır
    #   - null açar olan sətir → atılır
    #   - payment → lower(trim(payment)): "CARD " → "card"
    clean = (
        trips
        .filter((F.col("fare") > 0) & (F.col("distance_km") > 0) & F.col("pickup_ts").isNotNull()
                & F.col("pickup_zone").isNotNull() & F.col("payment").isNotNull())
        .withColumn("payment_norm", F.lower(F.trim(F.col("payment"))))
        .withColumn("trip_day", F.to_date(F.col("pickup_ts")))
        .drop("payment")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    t0 = time.perf_counter()
    valid_rows = clean.count()
    dt = round(time.perf_counter() - t0, 3)
    pay_norm = {r["payment_norm"]: r["count"] for r in clean.groupBy("payment_norm").count().collect()}

    m["step2"] = {
        "payment_raw": pay_raw,
        "invalid": inv,
        "rules": {
            "invalid_trip": "fare <= 0 veya distance_km <= 0 -> at (drop); null achar at",
            "payment_norm": "lower(trim(payment)) -> 'CARD ' ile 'card' birlesir",
            "udf": "yoxdur — yalniz pyspark.sql.functions (F.when/F.lower/F.trim/F.to_date)",
        },
        "clean_rows": valid_rows,
        "dropped_rows": inv["total"] - valid_rows,
        "dropped_pct": round(100 * (inv["total"] - valid_rows) / inv["total"], 4),
        "payment_norm": pay_norm,
        "unknown_payment_after_norm": sorted(set(pay_norm) - {"card", "cash", "app"}),
        "clean_count_time_s": dt,
        "cached": "MEMORY_AND_DISK",
    }
    log.info("temiz rows=%d dropped=%d payment_norm=%s", valid_rows, inv["total"] - valid_rows, pay_norm)
    print(f"\n[2] Ödəniş yazılışları (xam): {pay_raw}")
    print(f"    Etibarsız gedişlər: fare<0={inv['fare_negative']:,} | distance<=0={inv['distance_nonpositive']:,} "
          f"| birlikdə={inv['invalid_either']:,} | null açar={inv['null_keys']}")
    print(f"    Təmiz sətir: {valid_rows:,} (atılan {inv['total'] - valid_rows:,}, "
          f"{100 * (inv['total'] - valid_rows) / inv['total']:.4f}%)")
    print(f"    Ödəniş (təmizlənmiş): {pay_norm}")
    return clean


# --------------------------------------------------------------------------- #
# 3. Join və aqreqasiya
# --------------------------------------------------------------------------- #
def _district_day_agg(clean: DataFrame, zones_small: DataFrame, broadcast: bool) -> DataFrame:
    z = F.broadcast(zones_small) if broadcast else zones_small
    return (
        clean.join(z, clean.pickup_zone == zones_small.zone_id, "inner")
        .groupBy("district", "trip_day")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("fare"), 2).alias("revenue"),
            F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
        )
    )


def step3_join(spark: SparkSession, clean: DataFrame, zones: DataFrame, m: dict) -> DataFrame:
    log.info("=== ADDIM 3: Join və aqreqasiya ===")
    zones_small = zones.select(F.col("zone_id").cast("int"), "district")
    clean.createOrReplaceTempView("trips_clean")
    zones_small.createOrReplaceTempView("zones_v")

    # --- 3a. DataFrame API + broadcast join ---
    agg_b = _district_day_agg(clean, zones_small, broadcast=True)
    plan_b = explain_text(agg_b)
    file_b = save_explain("step3_broadcast.txt", plan_b)
    rows_b, t_b = run_timed(
        spark, "addım 3a — broadcast join (DataFrame)",
        lambda: _district_day_agg(clean, zones_small, broadcast=True),
        repeats=3, plan_file=EXPLAIN_DIR / "step3_broadcast_executed.txt",
    )
    t_b["explain_file"] = file_b
    t_b["join_type"] = _join_type(plan_b)

    # --- 3b. Spark SQL (eyni sorğu, BROADCAST hint) ---
    sql = """
SELECT /*+ BROADCAST(z) */
       z.district            AS district,
       t.trip_day            AS trip_day,
       COUNT(*)              AS trips,
       ROUND(SUM(t.fare), 2) AS revenue,
       ROUND(AVG(t.distance_km), 3) AS avg_distance_km
FROM trips_clean t
JOIN zones_v z ON t.pickup_zone = z.zone_id
GROUP BY z.district, t.trip_day
""".strip()
    (EXPLAIN_DIR / "step3_query.sql").write_text(sql + "\n", encoding="utf-8")
    agg_sql = spark.sql(sql)
    plan_sql = explain_text(agg_sql)
    file_sql = save_explain("step3_sql.txt", plan_sql)
    rows_sql, t_sql = run_timed(
        spark, "addım 3b — Spark SQL (BROADCAST hint)",
        lambda: spark.sql(sql), repeats=3, plan_file=EXPLAIN_DIR / "step3_sql_executed.txt",
    )
    t_sql["explain_file"] = file_sql
    t_sql["join_type"] = _join_type(plan_sql)
    t_sql["sql_file"] = "reports/explain/step3_query.sql"

    # --- 3c. Broadcast-sız (avtomatik broadcast söndürülür) ---
    old_thr = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    agg_nb = _district_day_agg(clean, zones_small, broadcast=False)
    plan_nb = explain_text(agg_nb)
    file_nb = save_explain("step3_nobroadcast.txt", plan_nb)
    rows_nb, t_nb = run_timed(
        spark, "addım 3c — broadcast-sız join (SortMergeJoin)",
        lambda: _district_day_agg(clean, zones_small, broadcast=False),
        repeats=3, plan_file=EXPLAIN_DIR / "step3_nobroadcast_executed.txt",
    )
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", old_thr)
    t_nb["explain_file"] = file_nb
    t_nb["join_type"] = _join_type(plan_nb)
    t_nb["auto_broadcast_threshold"] = "-1"

    def as_set(rows):
        return sorted((r["district"], r["trip_day"].isoformat(), r["trips"], r["revenue"], r["avg_distance_km"]) for r in rows)

    set_b, set_sql, set_nb = as_set(rows_b), as_set(rows_sql), as_set(rows_nb)
    m["step3"] = {
        "rows": len(rows_b),
        "broadcast_df": t_b,
        "spark_sql": t_sql,
        "non_broadcast": t_nb,
        "df_equals_sql": set_b == set_sql,
        "df_equals_non_broadcast": set_b == set_nb,
        "top5_by_revenue": [
            {"district": r["district"], "trip_day": r["trip_day"].isoformat(), "trips": r["trips"], "revenue": r["revenue"]}
            for r in sorted(rows_b, key=lambda r: -r["revenue"])[:5]
        ],
    }
    log.info("broadcast DF %s | SQL %s | SMJ %s | beraber=%s",
             t_b["runs_s"], t_sql["runs_s"], t_nb["runs_s"], set_b == set_sql)
    print(f"\n[3] Nəticə: {len(rows_b)} sətir (rayon × gün = 12 × {len(rows_b) // 12})")
    print(f"    DataFrame broadcast : {t_b['runs_s']} s  -> join: {t_b['join_type']} (icra: {t_b.get('executed_join_type')})")
    print(f"    Spark SQL (hint)    : {t_sql['runs_s']} s  -> join: {t_sql['join_type']} (icra: {t_sql.get('executed_join_type')})")
    print(f"    Broadcast-sız (SMJ) : {t_nb['runs_s']} s  -> join: {t_nb['join_type']} (icra: {t_nb.get('executed_join_type')})")
    print(f"    DF == SQL: {set_b == set_sql} | DF == SMJ: {set_b == set_nb}")
    print(f"    Ən yüksək gəlirli 3: {m['step3']['top5_by_revenue'][:3]}")
    return agg_b


# --------------------------------------------------------------------------- #
# 4. Skew və salting
# --------------------------------------------------------------------------- #
def _biz_agg(df: DataFrame) -> DataFrame:
    return df.groupBy("pickup_zone").agg(
        F.count("*").alias("trips"),
        F.round(F.sum("fare"), 2).alias("revenue"),
        F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
    )


def _biz_salted(df: DataFrame, salt_n: int) -> DataFrame:
    """İki mərhələli salting: (zona, salt) üzrə qismən aqreqasiya, sonra zona üzrə birləşmə."""
    return (
        df.withColumn("salt", F.pmod(F.xxhash64("trip_id"), F.lit(salt_n)))
        .groupBy("pickup_zone", "salt")
        .agg(
            F.count("*").alias("trips"),
            F.sum("fare").alias("revenue_sum"),
            F.sum("distance_km").alias("dist_sum"),
        )
        .groupBy("pickup_zone")
        .agg(
            F.sum("trips").alias("trips"),
            F.round(F.sum("revenue_sum"), 2).alias("revenue"),
            F.round(F.sum("dist_sum") / F.sum("trips"), 3).alias("avg_distance_km"),
        )
    )


def _skew_stage(stages: list[dict], parallelism: int = 12) -> dict | None:
    """Skew-in göründüyü stage: nüvə sayından çox task-ı olan stage-lərin ən uzunu.

    (parallelism sayda task-lı map stage-lər hər variantda var; 200/16 task-lıq reduce
    stage-də hot zona bir task-a düşür və task müddəti paylanması skew-i göstərir.)
    """
    big = [s for s in stages if s["tasks"] > parallelism]
    cand = big or stages
    return max(cand, key=lambda s: s["max_ms"], default=None)


def _stages_brief(stages: list[dict]) -> list[dict]:
    return [{k: v for k, v in s.items() if k != "durations_ms"} for s in stages]


def step4_skew(spark: SparkSession, clean: DataFrame, m: dict) -> None:
    log.info("=== ADDIM 4: Skew ===")
    par = spark.sparkContext.defaultParallelism

    # 4a. Biznes aqreqasiyası (default konfiqurasiya: AQE on, shuffle 200)
    rows_z, t_z = run_timed(
        spark, "addım 4a — zona üzrə groupBy (say, gəlir, orta məsafə)",
        lambda: _biz_agg(clean), repeats=3, stages=True,
    )
    total = sum(r["trips"] for r in rows_z)
    top = sorted(rows_z, key=lambda r: -r["trips"])
    hot = top[0]
    share = hot["trips"] / total
    agg_stage = _skew_stage(t_z.get("stages", []), par)
    m["step4_groupby"] = {
        **t_z,
        "zones": len(rows_z),
        "total_trips": total,
        "hot_zone": hot["pickup_zone"],
        "hot_trips": hot["trips"],
        "hot_revenue": hot["revenue"],
        "hot_share_pct": round(100 * share, 2),
        "second_zone": top[1]["pickup_zone"],
        "second_trips": top[1]["trips"],
        "hot_over_second": round(hot["trips"] / top[1]["trips"], 1),
        "top5": [{"zone": r["pickup_zone"], "trips": r["trips"], "share_pct": round(100 * r["trips"] / total, 2)}
                 for r in top[:5]],
        "heaviest_stage": {k: v for k, v in (agg_stage or {}).items() if k != "durations_ms"},
    }
    print(f"\n[4] Zona üzrə groupBy: {len(rows_z)} zona, cəmi {total:,} gediş | vaxt {t_z['runs_s']} s (median {t_z['median_s']} s)")
    print(f"    Hot zona: {hot['pickup_zone']} -> {hot['trips']:,} gediş = {100 * share:.2f}% (2-ci zona {top[1]['pickup_zone']}: "
          f"{top[1]['trips']:,} = {100 * top[1]['trips'] / total:.2f}%, fərq {hot['trips'] / top[1]['trips']:.1f}x)")
    if agg_stage:
        print(f"    groupBy ən uzun stage {agg_stage['stage_id']}: tasks={agg_stage['tasks']} min={agg_stage['min_ms']} ms "
              f"median={agg_stage['median_ms']} ms p90={agg_stage['p90_ms']} ms max={agg_stage['max_ms']} ms "
              f"(qismən aqreqasiya skew-i gizlədir)")

    # 4b. Skew-i görünən etmək: repartition(pickup_zone) + groupBy, AQE off, 200 shuffle partition
    #     (qismən aqreqasiya mümkün olmayan aqreqasiyaya ekvivalentdir: bütün sətirlər zona üzrə bir task-a gedir)
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "200")

    def plain_skew():
        return _biz_agg(clean.repartition("pickup_zone"))

    rows_p, t_p = run_timed(spark, "addım 4b — skew: repartition(zone)+groupBy, AQE off, 200",
                            plain_skew, repeats=3, stages=True)
    plain_stage = _skew_stage(t_p.get("stages", []), par)

    # 4c. Salting (N=16), eyni konfiqurasiya
    SALT = 16

    def salted_df():
        return _biz_salted(clean, SALT)

    rows_s, t_s = run_timed(spark, "addım 4c — salting N=16, AQE off, 200", salted_df, repeats=3, stages=True)
    salted_stage = _skew_stage(t_s.get("stages", []), par)

    def as_map(rows):
        return {r["pickup_zone"]: (r["trips"], r["revenue"], r["avg_distance_km"]) for r in rows}

    mp, ms = as_map(rows_p), as_map(rows_s)
    equal = mp == ms
    m["step4_skew"] = {
        "salt_n": SALT,
        "salt_expr": "pmod(xxhash64(trip_id), 16)",
        "config": "AQE=false, shuffle.partitions=200",
        "plain": {k: v for k, v in t_p.items() if k != "stages"},
        "plain_stages": _stages_brief(t_p.get("stages", [])),
        "plain_skew_stage": {k: v for k, v in (plain_stage or {}).items() if k != "durations_ms"},
        "salted": {k: v for k, v in t_s.items() if k != "stages"},
        "salted_stages": _stages_brief(t_s.get("stages", [])),
        "salted_skew_stage": {k: v for k, v in (salted_stage or {}).items() if k != "durations_ms"},
        "results_equal": equal,
        "zones_compared": len(mp),
        "plain_over_salted_speedup": round(t_p["median_s"] / t_s["median_s"], 2) if t_s["median_s"] else None,
        "max_task_reduction": round(plain_stage["max_ms"] / salted_stage["max_ms"], 2)
        if plain_stage and salted_stage and salted_stage["max_ms"] else None,
    }
    if plain_stage:
        skew_file = REPORTS / "skew_tasks.json"
        skew_file.write_text(json.dumps({
            "stage_id": plain_stage["stage_id"],
            "stage_name": plain_stage["name"],
            "config": "AQE=false, shuffle.partitions=200, repartition(pickup_zone)+groupBy",
            "hot_zone": hot["pickup_zone"],
            "hot_zone_share_pct": round(100 * share, 2),
            "tasks": plain_stage["tasks"],
            "min_ms": plain_stage["min_ms"],
            "median_ms": plain_stage["median_ms"],
            "p90_ms": plain_stage["p90_ms"],
            "max_ms": plain_stage["max_ms"],
            "durations_ms": plain_stage["durations_ms"],
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        m["step4_skew"]["skew_tasks_file"] = skew_file.relative_to(ROOT).as_posix()

    print(f"    Skew aqreqasiyası (AQE off, 200): plain {t_p['runs_s']} s | salted(N={SALT}) {t_s['runs_s']} s "
          f"| nəticə eyni: {equal}")
    if plain_stage:
        print(f"    Plain  stage {plain_stage['stage_id']}: tasks={plain_stage['tasks']} min={plain_stage['min_ms']} ms "
              f"median={plain_stage['median_ms']} ms p90={plain_stage['p90_ms']} ms max={plain_stage['max_ms']} ms")
    if salted_stage:
        print(f"    Salted stage {salted_stage['stage_id']}: tasks={salted_stage['tasks']} min={salted_stage['min_ms']} ms "
              f"median={salted_stage['median_ms']} ms p90={salted_stage['p90_ms']} ms max={salted_stage['max_ms']} ms")

    # 4d. Daha münasib shuffle sayı (16) ilə müqayisə, AQE off
    spark.conf.set("spark.sql.shuffle.partitions", "16")
    _, t_p16 = run_timed(spark, "addım 4d — plain, AQE off, 16", plain_skew, repeats=3, stages=True)
    _, t_s16 = run_timed(spark, "addım 4d — salted N=16, AQE off, 16", salted_df, repeats=3, stages=True)
    st_p16, st_s16 = _skew_stage(t_p16.get("stages", []), par), _skew_stage(t_s16.get("stages", []), par)
    m["step4_skew"]["aqe_off_16"] = {
        "plain": {k: v for k, v in t_p16.items() if k != "stages"},
        "salted": {k: v for k, v in t_s16.items() if k != "stages"},
        "plain_stages": _stages_brief(t_p16.get("stages", [])),
        "salted_stages": _stages_brief(t_s16.get("stages", [])),
        "plain_skew_stage": {k: v for k, v in (st_p16 or {}).items() if k != "durations_ms"},
        "salted_skew_stage": {k: v for k, v in (st_s16 or {}).items() if k != "durations_ms"},
        "plain_over_salted_speedup": round(t_p16["median_s"] / t_s16["median_s"], 2) if t_s16["median_s"] else None,
        "max_task_reduction": round(st_p16["max_ms"] / st_s16["max_ms"], 2)
        if st_p16 and st_s16 and st_s16["max_ms"] else None,
    }

    # 4e. Default konfiqurasiya (AQE on, 200) ilə müqayisə
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    _, t_pa = run_timed(spark, "addım 4e — plain, AQE on, 200", plain_skew, repeats=3, stages=True)
    _, t_sa = run_timed(spark, "addım 4e — salted N=16, AQE on, 200", salted_df, repeats=3, stages=True)
    m["step4_skew"]["aqe_on_200"] = {
        "plain": {k: v for k, v in t_pa.items() if k != "stages"},
        "salted": {k: v for k, v in t_sa.items() if k != "stages"},
        "plain_stages": _stages_brief(t_pa.get("stages", [])),
        "salted_stages": _stages_brief(t_sa.get("stages", [])),
        "plain_over_salted_speedup": round(t_pa["median_s"] / t_sa["median_s"], 2) if t_sa["median_s"] else None,
    }
    print(f"    AQE off, 16 partition: plain {t_p16['runs_s']} s (max task {st_p16['max_ms'] if st_p16 else '-'} ms) | "
          f"salted {t_s16['runs_s']} s (max task {st_s16['max_ms'] if st_s16 else '-'} ms)")
    print(f"    AQE on, 200 partition: plain {t_pa['runs_s']} s | salted {t_sa['runs_s']} s")

    # 4f. F.spark_partition_id() paylanması (maraqlı məsləhət)
    pid = clean.groupBy(F.spark_partition_id().alias("pid")).count().orderBy("pid").collect()
    m["step4_skew"]["partition_id_distribution"] = {
        "partitions": len(pid),
        "min_rows": min(r["count"] for r in pid),
        "max_rows": max(r["count"] for r in pid),
        "rows_per_partition": [r["count"] for r in pid],
    }
    print(f"    spark_partition_id: {len(pid)} partition, sətir sayı {min(r['count'] for r in pid):,} … "
          f"{max(r['count'] for r in pid):,}")


# --------------------------------------------------------------------------- #
# 5. Performans parametrləri
# --------------------------------------------------------------------------- #
def step5_perf(spark: SparkSession, clean: DataFrame, zones: DataFrame, m: dict) -> None:
    log.info("=== ADDIM 5: Performans parametrləri ===")
    zones_small = zones.select(F.col("zone_id").cast("int"), "district")

    # 5a. shuffle.partitions 200 vs 8 (AQE on / off), hər run təzə DataFrame
    old_parts = spark.conf.get("spark.sql.shuffle.partitions")
    old_aqe = spark.conf.get("spark.sql.adaptive.enabled")
    res_parts = {}
    for aqe in ("true", "false"):
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        for p in (200, 8):
            spark.conf.set("spark.sql.shuffle.partitions", str(p))
            _, t = run_timed(
                spark, f"addım 5a — shuffle.partitions={p} AQE={aqe}",
                lambda: _district_day_agg(clean, zones_small, broadcast=True), repeats=3,
            )
            res_parts[f"aqe_{aqe}_parts_{p}"] = t
    spark.conf.set("spark.sql.shuffle.partitions", old_parts)
    spark.conf.set("spark.sql.adaptive.enabled", old_aqe)
    m["step5_shuffle_partitions"] = res_parts

    # 5b. cache() ilə və onsuz — eyni DataFrame-dən iki aqreqasiya
    #     clean cache-i boşaldılır (blocking) ki, yaddaş rəqabəti ölçməni korlamasın.
    clean.unpersist(blocking=True)
    spark.catalog.clearCache()
    gc.collect()
    time.sleep(1.0)

    def base_df() -> DataFrame:
        raw = spark.read.parquet(TRIPS_GLOB)
        return (
            raw.filter((F.col("fare") > 0) & (F.col("distance_km") > 0) & F.col("pickup_ts").isNotNull()
                       & F.col("pickup_zone").isNotNull() & F.col("payment").isNotNull())
            .withColumn("payment_norm", F.lower(F.trim(F.col("payment"))))
            .withColumn("trip_day", F.to_date(F.col("pickup_ts")))
        )

    def agg1(df: DataFrame) -> DataFrame:
        return df.groupBy("payment_norm").agg(F.count("*").alias("trips"), F.round(F.sum("fare"), 2).alias("revenue"))

    def agg2(df: DataFrame) -> DataFrame:
        return df.groupBy("pickup_zone").agg(F.count("*").alias("trips"), F.round(F.avg("distance_km"), 3).alias("avg_dist"))

    def cache_case(aqe: str) -> dict:
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        spark.sparkContext.setJobDescription(f"addım 5b — cache() olmadan (AQE={aqe})")
        r1 = agg1(base_df()).collect()
        r2 = agg2(base_df()).collect()
        time.sleep(0.4)
        nocache = []
        for i in range(3):
            t0 = time.perf_counter()
            r1 = agg1(base_df()).collect()
            t1 = time.perf_counter() - t0
            t0 = time.perf_counter()
            r2 = agg2(base_df()).collect()
            t2 = time.perf_counter() - t0
            nocache.append({"agg1_s": round(t1, 3), "agg2_s": round(t2, 3), "total_s": round(t1 + t2, 3)})
            log.info("TIME step5b AQE=%s no-cache run=%d agg1=%.3f agg2=%.3f total=%.3f", aqe, i + 1, t1, t2, t1 + t2)
            time.sleep(0.2)

        spark.sparkContext.setJobDescription(f"addım 5b — cache() ilə (AQE={aqe})")
        t0 = time.perf_counter()
        base_c = base_df().persist(StorageLevel.MEMORY_AND_DISK)
        cached_rows = base_c.count()
        cache_build = time.perf_counter() - t0
        time.sleep(0.4)
        r1c = agg1(base_c).collect()
        r2c = agg2(base_c).collect()
        time.sleep(0.4)
        withcache = []
        for i in range(3):
            t0 = time.perf_counter()
            r1c = agg1(base_c).collect()
            t1 = time.perf_counter() - t0
            t0 = time.perf_counter()
            r2c = agg2(base_c).collect()
            t2 = time.perf_counter() - t0
            withcache.append({"agg1_s": round(t1, 3), "agg2_s": round(t2, 3), "total_s": round(t1 + t2, 3)})
            log.info("TIME step5b AQE=%s cache run=%d agg1=%.3f agg2=%.3f total=%.3f", aqe, i + 1, t1, t2, t1 + t2)
            time.sleep(0.2)
        base_c.unpersist(blocking=True)
        gc.collect()
        time.sleep(0.4)

        no_cache_med = round(statistics.median(x["total_s"] for x in nocache), 3)
        with_cache_med = round(statistics.median(x["total_s"] for x in withcache), 3)
        saved_per_round = round(no_cache_med - with_cache_med, 3)
        breakeven = round(cache_build / saved_per_round, 1) if saved_per_round > 0 else None
        return {
            "aqe": aqe,
            "rows": cached_rows,
            "no_cache": nocache,
            "no_cache_median_total_s": no_cache_med,
            "cache_build_s": round(cache_build, 3),
            "with_cache": withcache,
            "with_cache_median_total_s": with_cache_med,
            "with_cache_incl_build_s": round(cache_build + with_cache_med, 3),
            "saved_per_round_s": saved_per_round,
            "breakeven_rounds": breakeven,
            "results_equal": sorted((r["payment_norm"], r["trips"], r["revenue"]) for r in r1)
                             == sorted((r["payment_norm"], r["trips"], r["revenue"]) for r in r1c),
        }

    cases = {f"aqe_{aqe}": cache_case(aqe) for aqe in ("true", "false")}
    spark.conf.set("spark.sql.adaptive.enabled", old_aqe)
    spark.conf.set("spark.sql.shuffle.partitions", old_parts)
    m["step5_cache"] = cases
    print(f"\n[5] shuffle.partitions (district×gün aqreqasiyası, median s, 3 run):")
    for aqe in ("true", "false"):
        print(f"    AQE={aqe}: 200 -> {res_parts[f'aqe_{aqe}_parts_200']['median_s']} s | 8 -> {res_parts[f'aqe_{aqe}_parts_8']['median_s']} s")
    print(f"    cache() müqayisəsi (iki aqreqasiya, median s):")
    for k, c in cases.items():
        print(f"      {k}: olmadan {c['no_cache_median_total_s']} s ({[x['total_s'] for x in c['no_cache']]}) | "
              f"ilə {c['with_cache_median_total_s']} s ({[x['total_s'] for x in c['with_cache']]}) + cache qurma {c['cache_build_s']} s "
              f"| qənaət {c['saved_per_round_s']} s/raund -> zərərsizlik {c['breakeven_rounds']} raund")


# --------------------------------------------------------------------------- #
# 6. Data lake
# --------------------------------------------------------------------------- #
def step6_lake(spark: SparkSession, agg_b: DataFrame, clean: DataFrame, m: dict) -> None:
    log.info("=== ADDIM 6: Data lake ===")
    if LAKE_DIR.exists():
        shutil.rmtree(LAKE_DIR)
    spark.sparkContext.setJobDescription("addım 6a — gün üzrə partitionlanmış Parquet yaz")
    out = agg_b.select("district", "trip_day", "trips", "revenue", "avg_distance_km")
    t0 = time.perf_counter()
    out.write.mode("overwrite").partitionBy("trip_day").parquet(LAKE_DIR.as_posix())
    write_s = round(time.perf_counter() - t0, 3)

    day_dirs = sorted(p for p in LAKE_DIR.iterdir() if p.is_dir() and p.name.startswith("trip_day="))
    parquet_files = sorted(LAKE_DIR.rglob("*.parquet"))
    total_files = sorted(p for p in LAKE_DIR.rglob("*") if p.is_file())

    lake = spark.read.parquet(LAKE_DIR.as_posix())
    lake_rows = lake.count()
    lake_parts = lake.rdd.getNumPartitions()

    # Partition pruning: bir günü filtrlə
    def one_day_df():
        return spark.read.parquet(LAKE_DIR.as_posix()).filter(F.col("trip_day") == F.lit(FILTER_DAY))

    one_day = one_day_df()
    plan = explain_text(one_day)
    plan_file = save_explain("step6_pruning.txt", plan)
    day_rows = one_day.count()
    one_day_parts = one_day.rdd.getNumPartitions()
    day_files = sorted(p.name for p in (LAKE_DIR / f"trip_day={FILTER_DAY}").glob("*.parquet"))
    pruning_ok = ("PartitionFilters" in plan and FILTER_DAY in plan and one_day_parts < lake_parts)
    _, t_day = run_timed(spark, "addım 6b — lake: bir gün filtri (pruning)", one_day_df, repeats=3)

    # DuckDB ilə ədalətli müqayisə (eyni district×gün aqreqasiyası, xam parquet üzərində)
    import duckdb

    duck_sql = f"""
        SELECT z.district,
               CAST(t.pickup_ts AS DATE) AS trip_day,
               COUNT(*) AS trips,
               ROUND(SUM(t.fare), 2) AS revenue,
               ROUND(AVG(t.distance_km), 3) AS avg_distance_km
        FROM read_parquet('{TRIPS_GLOB}') t
        JOIN read_csv_auto('{ZONES_CSV}') z ON t.pickup_zone = z.zone_id
        WHERE t.fare > 0 AND t.distance_km > 0
        GROUP BY 1, 2
        ORDER BY 1, 2
    """.strip()
    duck_day_sql = f"""
        SELECT z.district,
               COUNT(*) AS trips,
               ROUND(SUM(t.fare), 2) AS revenue,
               ROUND(AVG(t.distance_km), 3) AS avg_distance_km
        FROM read_parquet('{TRIPS_GLOB}') t
        JOIN read_csv_auto('{ZONES_CSV}') z ON t.pickup_zone = z.zone_id
        WHERE t.fare > 0 AND t.distance_km > 0
          AND CAST(t.pickup_ts AS DATE) = DATE '{FILTER_DAY}'
        GROUP BY 1
        ORDER BY 1
    """.strip()
    duck_lake_sql = f"""
        SELECT district, trips, revenue, avg_distance_km
        FROM read_parquet('{(LAKE_DIR / f'trip_day={FILTER_DAY}' / '*.parquet').as_posix()}')
        ORDER BY district
    """.strip()

    def duck_time(sql: str, runs: int = 3):
        times, rows = [], None
        for _ in range(runs):
            t0 = time.perf_counter()
            dcon = duckdb.connect()
            rows = dcon.execute(sql).fetchall()
            times.append(round(time.perf_counter() - t0, 3))
            dcon.close()
        return rows, times

    dres, duck_times = duck_time(duck_sql)
    dday, duck_day_times = duck_time(duck_day_sql)
    dlake, duck_lake_times = duck_time(duck_lake_sql)
    duck_med = round(statistics.median(duck_times), 3)
    duck_day_med = round(statistics.median(duck_day_times), 3)
    duck_lake_med = round(statistics.median(duck_lake_times), 3)
    spark_med = m.get("step3", {}).get("broadcast_df", {}).get("median_s")

    duck_tot = (sum(r[2] for r in dres), round(sum(r[3] for r in dres), 2))
    spark_rows = agg_b.collect()
    spark_tot = (sum(r["trips"] for r in spark_rows), round(sum(r["revenue"] for r in spark_rows), 2))

    (EXPLAIN_DIR / "step6_duckdb.sql").write_text(duck_sql + "\n", encoding="utf-8")
    (EXPLAIN_DIR / "step6_duckdb_day.sql").write_text(duck_day_sql + "\n", encoding="utf-8")

    m["step6_lake"] = {
        "lake_dir": LAKE_DIR.relative_to(ROOT).as_posix(),
        "partition_key": "trip_day",
        "write_time_s": write_s,
        "day_folders": len(day_dirs),
        "parquet_files": len(parquet_files),
        "total_files_incl_success": len(total_files),
        "files_per_day_min": min(len(list(d.glob("*.parquet"))) for d in day_dirs),
        "files_per_day_max": max(len(list(d.glob("*.parquet"))) for d in day_dirs),
        "first_days": [d.name for d in day_dirs[:3]],
        "last_days": [d.name for d in day_dirs[-2:]],
        "lake_rows": lake_rows,
        "lake_partitions_default_read": lake_parts,
        "filter_day": FILTER_DAY,
        "filter_day_rows": day_rows,
        "filter_day_files": day_files,
        "filter_day_partitions": one_day_parts,
        "partition_pruning_ok": pruning_ok,
        "explain_file": plan_file,
        "spark_filter_day": t_day,
        "duckdb_sql_file": "reports/explain/step6_duckdb.sql",
        "duckdb_runs_s": duck_times,
        "duckdb_median_s": duck_med,
        "duckdb_day_runs_s": duck_day_times,
        "duckdb_day_median_s": duck_day_med,
        "duckdb_lake_day_runs_s": duck_lake_times,
        "duckdb_lake_day_median_s": duck_lake_med,
        "duckdb_day_rows": len(dday),
        "duckdb_lake_day_rows": len(dlake),
        "spark_broadcast_median_s": spark_med,
        "duckdb_vs_spark_speedup": round(spark_med / duck_med, 2) if spark_med and duck_med else None,
        "duckdb_totals": {"trips": duck_tot[0], "revenue": duck_tot[1]},
        "spark_totals": {"trips": spark_tot[0], "revenue": spark_tot[1]},
        "duckdb_equals_spark": duck_tot == spark_tot and len(dres) == len(spark_rows),
    }

    log.info("lake: %d qovluq, %d parquet fayl, write=%.2fs | pruning=%s (parts %d -> %d) | duckdb=%.2fs spark=%.2fs",
             len(day_dirs), len(parquet_files), write_s, pruning_ok, lake_parts, one_day_parts, duck_med, spark_med or -1)
    print(f"\n[6] Data lake: {LAKE_DIR.relative_to(ROOT).as_posix()} — {len(day_dirs)} qovluq (trip_day=…), "
          f"{len(parquet_files)} parquet fayl ({m['step6_lake']['files_per_day_min']}–{m['step6_lake']['files_per_day_max']} fayl/gün), "
          f"yazma {write_s} s")
    print(f"    Bir gün filtri (trip_day='{FILTER_DAY}'): {day_rows} sətir, fayl {day_files}, partition: {lake_parts} -> {one_day_parts}, "
          f"partition pruning: {pruning_ok}, Spark vaxtı {t_day['runs_s']} s")
    print(f"    DuckDB xam aqreqasiya: {duck_times} s (median {duck_med} s) | Spark broadcast median {spark_med} s")
    print(f"    DuckDB bir gün (xam): {duck_day_times} s (median {duck_day_med} s) | DuckDB lake bir gün: {duck_lake_times} s "
          f"(median {duck_lake_med} s)")
    print(f"    DuckDB/Spark nəticə eyni: {m['step6_lake']['duckdb_equals_spark']} "
          f"(trips {duck_tot[0]:,}, revenue {duck_tot[1]:,.2f})")


# --------------------------------------------------------------------------- #
def main() -> None:
    global MEASUREMENTS
    ap = argparse.ArgumentParser(description="Həftə 5 PySpark pipeline (M2026201206)")
    ap.add_argument("--steps", default="1,2,3,4,5,6", help="icra olunacaq addımlar, vergüllə")
    ap.add_argument("--hold", type=int, default=0, help="sonda Spark UI-ı açıq saxlamaq üçün saniyə")
    ap.add_argument("--out", default=str(MEASUREMENTS), help="ölçmələrin yazılacağı JSON faylı")
    args = ap.parse_args()
    steps = {int(x) for x in args.steps.split(",") if x.strip()}

    MEASUREMENTS = Path(args.out)

    setup_logging()
    REPORTS.mkdir(parents=True, exist_ok=True)
    if MEASUREMENTS.exists():
        m = json.loads(MEASUREMENTS.read_text(encoding="utf-8"))
    else:
        m = {}
    m["meta"] = {
        "student_id": STUDENT_ID,
        "app_name": APP_NAME,
        "started_at": datetime.now().isoformat(timespec="seconds"),
        "hardware": hardware(),
    }
    save_measurements(m)

    t0 = time.perf_counter()
    spark = build_session()
    session_build_s = round(time.perf_counter() - t0, 3)
    m["meta"]["session_build_s"] = session_build_s
    log.info("Spark session: app=%s master=%s ui=%s (qurulma %.2fs)", spark.sparkContext.appName,
             spark.sparkContext.master, spark.sparkContext.uiWebUrl, session_build_s)
    print(f"Spark UI: {_rest_base(spark)} | app: {spark.sparkContext.appName} | master: {spark.sparkContext.master} "
          f"| session qurulması {session_build_s} s")

    trips, zones = step1_prep(spark, m)
    save_measurements(m)

    clean = None
    agg_b = None
    if steps & {2, 3, 4, 5, 6}:
        clean = step2_clean(spark, trips, m)
        save_measurements(m)
    if steps & {3, 6}:
        agg_b = step3_join(spark, clean, zones, m)
        save_measurements(m)
    if 4 in steps:
        step4_skew(spark, clean, m)
        save_measurements(m)
    if 5 in steps:
        step5_perf(spark, clean, zones, m)
        save_measurements(m)
    if 6 in steps:
        step6_lake(spark, agg_b, clean, m)
        save_measurements(m)

    m["meta"]["finished_at"] = datetime.now().isoformat(timespec="seconds")
    m["meta"]["total_time_s"] = round(
        (datetime.fromisoformat(m["meta"]["finished_at"]) - datetime.fromisoformat(m["meta"]["started_at"])).total_seconds(), 1
    )
    save_measurements(m)
    log.info("Hazır: %s", MEASUREMENTS)

    if args.hold > 0:
        print(f"\nSpark UI açıqdır: {_rest_base(spark)} — {args.hold} saniyə gözlənilir...")
        time.sleep(args.hold)
    spark.stop()


if __name__ == "__main__":
    main()
