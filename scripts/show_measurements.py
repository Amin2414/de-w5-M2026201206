"""reports/measurements.json faylından hesabat cədvəllərini çap edir.

    python scripts/show_measurements.py            # bütün bölmələr
    python scripts/show_measurements.py skew perf  # seçilmiş bölmələr
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
M = json.loads((ROOT / "reports" / "measurements.json").read_text(encoding="utf-8"))


def head(title: str) -> None:
    print(f"\n=== {title} " + "=" * max(0, 78 - len(title)))


def prep() -> None:
    s = M["step1"]
    head("1. Hazırlıq")
    print(f"Fayllar            : {', '.join(s['trips_files'])} (+ zones csv)")
    print(f"Sətir sayı         : {s['rows']:,}  (count {s['count_time_s']} s)")
    print(f"Partition (RDD)    : {s['rdd_partitions']}  (defaultParallelism {s['default_parallelism']})")
    print(f"Aylar              : {s['per_month']}")
    print(f"Gün / zona         : {s['distinct_days']} gün, {s['zones_rows']} zona")
    print(f"Sxem               : {s['schema_ddl']}")
    print(f"Spark              : {s['spark_version']}, app={s['app_name']}, master={s['master']}, "
          f"shuffle.partitions={s['shuffle_partitions']}, AQE={s['aqe']}")


def clean() -> None:
    s = M["step2"]
    head("2. Təmizləmə")
    print(f"Ödəniş (xam)       : {s['payment_raw']}")
    print(f"Ödəniş (təmiz)     : {s['payment_norm']}")
    print(f"Etibarsız gedişlər : {s['invalid']}")
    print(f"Atılan / qalan     : {s['dropped_rows']:,} ({s['dropped_pct']}%) / {s['clean_rows']:,}")
    print(f"Qaydalar           : {s['rules']}")
    print(f"Naməlum ödəniş     : {s['unknown_payment_after_norm'] or 'yoxdur'}")


def join() -> None:
    s = M["step3"]
    head("3. Join və aqreqasiya (rayon × gün)")
    print(f"Nəticə sətirləri   : {s['rows']}   DF==SQL: {s['df_equals_sql']}   DF==SMJ: {s['df_equals_non_broadcast']}")
    for key, label in (("broadcast_df", "DataFrame broadcast"), ("spark_sql", "Spark SQL (hint)"),
                       ("non_broadcast", "Broadcast-sız (SMJ)")):
        v = s[key]
        print(f"{label:<20}: runs={v['runs_s']}  median={v['median_s']} s  join={v['join_type']}  "
              f"icra={v.get('executed_join_type')}")
    print(f"Broadcast / SMJ    : {round(s['non_broadcast']['median_s'] / s['broadcast_df']['median_s'], 2)}x sürətli")
    print(f"Ən yüksək gəlir    : {s['top5_by_revenue'][0]}")


def skew() -> None:
    s = M["step4_groupby"]
    k = M["step4_skew"]
    head("4. Skew və salting")
    print(f"groupBy(zone)      : {s['zones']} zona, {s['total_trips']:,} gediş, median {s['median_s']} s")
    print(f"Hot zona           : {s['hot_zone']} -> {s['hot_trips']:,} gediş = {s['hot_share_pct']}% "
          f"(2-ci zona {s['second_zone']}: {s['second_trips']:,} = {round(100 * s['second_trips'] / s['total_trips'], 2)}%, "
          f"{s['hot_over_second']}x)")
    print(f"Top-5              : {s['top5']}")
    hs = s.get("heaviest_stage")
    if hs:
        print(f"groupBy ən uzun stage: {hs['stage_id']} tasks={hs['tasks']} min={hs['min_ms']} med={hs['median_ms']} "
              f"p90={hs['p90_ms']} max={hs['max_ms']} ms")
    print(f"Salting            : N={k['salt_n']}, salt={k['salt_expr']}, nəticə eyni: {k['results_equal']} "
          f"({k['zones_compared']} zona)")
    for label, block in (("AQE off, 200", k), ("AQE off, 16", k["aqe_off_16"]), ("AQE on, 200", k["aqe_on_200"])):
        p, sa = block["plain"], block["salted"]
        ps, ss = block.get("plain_skew_stage"), block.get("salted_skew_stage")
        print(f"{label:<14}: plain {p['runs_s']} median {p['median_s']} s"
              + (f" [max task {ps['max_ms']} ms, med {ps['median_ms']} ms]" if ps else "")
              + f"  |  salted {sa['runs_s']} median {sa['median_s']} s"
              + (f" [max task {ss['max_ms']} ms, med {ss['median_ms']} ms]" if ss else "")
              + f"  -> {block.get('plain_over_salted_speedup')}x")
    if k.get("max_task_reduction"):
        print(f"Max task azalması  : {k['max_task_reduction']}x (AQE off, 200);  "
              f"{k['aqe_off_16'].get('max_task_reduction')}x (AQE off, 16)")
    pd = k["partition_id_distribution"]
    print(f"spark_partition_id : {pd['partitions']} partition, sətir {pd['min_rows']:,} … {pd['max_rows']:,}")


def perf() -> None:
    p = M["step5_shuffle_partitions"]
    c = M["step5_cache"]
    head("5. Performans parametrləri")
    print("shuffle.partitions (district×gün aqreqasiyası, median s, 3 run):")
    for aqe in ("true", "false"):
        a200, a8 = p[f"aqe_{aqe}_parts_200"], p[f"aqe_{aqe}_parts_8"]
        print(f"  AQE={aqe:<5}: 200 -> {a200['median_s']} s {a200['runs_s']}   |   8 -> {a8['median_s']} s {a8['runs_s']}")
    print("cache() ilə / onsuz (eyni DataFrame-dən iki aqreqasiya: payment_norm, pickup_zone):")
    for key, v in c.items():
        print(f"  {key}: olmadan median {v['no_cache_median_total_s']} s {[x['total_s'] for x in v['no_cache']]}"
              f"  |  ilə median {v['with_cache_median_total_s']} s {[x['total_s'] for x in v['with_cache']]}"
              f"  + cache qurma {v['cache_build_s']} s")
        print(f"      qənaət {v['saved_per_round_s']} s/raund -> zərərsizlik {v['breakeven_rounds']} raund; "
              f"nəticə eyni: {v['results_equal']}; sətir: {v['rows']:,}")


def lake() -> None:
    s = M["step6_lake"]
    head("6. Data lake və DuckDB")
    print(f"Lake               : {s['lake_dir']} (partition açarı: {s['partition_key']})")
    print(f"Qovluq / fayl      : {s['day_folders']} qovluq, {s['parquet_files']} parquet fayl "
          f"({s['files_per_day_min']}–{s['files_per_day_max']} fayl/gün), yazma {s['write_time_s']} s, sətir {s['lake_rows']}")
    print(f"Pruning            : trip_day='{s['filter_day']}' -> {s['filter_day_rows']} sətir, fayl {s['filter_day_files']}")
    print(f"Partition sayı     : lake {s['lake_partitions_default_read']} -> filtr {s['filter_day_partitions']} "
          f"| pruning: {s['partition_pruning_ok']} | Spark vaxtı {s['spark_filter_day']['runs_s']} s")
    print(f"DuckDB xam aqreq.  : {s['duckdb_runs_s']} s (median {s['duckdb_median_s']} s)  |  Spark broadcast median "
          f"{s['spark_broadcast_median_s']} s  -> DuckDB {s['duckdb_vs_spark_speedup']}x sürətli")
    print(f"DuckDB bir gün xam : {s['duckdb_day_runs_s']} s (median {s['duckdb_day_median_s']} s)")
    print(f"DuckDB lake bir gün: {s['duckdb_lake_day_runs_s']} s (median {s['duckdb_lake_day_median_s']} s)")
    print(f"Nəticə eyni        : {s['duckdb_equals_spark']}  DuckDB={s['duckdb_totals']}  Spark={s['spark_totals']}")


def meta() -> None:
    m = M["meta"]
    h = m["hardware"]
    head("Maşın və sessiya")
    print(f"CPU                : {h['cpu']} — {h['physical_cores']} fiziki / {h['logical_cpus']} məntiqi nüvə")
    print(f"RAM                : {h['ram_gb']} GB | OS: {h['os']} | Python {h['python']}")
    print(f"Spark              : {M['step1']['spark_version']} | app={m['app_name']} | master={M['step1']['master']}")
    print(f"Sessiya qurulması  : {m['session_build_s']} s | ümumi icra: {m['total_time_s']} s ({m['started_at']} -> {m['finished_at']})")


SECTIONS = {"meta": meta, "prep": prep, "clean": clean, "join": join, "skew": skew, "perf": perf, "lake": lake}

if __name__ == "__main__":
    names = sys.argv[1:] or list(SECTIONS)
    for n in names:
        SECTIONS[n]()
    print()
