#!/usr/bin/env python3
"""Repeatable local Spark pipeline for the US Accidents project."""
from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[1])).resolve()
sys.path.insert(0, str(ROOT / "src"))

LOG = logging.getLogger("accidents")


def setup_logging() -> None:
    (ROOT / "logs").mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.StreamHandler(), logging.FileHandler(ROOT / "logs/pipeline.log", encoding="utf-8")])


def paths() -> dict[str, Path]:
    import yaml
    config_path = ROOT / "config/project.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8")) if config_path.exists() else {}
    configured = config.get("paths", {})
    return {
        "source": (ROOT / os.environ.get("DATASET_PATH", config.get("dataset_path", "US_Accidents_March23.csv"))).resolve(),
        "silver": ROOT / configured.get("silver", "data/processed/accidents"),
        "gold": ROOT / configured.get("gold", "data/analytics"),
        "metrics": ROOT / configured.get("metrics", "outputs/metrics"),
        "charts": ROOT / configured.get("charts", "outputs/charts"),
        "models": ROOT / configured.get("models", "outputs/models"),
    }


def validate_source() -> dict:
    source = paths()["source"]
    if not source.is_file():
        raise FileNotFoundError(f"Dataset not found: {source}")
    if source.stat().st_size == 0:
        raise ValueError("Dataset file is empty")
    record_count = 0
    width_errors = 0
    with source.open("r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header:
            for row in reader:
                record_count += 1
                width_errors += len(row) != len(header)
    if not header:
        raise ValueError("CSV header is missing")
    required = {"ID", "Severity", "Start_Time", "End_Time", "Timezone", "State", "Weather_Condition", "Visibility(mi)"}
    missing = sorted(required.difference(header))
    if missing:
        raise ValueError(f"Required columns are missing: {missing}")
    if width_errors:
        raise ValueError(f"CSV contains {width_errors} records with a field count different from the header")
    info = {"path": str(source), "size_bytes": source.stat().st_size, "format": "CSV", "columns": len(header),
            "logical_records": record_count, "malformed_width_records": width_errors,
            "header": header, "checked_at_utc": datetime.now(timezone.utc).isoformat()}
    (ROOT / "outputs/metrics").mkdir(parents=True, exist_ok=True)
    (ROOT / "outputs/metrics/dataset_info.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
    LOG.info("Source validated: %s (%s bytes, %s columns)", source.name, info["size_bytes"], info["columns"])
    return info


def spark_session():
    import yaml
    config = yaml.safe_load((ROOT / "config/project.yaml").read_text(encoding="utf-8"))
    spark_config = config.get("spark", {})
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName("USAccidentsBigData")
            .master(os.environ.get("SPARK_MASTER", spark_config.get("master", "local[4]")))
            .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", spark_config.get("shuffle_partitions", 8)))
            .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", spark_config.get("driver_memory", "4g")))
            .config("spark.sql.session.timeZone", spark_config.get("timezone", "UTC"))
            .config("spark.sql.parquet.compression.codec", "snappy")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .getOrCreate())


def build_silver() -> None:
    from pyspark.sql import functions as F
    p = paths()
    source_info = validate_source()
    source = source_info["path"]
    spark = spark_session()
    try:
        raw = (spark.read.option("header", True).option("mode", "PERMISSIVE")
               .option("encoding", "UTF-8").csv(source))
        # Project only fields used by analysis before the ID shuffle; this bounds
        # temporary disk use on the 8 GiB classroom machine.
        retained = ["ID", "Severity", "Start_Time", "End_Time", "Timezone", "Start_Lat", "Start_Lng",
                    "Temperature(F)", "Humidity(%)", "Visibility(mi)", "Distance(mi)",
                    "Wind_Speed(mph)", "Pressure(in)", "Precipitation(in)", "Weather_Condition",
                    "State", "Junction", "Traffic_Signal", "Crossing", "Railway"]
        raw = raw.select(*retained)
        # Explicitly cast analytical fields; retain the selected source fields.
        c = raw.withColumn("start_ts", F.to_timestamp("Start_Time")) \
               .withColumn("end_ts", F.to_timestamp("End_Time")) \
               .withColumn("source_timezone", F.col("Timezone")) \
               .withColumn("severity", F.col("Severity").cast("int")) \
               .withColumn("start_lat", F.col("Start_Lat").cast("double")) \
               .withColumn("start_lng", F.col("Start_Lng").cast("double")) \
               .withColumn("temperature_f", F.col("Temperature(F)").cast("double")) \
               .withColumn("humidity_pct", F.col("Humidity(%)").cast("double")) \
               .withColumn("visibility_mi", F.col("Visibility(mi)").cast("double")) \
               .withColumn("distance_mi", F.col("Distance(mi)").cast("double")) \
               .withColumn("wind_speed_mph", F.col("Wind_Speed(mph)").cast("double")) \
               .withColumn("pressure_in", F.col("Pressure(in)").cast("double")) \
               .withColumn("precipitation_in", F.col("Precipitation(in)").cast("double"))
        c = c.withColumn("duration_min", (F.col("end_ts").cast("long") - F.col("start_ts").cast("long")) / 60.0) \
             .withColumn("event_date", F.to_date("start_ts")) \
             .withColumn("event_hour", F.hour("start_ts")) \
             .withColumn("weekday_num", F.dayofweek("start_ts")) \
             .withColumn("is_weekend", F.dayofweek("start_ts").isin(1, 7))
        weekday_names = F.array(F.lit("Sunday"), F.lit("Monday"), F.lit("Tuesday"), F.lit("Wednesday"), F.lit("Thursday"), F.lit("Friday"), F.lit("Saturday"))
        c = c.withColumn("weekday", weekday_names[F.col("weekday_num") - 1])
        c = c.withColumn("duration_valid", F.col("duration_min").between(0.01, 10080.0))
        # Core validity rules: retain valid records, remove duplicate IDs and rows
        # without a parseable start, valid severity, or stable identifier.
        eligible = c.filter(F.col("ID").isNotNull() & F.col("start_ts").isNotNull() & F.col("severity").between(1, 4))
        from pyspark.sql import Window
        completeness_fields = ["end_ts", "source_timezone", "start_lat", "start_lng", "temperature_f", "humidity_pct",
                               "visibility_mi", "distance_mi", "wind_speed_mph", "pressure_in", "precipitation_in",
                               "Weather_Condition", "State", "Junction", "Traffic_Signal", "Crossing", "Railway"]
        completeness = sum(F.col(name).isNotNull().cast("int") for name in completeness_fields)
        # Pick the most complete duplicate, then use source fields as a stable
        # tie-break so repeated runs do not depend on Spark partition order.
        tie_breakers = [F.coalesce(F.col(name).cast("string"), F.lit("")).asc() for name in retained if name != "ID"]
        dedupe_window = Window.partitionBy("ID").orderBy(completeness.desc(), *tie_breakers)
        clean = (eligible.withColumn("_completeness", completeness)
                 .withColumn("_duplicate_rank", F.row_number().over(dedupe_window))
                 .filter(F.col("_duplicate_rank") == 1)
                 .drop("_completeness", "_duplicate_rank"))
        LOG.info("Writing Silver Parquet to %s", p["silver"])
        clean.coalesce(12).write.mode("overwrite").option("compression", "snappy").parquet(str(p["silver"]))
        silver = spark.read.parquet(str(p["silver"]))
        agg = silver.agg(
            F.count("*").alias("rows_silver"),
            F.sum(F.col("start_ts").isNull().cast("long")).alias("missing_start"),
            F.sum(F.col("end_ts").isNull().cast("long")).alias("missing_end"),
            F.sum((F.col("duration_min") <= 0).cast("long")).alias("nonpositive_duration"),
            F.sum((F.col("duration_min") > 10080).cast("long")).alias("duration_over_7d"),
            F.sum(F.col("visibility_mi").isNull().cast("long")).alias("missing_visibility"),
            F.sum((~F.col("start_lat").between(-90, 90) | ~F.col("start_lng").between(-180, 180)).cast("long")).alias("invalid_coordinates"),
            F.countDistinct("State").alias("states"),
        ).first().asDict()
        p["metrics"].mkdir(parents=True, exist_ok=True)
        quality = {"source_rows": int(source_info["logical_records"]), **{k: (int(v) if v is not None else 0) for k, v in agg.items()},
                   "excluded_duration_outliers_from_duration_tests": int(agg.get("duration_over_7d") or 0),
                   "rules": ["unique ID (row with most populated analytical fields retained; ties sorted by source fields)", "parseable Start_Time", "Severity in 1..4", "duration analysis uses 0 < duration <= 10080 minutes", "coordinate and null anomalies are measured, not dropped", "Start_Time and End_Time are analyzed as source wall-clock times; Timezone is retained as metadata and no UTC conversion is applied"]}
        (p["metrics"] / "data_quality.json").write_text(json.dumps(quality, indent=2), encoding="utf-8")
        LOG.info("Silver completed: %s rows", quality["rows_silver"])
    finally:
        spark.stop()


def save_table(df, name: str, spark) -> None:
    p = paths()
    p["gold"].mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").option("header", True).csv(str(p["gold"] / f"{name}_csv"))
    df.write.mode("overwrite").parquet(str(p["gold"] / name))
    # A single-part CSV is convenient for COPY into PostgreSQL; mart tables are small.
    part_dir = p["gold"] / f"{name}_csv"
    part_files = list(part_dir.glob("part-*.csv"))
    if part_files:
        target = p["gold"] / f"{name}.csv"
        with target.open("wb") as out:
            for idx, f in enumerate(part_files):
                with f.open("rb") as src:
                    if idx == 0:
                        shutil.copyfileobj(src, out)
                    else:
                        next(src, None)
                        shutil.copyfileobj(src, out)
        shutil.rmtree(part_dir)


def build_marts() -> None:
    from pyspark.sql import functions as F
    p = paths()
    spark = spark_session()
    try:
        d = spark.read.parquet(str(p["silver"]))
        valid_duration = d.filter(F.col("duration_valid"))
        overview = d.agg(F.count("*").alias("accident_count"),
                         F.sum(F.col("duration_valid").cast("long")).alias("duration_count"),
                         F.avg(F.when(F.col("duration_valid"), F.col("duration_min"))).alias("avg_duration_min"),
                         F.countDistinct("State").alias("state_count"), F.min("event_date").alias("min_date"),
                         F.max("event_date").alias("max_date"), F.avg("severity").alias("avg_severity"))
        weather = d.withColumn("weather_condition", F.coalesce(F.col("Weather_Condition"), F.lit("Unknown"))) \
                   .groupBy("weather_condition", "severity").agg(F.count("*").alias("accident_count"))
        month_state = d.withColumn("event_month", F.trunc("event_date", "month"))
        weather_slice = month_state.withColumn("weather_condition", F.coalesce(F.col("Weather_Condition"), F.lit("Unknown"))) \
                    .groupBy("event_month", F.col("State").alias("state"), "severity", "weather_condition") \
                    .agg(F.count("*").alias("accident_count"))
        visibility = (valid_duration.withColumn("visibility_band", F.when(F.col("visibility_mi").isNull(), "Unknown")
                       .when(F.col("visibility_mi") < 1, "<1 mi").when(F.col("visibility_mi") < 5, "1–<5 mi")
                       .when(F.col("visibility_mi") < 10, "5–<10 mi").otherwise("10+ mi"))
                      .groupBy("visibility_band").agg(F.count("*").alias("accident_count"),
                          F.avg("duration_min").alias("mean_duration_min"), F.expr("percentile_approx(duration_min, 0.5, 10000)").alias("median_duration_min")))
        visibility_slice = (valid_duration.withColumn("event_month", F.trunc("event_date", "month"))
                      .withColumn("visibility_band", F.when(F.col("visibility_mi").isNull(), "Unknown")
                       .when(F.col("visibility_mi") < 1, "<1 mi").when(F.col("visibility_mi") < 5, "1–<5 mi")
                       .when(F.col("visibility_mi") < 10, "5–<10 mi").otherwise("10+ mi"))
                      .groupBy("event_month", F.col("State").alias("state"), "severity", "visibility_band")
                      .agg(F.count("*").alias("accident_count"), F.avg("duration_min").alias("mean_duration_min"),
                           F.expr("percentile_approx(duration_min, 0.5, 10000)").alias("median_duration_min")))
        time = d.groupBy("weekday_num", "weekday", "event_hour", "is_weekend") \
                .agg(F.count("*").alias("accident_count"))
        time_slice = month_state.groupBy("event_month", F.col("State").alias("state"), "severity", "weekday_num", "weekday", "event_hour", "is_weekend") \
                .agg(F.count("*").alias("accident_count"))
        daily = d.filter(F.col("event_date").isNotNull()).groupBy("event_date", "is_weekend") \
                .agg(F.count("*").alias("accident_count"))
        geo = d.groupBy(F.col("State").alias("state")).agg(F.count("*").alias("accident_count"),
              F.avg("severity").alias("mean_severity"), F.avg("start_lat").alias("mean_lat"), F.avg("start_lng").alias("mean_lng"))
        geo_slice = month_state.groupBy("event_month", F.col("State").alias("state"), "severity") \
              .agg(F.count("*").alias("accident_count"), F.avg("start_lat").alias("mean_lat"), F.avg("start_lng").alias("mean_lng"))
        kpi_slice = month_state.groupBy("event_month", F.col("State").alias("state"), "severity") \
              .agg(F.count("*").alias("accident_count"), F.sum(F.col("duration_valid").cast("long")).alias("duration_count"),
                   F.avg(F.when(F.col("duration_valid"), F.col("duration_min")).otherwise(None)).alias("avg_duration_min"))
        facilities = []
        for col_name in ["Junction", "Traffic_Signal", "Crossing", "Railway"]:
            bit = F.lower(F.col(col_name).cast("string")).isin("true", "1", "yes")
            facilities.append(d.groupBy(F.lit(col_name).alias("feature"), bit.alias("present"), "severity")
                              .agg(F.count("*").alias("accident_count")))
        facility = facilities[0]
        for t in facilities[1:]:
            facility = facility.unionByName(t)
        # Keep the established dashboard marts plus the additional infrastructure mart.
        for name, frame in [("mart_accidents_overview", overview), ("mart_weather_severity", weather),
                            ("mart_visibility_duration", visibility), ("mart_accidents_time", time),
                            ("mart_accidents_geo", geo), ("mart_infrastructure_severity", facility),
                            ("mart_accidents_daily_counts", daily), ("mart_weather_severity_slice", weather_slice),
                            ("mart_visibility_duration_slice", visibility_slice), ("mart_accidents_time_slice", time_slice),
                            ("mart_accidents_geo_slice", geo_slice), ("mart_accidents_kpi_slice", kpi_slice)]:
            save_table(frame, name, spark)
            LOG.info("Gold mart saved: %s", name)
    finally:
        spark.stop()


def analyze_hypotheses() -> None:
    import numpy as np
    from scipy.stats import chi2_contingency, spearmanr, kruskal, mannwhitneyu
    from pyspark.sql import functions as F
    p = paths()
    spark = spark_session()
    results = {"note": "Association tests describe the dataset, not causation. Severity is traffic impact, not human injury severity."}
    try:
        d = spark.read.parquet(str(p["silver"]))
        # H1: merge sparse weather labels into Other before testing.
        w = d.withColumn("weather", F.coalesce(F.col("Weather_Condition"), F.lit("Unknown")))
        top = [r["weather"] for r in w.groupBy("weather").count().filter(F.col("count") >= 1000).select("weather").collect()]
        wc = (w.withColumn("weather_group", F.when(F.col("weather").isin(top), F.col("weather")).otherwise("Other"))
              .groupBy("weather_group", "severity").count().collect())
        weather_names = sorted({r["weather_group"] for r in wc}); severities = sorted({r["severity"] for r in wc})
        matrix = np.zeros((len(weather_names), len(severities)), dtype=float)
        wi = {x:i for i,x in enumerate(weather_names)}; si = {x:i for i,x in enumerate(severities)}
        for r in wc: matrix[wi[r["weather_group"]], si[r["severity"]]] = r["count"]
        chi, pv, dof, _ = chi2_contingency(matrix)
        n = matrix.sum(); cramer = float(np.sqrt(chi / (n * max(1, min(matrix.shape[0]-1, matrix.shape[1]-1)))))
        results["h1_weather_severity"] = {"test":"chi-square independence", "chi2":float(chi), "degrees_freedom":int(dof), "p_value":float(pv), "cramers_v":cramer,
            "p_value_display":("<1e-300 (floating-point underflow)" if pv == 0 else f"{pv:.4g}"),
            "n":int(n), "weather_groups":len(weather_names), "severity_levels":severities,
            "significant_at_0_05":bool(pv < .05), "weather_counts_by_severity":[r.asDict() for r in wc],
            "interpretation":"A significant result indicates association; Cramer's V describes effect size. Rare weather labels (<1000) are pooled into Other."}
        # H2: bounded deterministic sample to keep driver memory low; robust group test on same sample.
        import yaml
        analysis_config = yaml.safe_load((ROOT / "config/project.yaml").read_text(encoding="utf-8")).get("analysis", {})
        sample_fraction = float(analysis_config.get("visibility_sample_fraction", 0.0125))
        sample_threshold = max(1, min(9999, round(sample_fraction * 10000)))
        sample = (d.filter(F.col("duration_valid") & F.col("visibility_mi").isNotNull() & (F.col("visibility_mi") >= 0)
                           & (F.pmod(F.xxhash64(F.col("ID"), F.lit(2026)), F.lit(10000)) < sample_threshold))
                  .select("visibility_mi", "duration_min", "event_date").toPandas())
        if len(sample) < 100:
            raise RuntimeError(f"Too few visibility-duration observations in sample: {len(sample)}")
        rho, sp = spearmanr(sample["visibility_mi"], sample["duration_min"])
        bins = np.select([sample.visibility_mi < 1, sample.visibility_mi < 5, sample.visibility_mi < 10], [0,1,2], default=3)
        groups = [sample.loc[bins == i, "duration_min"].to_numpy() for i in range(4)]
        groups = [g for g in groups if len(g) >= 2]
        hstat, hp = kruskal(*groups)
        results["h2_visibility_duration"] = {"test":"Spearman rank correlation and Kruskal-Wallis", "sample_n":int(len(sample)),
            "spearman_rho":float(rho), "spearman_p_value":float(sp), "kruskal_h":float(hstat), "kruskal_p_value":float(hp),
            "significant_at_0_05":bool(sp < .05), "group_difference_significant_at_0_05":bool(hp < .05),
            "sample_seed":2026,"sampling":f"Deterministic full-period hash sample: xxhash64(ID, seed) modulo 10,000 < {sample_threshold} (about {sample_threshold / 100:.2f}%); valid duration 0–7 days",
            "interpretation":("No statistically significant monotonic relationship was detected at alpha=0.05; the direction 'lower visibility means longer duration' is not supported. Group distributions may still differ." if sp >= .05 else "A statistically significant monotonic association was detected; its magnitude and direction must be interpreted using Spearman rho, without causal claims."),
            "warning":"Very large datasets can make tiny associations statistically significant; inspect rho and group medians."}
        # H3: full Spark count table and chi-square association of weekday with hour.
        tc = d.groupBy("weekday_num", "weekday", "event_hour").count().collect()
        days = sorted({int(r["weekday_num"]) for r in tc}); hours = sorted({int(r["event_hour"]) for r in tc if r["event_hour"] is not None})
        tm = np.zeros((len(days), len(hours)), dtype=float); di={x:i for i,x in enumerate(days)}; hi={x:i for i,x in enumerate(hours)}
        for r in tc:
            if r["event_hour"] is not None: tm[di[int(r["weekday_num"])],hi[int(r["event_hour"])]] = r["count"]
        ch3, p3, dof3, _ = chi2_contingency(tm)
        weekend = d.groupBy("is_weekend").count().collect()
        daily_rows = d.filter(F.col("event_date").isNotNull()).groupBy("event_date", "is_weekend").count().collect()
        from datetime import timedelta
        observed_counts = {r["event_date"]: int(r["count"]) for r in daily_rows}
        bounds = d.agg(F.min("event_date").alias("start"), F.max("event_date").alias("end")).first()
        calendar = []
        current = bounds["start"]
        while current <= bounds["end"]:
            calendar.append((current, observed_counts.get(current, 0)))
            current += timedelta(days=1)
        weekday_daily = np.array([n for day,n in calendar if day.weekday() < 5], dtype=float)
        weekend_daily = np.array([n for day,n in calendar if day.weekday() >= 5], dtype=float)
        mw_stat, mw_p = mannwhitneyu(weekday_daily, weekend_daily, alternative="two-sided")
        results["h3_weekday_hour"] = {"test":"chi-square independence (weekday × hour)", "chi2":float(ch3), "degrees_freedom":int(dof3), "p_value":float(p3),
            "n":int(tm.sum()), "significant_at_0_05":bool(p3 < .05), "peak_hour":int(max(tc, key=lambda r:r["count"])["event_hour"]),
            "p_value_display":("<1e-300 (floating-point underflow)" if p3 == 0 else f"{p3:.4g}"),
            "weekend_vs_weekday_counts":[r.asDict() for r in weekend], "counts_by_weekday_hour":[r.asDict() for r in tc],
            "daily_count_test":"Mann-Whitney U on all calendar dates from min to max, including zero-event days",
            "calendar_days_weekday":int(len(weekday_daily)), "calendar_days_weekend":int(len(weekend_daily)),
            "calendar_includes_zero_event_days":True,
            "mean_accidents_per_calendar_weekday":float(weekday_daily.mean()), "mean_accidents_per_calendar_weekend":float(weekend_daily.mean()),
            "daily_count_u":float(mw_stat), "daily_count_p_value":float(mw_p),
            "daily_count_difference_significant_at_0_05":bool(mw_p < .05)}
        # Reshape indicators to a long table so each feature compares True/False/Unknown independently.
        indicators = d.select("severity", F.expr("stack(4, 'Junction', cast(Junction as string), 'Traffic_Signal', cast(Traffic_Signal as string), 'Crossing', cast(Crossing as string), 'Railway', cast(Railway as string)) as (feature, level)"))
        fc = indicators.groupBy("feature", F.coalesce("level", F.lit("Unknown")).alias("level"), "severity").count().collect()
        tests = {}
        for feature in ["Junction","Traffic_Signal","Crossing","Railway"]:
            levels = sorted({r["level"] for r in fc if r["feature"] == feature}); sevs=sorted({r["severity"] for r in fc if r["feature"] == feature})
            m=np.zeros((len(levels),len(sevs))); fi={x:i for i,x in enumerate(levels)}; fj={x:i for i,x in enumerate(sevs)}
            for r in fc:
                if r["feature"] == feature: m[fi[r["level"]],fj[r["severity"]]]=r["count"]
            if m.shape[0]>1 and m.shape[1]>1:
                stat,pv,_,_=chi2_contingency(m); tests[feature]={"chi2":float(stat),"p_value":float(pv),"p_value_display":("<1e-300 (floating-point underflow)" if pv == 0 else f"{pv:.4g}"),"n":int(m.sum()),"levels":levels,"significant_at_0_05":bool(pv<.05)}
        results["additional_infrastructure_severity"] = tests
    finally:
        spark.stop()
    p["metrics"].mkdir(parents=True, exist_ok=True)
    out = p["metrics"] / "hypotheses.json"
    out.write_text(json.dumps(results, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    LOG.info("Hypothesis results saved: %s", out)


def run_ml() -> None:
    from pyspark.sql import functions as F
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import VectorAssembler, StandardScaler
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.evaluation import ClusteringEvaluator
    p=paths(); spark=spark_session()
    try:
        d=spark.read.parquet(str(p["silver"]))
        sample=(d.filter(F.col("visibility_mi").isNotNull() & F.col("temperature_f").isNotNull() & F.col("humidity_pct").isNotNull()
                         & (F.pmod(F.xxhash64(F.col("ID"), F.lit(2026)), F.lit(100000)) < 1800))
                .select(F.col("start_lat").alias("lat"),F.col("start_lng").alias("lng"),F.col("event_hour").cast("double").alias("hour"),
                        F.col("visibility_mi").alias("visibility"),F.col("temperature_f").alias("temperature"),F.col("humidity_pct").alias("humidity"))
                .dropna())
        assembler=VectorAssembler(inputCols=["lat","lng","hour","visibility","temperature","humidity"],outputCol="features_raw",handleInvalid="skip")
        scaler=StandardScaler(inputCol="features_raw",outputCol="features",withMean=True,withStd=True)
        km=KMeans(k=4,seed=2026,featuresCol="features",predictionCol="cluster",maxIter=25)
        model=Pipeline(stages=[assembler,scaler,km]).fit(sample)
        predicted=model.transform(sample)
        score=ClusteringEvaluator(featuresCol="features",predictionCol="cluster",metricName="silhouette").evaluate(predicted)
        n=predicted.count()
        centers=model.stages[-1].clusterCenters()
        p["models"].mkdir(parents=True,exist_ok=True)
        model.write().overwrite().save(str(p["models"]/"kmeans_pipeline"))
        profile_fields = [("mean_lat", F.avg("lat")), ("mean_lng", F.avg("lng")), ("mean_hour", F.avg("hour")),
                          ("mean_visibility_mi", F.avg("visibility")), ("mean_temperature_f", F.avg("temperature")),
                          ("mean_humidity_pct", F.avg("humidity"))]
        profile_agg = [F.count("*").alias("cluster_n")] + [expr.alias(name) for name, expr in profile_fields]
        cluster_profiles = [row.asDict() for row in predicted.groupBy("cluster").agg(*profile_agg).orderBy("cluster").collect()]
        metrics={"method":"Spark MLlib KMeans", "k":4,"sample_n":n,"silhouette_euclidean":float(score),"seed":2026,
                 "features":["start latitude","start longitude","hour of day","visibility","temperature","humidity"],
                 "limitations":"Exploratory clusters of locations and recorded conditions, not crash-risk groups; standardized inputs; deterministic full-period hash sample about 1.8%; does not imply causality.",
                 "centers_standardized":[[float(x) for x in c] for c in centers],
                 "cluster_profiles_original_units":cluster_profiles}
        (p["metrics"]/"ml_metrics.json").write_text(json.dumps(metrics,indent=2),encoding="utf-8")
        centers_df=spark.createDataFrame([(i,)+tuple(float(x) for x in c) for i,c in enumerate(centers)],
          ["cluster","lat_z","lng_z","hour_z","visibility_z","temperature_z","humidity_z"])
        centers_df.coalesce(1).write.mode("overwrite").option("header",True).csv(str(p["gold"]/"mart_ml_clusters_tmp"))
        part=list((p["gold"]/"mart_ml_clusters_tmp").glob("part-*.csv"))
        if part: shutil.copyfile(part[0],p["gold"]/"mart_ml_clusters.csv")
        shutil.rmtree(p["gold"]/"mart_ml_clusters_tmp",ignore_errors=True)
        LOG.info("ML completed: sample=%d silhouette=%.4f",n,score)
    finally: spark.stop()


def main() -> None:
    setup_logging()
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage",choices=["validate","build-silver","build-marts","hypotheses","ml","all"])
    args=parser.parse_args()
    actions={"validate":validate_source,"build-silver":build_silver,"build-marts":build_marts,"hypotheses":analyze_hypotheses,"ml":run_ml}
    if args.stage=="all":
        for name in ["validate","build-silver","build-marts","hypotheses","ml"]: actions[name]()
    else: actions[args.stage]()

if __name__=="__main__": main()
