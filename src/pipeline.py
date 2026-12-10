import csv
import importlib.metadata
import json
import platform
import time
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
from pyspark.sql import functions as F, types as T
from pyspark.sql.pandas.types import to_arrow_schema

from .reference import prepare_reference, sha256_file
from .runtime import open_catalog, start_spark
from .settings import ROOT, local_file_uri, public_text, write_public_json as write_json
from .transformations import compute_statistics, gold_version, quality_summary, top_ten, transform_silver


def log(message):
    print(f"[{datetime.now().astimezone().isoformat(timespec='seconds')}] {message}", flush=True)


def save_frame(frame, path):
    # Экспортируются только уже вычисленные Spark результаты; CSV не служит заменой Iceberg.
    frame = frame.select(*[F.to_json(name).alias(name) if isinstance(field.dataType, (T.ArrayType, T.StructType, T.MapType))
        else F.col(name) for name, field in zip(frame.columns, frame.schema.fields)])
    # csv.writer сохраняет nullable int64 (snapshot ID) без потери точности через float64/Pandas.
    with Path(path).open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(frame.columns)
        writer.writerows(tuple(public_text(value) for value in row) for row in frame.toLocalIterator())


def as_arrow(frame):
    # Через драйвер проходит только малый вариант или готовая агрегация, а не весь исходный CSV.
    return pa.Table.from_pandas(frame.toPandas(), schema=to_arrow_schema(frame.schema), preserve_index=False)


def ingest_bronze(catalog, config, source_hash):
    identifier = "bronze.vacancies"
    if catalog.table_exists(identifier):
        table = catalog.load_table(identifier)
        if table.properties.get("source.sha256") != source_hash or table.properties.get("ingestion.complete") != "true":
            raise RuntimeError("Bronze содержит другой/незавершённый импорт; выберите новую директорию Lakehouse")
        log("Bronze: повторно используется проверенный полный импорт")
        return table, sum(row["record_count"] for row in table.inspect.files().to_pylist())
    catalog.create_namespace_if_not_exists("bronze")
    with config["source_csv"].open(encoding="utf-8-sig", newline="") as stream:
        columns = next(csv.reader(stream))
    schema = pa.schema([pa.field(name, pa.string()) for name in columns])
    table = catalog.create_table(identifier, schema=schema, properties={
        "format-version": "2", "write.format.default": "parquet", "source.sha256": source_hash,
        "ingestion.complete": "false", "description": "Все ИТ-вакансии, исходные поля без типизации"})
    reader = pacsv.open_csv(config["source_csv"],
        read_options=pacsv.ReadOptions(block_size=32 * 1024 * 1024, encoding="utf8"),
        parse_options=pacsv.ParseOptions(newlines_in_values=True),
        convert_options=pacsv.ConvertOptions(column_types={name: pa.string() for name in columns}, strings_can_be_null=False))
    rows = 0
    for index, batch in enumerate(reader, 1):
        table.append(pa.Table.from_batches([batch], schema=schema))
        rows += batch.num_rows
        if index % 5 == 0:
            log(f"Bronze: загружено {rows:,} строк")
    with table.transaction() as transaction:
        transaction.set_properties({"ingestion.complete": "true", "source.rows": str(rows)})
    if not all(str(field.field_type) == "string" for field in table.schema().fields):
        raise AssertionError("Bronze должен содержать только строки")
    return table, rows


def write_silver(catalog, frame):
    catalog.create_namespace_if_not_exists("silver")
    data = as_arrow(frame)
    if catalog.table_exists("silver.vacancies"):
        table = catalog.load_table("silver.vacancies")
        table.overwrite(data)
    else:
        table = catalog.create_table("silver.vacancies", schema=data.schema,
            properties={"format-version": "2", "write.format.default": "parquet"})
        with table.update_spec() as update:
            update.add_field("published_at", "month", "published_month")
        table.append(data)
    return table


def write_gold(catalog, statistics, config):
    catalog.create_namespace_if_not_exists("gold")
    old = as_arrow(gold_version(statistics, config["old_salary_threshold"]))
    new = as_arrow(gold_version(statistics, config["new_salary_threshold"]))
    if catalog.table_exists("gold.skill_salaries"):
        table = catalog.load_table("gold.skill_salaries")
        if "hw3" in table.refs():
            with table.manage_snapshots() as management:
                management.remove_tag("hw3")
        table.overwrite(old, snapshot_properties={"salary.threshold": str(config["old_salary_threshold"]), "lab.version": "hw3"})
    else:
        table = catalog.create_table("gold.skill_salaries", schema=old.schema,
            properties={"format-version": "2", "write.format.default": "parquet"})
        table.append(old, snapshot_properties={"salary.threshold": str(config["old_salary_threshold"]), "lab.version": "hw3"})
    old_snapshot = table.current_snapshot().snapshot_id
    with table.manage_snapshots() as management:
        management.create_tag(old_snapshot, "hw3")
    table.overwrite(new, snapshot_properties={"salary.threshold": str(config["new_salary_threshold"]), "lab.version": "threshold10"})
    return table, old_snapshot, table.current_snapshot().snapshot_id


def reconcile(spark, statistics, old_gold, config, provenance):
    output = config["results_directory"]
    schema = "k INT, skills_json STRING, vacancy_count LONG, salary_count LONG, median_salary DOUBLE"
    # csv.writer ЛР3 экранирует JSON-кавычки удвоением, а Spark по умолчанию ожидает backslash.
    reference = (spark.read.option("header", True).option("escape", '"').schema(schema).csv(local_file_uri(output / "reference_hw3_statistics.csv"))
        .withColumn("skills", F.from_json("skills_json", "array<string>"))
        .drop("skills_json").alias("r"))
    current = statistics.alias("c")
    compatibility = current.join(reference, ["k", "skills"], "full")
    legacy_median_equal = (F.col("c.hw3_median_raw").eqNullSafe(F.col("r.median_salary"))
        | (F.abs(F.col("c.hw3_median_raw") - F.col("r.median_salary")) <= 0.000001))
    mismatch = (F.col("c.vacancy_count").isNull() | F.col("r.vacancy_count").isNull()
        | ~F.col("c.vacancy_count").eqNullSafe(F.col("r.vacancy_count"))
        | ~F.col("c.hw3_salary_count").eqNullSafe(F.col("r.salary_count"))
        | ~F.coalesce(legacy_median_equal, F.lit(False)))
    mismatch_count = compatibility.filter(mismatch).count()
    if mismatch_count:
        save_frame(compatibility.filter(mismatch).select("k", "skills", F.col("c.vacancy_count").alias("current_count"),
            F.col("r.vacancy_count").alias("reference_count")), output / "hw3_compatibility_errors.csv")
        raise AssertionError(f"Расхождения в режиме прежней методики ЛР3: {mismatch_count}")
    (output / "hw3_compatibility_errors.csv").unlink(missing_ok=True)

    comparison = (old_gold.alias("g").join(reference, ["k", "skills"], "full").select("k", "skills",
        F.col("g.vacancy_count").alias("vacancy_count"), F.col("r.vacancy_count").alias("hw3_vacancy_count"),
        F.col("g.salary_count").alias("salary_count"), F.col("r.salary_count").alias("hw3_salary_count"),
        F.col("g.median_salary_net_rub").alias("median_salary_net_rub"),
        F.when(F.col("r.salary_count") >= config["old_salary_threshold"], F.col("r.median_salary")).alias("hw3_median_threshold30")))
    metrics = comparison.agg(F.count("*").alias("stacks_compared"),
        F.sum((~F.col("vacancy_count").eqNullSafe(F.col("hw3_vacancy_count"))).cast("long")).alias("frequency_mismatches"),
        F.sum((~F.col("salary_count").eqNullSafe(F.col("hw3_salary_count"))).cast("long")).alias("changed_salary_counts"),
        F.sum((~F.col("median_salary_net_rub").eqNullSafe(F.col("hw3_median_threshold30"))).cast("long")).alias("changed_medians")).first().asDict()
    top = top_ten(old_gold).select("k", "skills", "rank").join(comparison, ["k", "skills"]).orderBy("k", "rank")
    save_frame(top, output / "hw3_top10_comparison.csv")
    info = {"reference": provenance, "compatibility_mismatches": mismatch_count, **metrics,
        "explanation": [
            "Частоты сопоставляются на одной выборке и при одинаковой нормализации навыков.",
            "Совместимый расчёт использует только RUR/RUB и gross=false, как в ЛР3; сравниваются все стеки и точные медианы до порога.",
            "Основная витрина добавляет пересчитанные gross и валютные зарплаты; значения вне диапазона качества исключаются только из медиан.",
            f"В ЛР3 порог {provenance['original_min_salary_n']} использовался для ранжирования прироста зарплаты; в этой работе версии явно имеют пороги 30 и 10."]}
    write_json(output / "hw3_reconciliation.json", info)
    return info


def compare_versions(old, new, output):
    joined = old.alias("o").join(new.alias("n"), ["k", "skills"], "full")
    difference = joined.select("k", "skills", F.col("o.vacancy_count").alias("old_count"),
        F.col("n.vacancy_count").alias("new_count"), F.col("o.salary_count").alias("old_salary_count"),
        F.col("n.salary_count").alias("new_salary_count"),
        F.col("o.median_salary_net_rub").alias("old_median"), F.col("n.median_salary_net_rub").alias("new_median"))
    metrics = difference.groupBy("k").agg(F.count("*").alias("stacks"),
        F.sum(F.col("old_median").isNotNull().cast("long")).alias("visible_at_30"),
        F.sum(F.col("new_median").isNotNull().cast("long")).alias("visible_at_10"),
        F.sum((F.col("old_median").isNull() & F.col("new_median").isNotNull()).cast("long")).alias("new_visible_medians"),
        F.sum((~F.col("old_count").eqNullSafe(F.col("new_count"))).cast("long")).alias("count_changes"),
        F.sum((~F.col("old_salary_count").eqNullSafe(F.col("new_salary_count"))).cast("long")).alias("salary_count_changes"),
        F.sum((F.col("old_median").isNotNull() & ~F.col("old_median").eqNullSafe(F.col("new_median"))).cast("long")).alias("existing_median_changes"))
    rows = [row.asDict() for row in metrics.orderBy("k").collect()]
    if any(row[key] != 0 for row in rows for key in ("count_changes", "salary_count_changes", "existing_median_changes")):
        raise AssertionError("Изменение порога повлияло на частоты или прежние видимые медианы")
    save_frame(difference.filter(F.col("old_median").isNull() & F.col("new_median").isNotNull()).orderBy("k", "skills"), output / "newly_visible_medians.csv")
    write_json(output / "version_comparison.json", rows)
    return rows


def run(config):
    started = time.monotonic()
    output = config["results_directory"]
    output.mkdir(parents=True, exist_ok=True)
    if not config["source_csv"].is_file():
        raise FileNotFoundError(f"Исходный CSV не найден: {public_text(str(config['source_csv']))}")
    log("Проверка SHA-256 исходника и подготовка эталона ЛР3")
    source_hash = sha256_file(config["source_csv"])
    provenance = prepare_reference(config)
    catalog = open_catalog(config)
    log("Этап 1: загрузка всех исходных строк в Iceberg Bronze")
    bronze, bronze_rows = ingest_bronze(catalog, config, source_hash)
    spark = start_spark(config)
    try:
        log("Этап 2: Spark читает Bronze через общий SQLite-каталог, строит Silver и проверки качества")
        bronze_frame = spark.sql("SELECT * FROM lakehouse.bronze.vacancies")
        if any(not isinstance(field.dataType, T.StringType) for field in bronze_frame.schema.fields):
            raise AssertionError("Spark видит нестроковую колонку Bronze")
        spark_bronze_rows = bronze_frame.count()
        if spark_bronze_rows != bronze_rows:
            raise AssertionError("PyIceberg и Spark прочитали разное число строк Bronze")
        rates = spark.read.option("header", True).csv(local_file_uri(ROOT / "data" / "exchange_rates.csv"))
        selected = transform_silver(bronze_frame, rates, config).cache()
        quality = quality_summary(selected)
        write_json(output / "data_quality.json", quality)
        rejected = selected.filter(~F.col("is_valid"))
        save_frame(rejected.select("source", "vacancy_id_raw", "name", "quality_issues"), output / "quarantine.csv")
        save_frame(selected.filter(F.size("quality_issues") > 0).select("source", "vacancy_id_raw", "name", "published_at",
            "snapshot_date", "salary_from_raw", "salary_to_raw", "currency_code", "gross", "salary_net_candidate",
            "salary_net_rub", "quality_issues"), output / "quality_issues.csv")
        silver = write_silver(catalog, selected.filter("is_valid"))
        write_json(output / "silver_partitions.json", silver.inspect.partitions().to_pylist())
        write_json(output / "schemas.json", {"bronze": str(bronze.schema()), "silver": str(silver.schema()), "silver_partition_spec": str(silver.spec())})
        selected.unpersist()
        spark.catalog.clearCache()
        log("Этап 3: точные медианы и частоты всех одиночных навыков, пар и троек в Spark")
        spark.catalog.refreshTable("lakehouse.silver.vacancies")
        silver_frame = spark.sql("SELECT * FROM lakehouse.silver.vacancies")
        statistics = compute_statistics(silver_frame).cache()
        stack_rows = statistics.count()
        save_frame(statistics.orderBy("k", "skills"), output / "spark_full_statistics.csv")
        old_gold = gold_version(statistics, config["old_salary_threshold"])
        log("Этап 4: полная сверка прежней методики и топ-10 с ЛР3")
        reconciliation = reconcile(spark, statistics, old_gold, config, provenance)
        log("Этап 5: создание метки hw3 и перезапись витрины с порогом 10")
        gold, old_snapshot, new_snapshot = write_gold(catalog, statistics, config)
        statistics.unpersist()
        spark.catalog.clearCache()
        spark.catalog.refreshTable("lakehouse.gold.skill_salaries")
        old = spark.sql("SELECT * FROM lakehouse.gold.skill_salaries VERSION AS OF 'hw3'")
        new = spark.sql("SELECT * FROM lakehouse.gold.skill_salaries")
        comparison = compare_versions(old, new, output)
        for name, frame in (("hw3", old), ("threshold10", new)):
            save_frame(top_ten(frame), output / f"top10_frequency_{name}.csv")
            save_frame(top_ten(frame, median_ranking=True), output / f"top10_salary_{name}.csv")
        snapshots = spark.sql("SELECT * FROM lakehouse.gold.skill_salaries.snapshots ORDER BY committed_at")
        history = spark.sql("SELECT * FROM lakehouse.gold.skill_salaries.history ORDER BY made_current_at")
        refs = spark.sql("SELECT * FROM lakehouse.gold.skill_salaries.refs ORDER BY name")
        save_frame(snapshots, output / "gold_snapshots.csv")
        save_frame(history, output / "gold_history.csv")
        save_frame(refs, output / "gold_refs.csv")
        write_json(output / "gold_snapshots_pyiceberg.json", gold.inspect.snapshots().to_pylist())
        write_json(output / "gold_refs_pyiceberg.json", gold.inspect.refs().to_pylist())
        # Проверяем чтение настоящей метки ещё и вторым движком, а не подставляем ID вручную.
        tagged = gold.snapshot_by_name("hw3")
        pyiceberg_old = gold.scan(snapshot_id=tagged.snapshot_id, selected_fields=("min_salary_count",)).to_arrow()
        pyiceberg_new = gold.scan(selected_fields=("min_salary_count",)).to_arrow()
        if set(pyiceberg_old.column(0).to_pylist()) != {30} or set(pyiceberg_new.column(0).to_pylist()) != {10}:
            raise AssertionError("Чтение версий PyIceberg не подтвердило пороги 30/10")
        if pyiceberg_old.num_rows != stack_rows or pyiceberg_new.num_rows != stack_rows:
            raise AssertionError("Число строк двух версий не совпало")
        evidence = output / "spark_sql_evidence.txt"
        plan = bronze_frame._jdf.queryExecution().executedPlan().toString()
        evidence.write_text(public_text("SELECT * FROM lakehouse.bronze.vacancies\n" + plan
            + "\n\nSELECT * FROM lakehouse.gold.skill_salaries VERSION AS OF 'hw3'\n"
            + old._jdf.queryExecution().executedPlan().toString()
            + "\n\n-- snapshots\n" + snapshots._jdf.showString(100, 0, False)
            + "\n-- refs\n" + refs._jdf.showString(100, 0, False)), encoding="utf-8")
        summary = {"status": "completed", "variant": config["variant"], "source_sha256": source_hash,
            "source_bytes": config["source_csv"].stat().st_size, "bronze_rows": bronze_rows,
            "spark_bronze_rows": spark_bronze_rows, "silver_rows": quality["valid_rows"], "gold_rows": stack_rows,
            "quality": quality, "hw3_reconciliation": reconciliation, "version_comparison": comparison,
            "hw3_snapshot_id": old_snapshot, "current_snapshot_id": new_snapshot,
            "gold_snapshot_count": len(gold.metadata.snapshots), "pyiceberg_tag_read_verified": True,
            "spark_sql_direct_iceberg_reads_verified": True, "duration_seconds": round(time.monotonic() - started, 2),
            "executed_at": datetime.now().astimezone().isoformat(), "reference_date": config["reference_date"],
            "python": platform.python_version(), "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
            "versions": {name: importlib.metadata.version(name) for name in ("pyspark", "pyiceberg", "pyarrow", "pandas", "sqlalchemy")}}
        write_json(output / "run_summary.json", summary)
        log(f"Готово: Bronze={bronze_rows:,}, Silver={quality['valid_rows']:,}, Gold={stack_rows:,}")
        return summary
    finally:
        spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergCatalog(
            spark._jsparkSession, "lakehouse").close()
        spark.stop()
        catalog.engine.dispose()
        # После закрытия обоих движков основной файл SQLite содержит все коммиты.
        import sqlite3
        from contextlib import closing
        with closing(sqlite3.connect(config["lakehouse_directory"] / "catalog.sqlite", timeout=30)) as connection:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
