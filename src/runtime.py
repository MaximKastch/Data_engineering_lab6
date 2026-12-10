import json
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

from .settings import ROOT, local_file_uri


def open_catalog(config):
    from pyiceberg.catalog import load_catalog

    base = config["lakehouse_directory"]
    base.mkdir(parents=True, exist_ok=True)
    # В WAL Spark-читатели не блокируют коммиты PyIceberg в общий каталог.
    with closing(sqlite3.connect(base / "catalog.sqlite", timeout=30)) as connection:
        connection.execute("PRAGMA journal_mode=WAL").fetchone()
    return load_catalog(
        "lakehouse", type="sql", uri=f"sqlite:///{(base / 'catalog.sqlite').as_posix()}?timeout=30",
        warehouse=local_file_uri(base / "warehouse"), **{"py-io-impl": "src.local_io.LocalArrowFileIO"},
    )


def start_spark(config):
    marker = ROOT / ".runtime" / "java.json"
    if os.name == "nt" and marker.exists():
        java_info = json.loads(marker.read_text(encoding="utf-8"))
        os.environ["JAVA_HOME"] = str(ROOT / ".runtime" / java_info["directory"])
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    local_temp = ROOT / ".runtime" / "spark-temp"
    local_temp.mkdir(parents=True, exist_ok=True)
    os.environ["SPARK_LOCAL_DIRS"] = str(local_temp)
    import pyspark
    os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).resolve().parent)
    from pyspark.sql import SparkSession

    jars = sorted((ROOT / ".runtime" / "jars").glob("*.jar"))
    if len(jars) < 2:
        raise RuntimeError("Run scripts/setup_runtime.py first: Iceberg and SQLite JARs are missing")
    base = config["lakehouse_directory"]
    builder = (SparkSession.builder.master(config["spark_master"])
        .appName("Lab6-Python-Vacancies-Lakehouse")
        .config("spark.driver.memory", config["spark_driver_memory"])
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "Europe/Moscow")
        .config("spark.sql.shuffle.partitions", str(config["shuffle_partitions"]))
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        # local[2]: JAR доступны в том же процессе, передача через Spark FileServer не нужна.
        # extraClassPath также обходит жёсткий вызов Winutils chmod при spark.jars на Windows.
        .config("spark.driver.extraClassPath", os.pathsep.join(str(path) for path in jars))
        .config("spark.executor.extraClassPath", os.pathsep.join(str(path) for path in jars))
        .config("spark.hadoop.fs.file.impl", "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config("spark.sql.catalog.lakehouse.uri", f"jdbc:sqlite:{(base / 'catalog.sqlite').as_posix()}")
        .config("spark.sql.catalog.lakehouse.jdbc.schema-version", "V0")
        # Схема уже создана PyIceberg. getTables() в init Iceberg 1.9 оставляет SQLite-курсор
        # открытым; повторная инициализация не нужна и удерживала старый read snapshot.
        .config("spark.sql.catalog.lakehouse.jdbc.init-catalog-tables", "false")
        .config("spark.sql.catalog.lakehouse.jdbc.journal_mode", "WAL")
        .config("spark.sql.catalog.lakehouse.jdbc.busy_timeout", "30000")
        .config("spark.sql.catalog.lakehouse.warehouse", local_file_uri(base / "warehouse"))
        .config("spark.sql.catalog.lakehouse.cache-enabled", "false")
        .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
