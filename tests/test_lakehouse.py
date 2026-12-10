import tempfile
import csv
import json
import unittest
from pathlib import Path

import pyarrow as pa
from pyspark.sql import functions as F

from src.runtime import open_catalog, start_spark
from src.settings import load_config
from src.transformations import compute_statistics, gold_version, transform_silver


class SparkTransformationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory(prefix="lab6 tests with spaces ")
        cls.config = load_config()
        cls.config["lakehouse_directory"] = Path(cls.temporary.name)
        catalog = open_catalog(cls.config)
        catalog.engine.dispose()
        cls.spark = start_spark(cls.config)

    @classmethod
    def tearDownClass(cls):
        cls.spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergCatalog(
            cls.spark._jsparkSession, "lakehouse").close()
        cls.spark.stop()
        cls.temporary.cleanup()

    def raw(self, changes):
        base = dict(source="hh", vacancy_id="1", status="active", snapshot_date="2024-06-15",
            published_at="2024-06-09", area="Москва", employer_id="123", employer_inn="00123",
            employer_ogrn="000123", employer_name="Test", name="Python Developer", role="Программист, разработчик",
            sphere="IT", salary_from="100000", salary_to="", currency="RUR", gross="false",
            experience="1-3", schedule="remote", employment="full", key_skills="Python;SQL", description="test", url="https://example.test")
        selects = []
        for index, change in enumerate(changes, 1):
            row = {**base, "vacancy_id": str(index), **change}
            expressions = []
            for key, value in row.items():
                literal = "NULL" if value is None else "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"
                expressions.append(f"CAST({literal} AS STRING) AS `{key}`")
            selects.append("SELECT " + ", ".join(expressions))
        return self.spark.sql(" UNION ALL ".join(selects))

    def rates(self):
        return self.spark.sql("""SELECT '2024-06-07' rate_date, 'USD' currency_code, '100' rub_per_unit
            UNION ALL SELECT '2024-06-10', 'USD', '200'""")

    def test_gross_forex_weekend_and_skill_normalization(self):
        raw = self.raw([{"gross": "true", "key_skills": " Python ;python;\tSQL  ;  "},
            {"currency": "USD", "salary_from": "100", "salary_to": "200"}])
        rows = transform_silver(raw, self.rates(), self.config).orderBy("vacancy_id").collect()
        self.assertEqual(rows[0].salary_net_rub, 87000.0)
        self.assertEqual(rows[0].skills, ["python", "sql"])
        self.assertEqual(rows[0].employer_inn, "00123")
        self.assertEqual(rows[1].salary_net_rub, 15000.0)
        self.assertEqual(str(rows[1].exchange_rate_date), "2024-06-07")
        self.assertTrue(all(row.is_valid for row in rows))

    def test_invalid_values_do_not_become_zero_or_remove_vacancies(self):
        raw = self.raw([{"salary_from": "NaN"}, {"salary_from": "100000", "salary_to": "50000"},
            {"salary_from": "5000"}, {"gross": "unknown"}, {"currency": "UNKNOWN"},
            {"salary_from": "", "salary_to": "", "gross": "", "key_skills": ""},
            {"published_at": "2099-01-01"}])
        rows = transform_silver(raw, self.rates(), self.config).orderBy("vacancy_id").collect()
        self.assertEqual(len(rows), 7)
        self.assertTrue(all(row.salary_net_rub is None for row in rows[:6]))
        self.assertTrue(all(row.is_valid for row in rows[:6]))
        self.assertEqual(rows[5].skills, [])
        self.assertFalse(rows[6].is_valid)
        self.assertIn("salary_bounds", rows[0].quality_issues)
        self.assertIn("salary_range", rows[2].quality_issues)
        self.assertIn("gross_known", rows[3].quality_issues)
        self.assertIn("currency_rate", rows[4].quality_issues)

    def test_duplicate_identity_is_quarantined(self):
        rows = transform_silver(self.raw([{"vacancy_id": "42"}, {"vacancy_id": "42"}]), self.rates(), self.config).collect()
        self.assertTrue(all(not row.is_valid and not row.dq_unique_vacancy for row in rows))

    def test_exact_even_median_and_combinations_without_permutations(self):
        frame = self.spark.range(2).select(F.array(F.lit("a"), F.lit("b"), F.lit("c")).alias("skills"),
            (F.lit(100000.0) + F.col("id") * 100000).alias("salary_net_rub"), F.lit(None).cast("double").alias("salary_hw3"))
        rows = compute_statistics(frame).collect()
        self.assertEqual(len(rows), 7)
        self.assertEqual([sum(row.k == size for row in rows) for size in (1, 2, 3)], [3, 3, 1])
        self.assertTrue(all(row.vacancy_count == 2 and row.salary_count == 2 and row.median_raw == 150000 for row in rows))

    def test_threshold_uses_salary_count_and_is_inclusive(self):
        for available, old_visible, new_visible in ((9, False, False), (10, False, True), (29, False, True), (30, True, True)):
            frame = self.spark.range(40).select(F.array(F.lit("python")).alias("skills"),
                F.when(F.col("id") < available, F.lit(100000.0)).alias("salary_net_rub"),
                F.lit(None).cast("double").alias("salary_hw3"))
            statistics = compute_statistics(frame)
            old, new = gold_version(statistics, 30).first(), gold_version(statistics, 10).first()
            self.assertEqual(old.vacancy_count, 40)
            self.assertEqual(old.salary_count, available)
            self.assertEqual(old.median_salary_net_rub is not None, old_visible)
            self.assertEqual(new.median_salary_net_rub is not None, new_visible)

    def test_spark_reads_pyiceberg_table_and_tag_with_spaces_in_path(self):
        catalog = open_catalog(self.config)
        try:
            catalog.create_namespace_if_not_exists("bronze")
            data = pa.table({"threshold": pa.array([30], pa.int32())})
            table = catalog.create_table("bronze.connection_test", schema=data.schema)
            table.append(data)
            with table.manage_snapshots() as management:
                management.create_tag(table.current_snapshot().snapshot_id, "hw3")
            self.assertEqual(self.spark.sql("SELECT threshold FROM lakehouse.bronze.connection_test").first()[0], 30)
            # Важна запись Python после чтения JVM: DELETE journal здесь блокировал бы SQLite.
            catalog.create_namespace_if_not_exists("silver")
            table.overwrite(pa.table({"threshold": pa.array([10], pa.int32())}))
            self.spark.catalog.refreshTable("lakehouse.bronze.connection_test")
            self.assertEqual(self.spark.sql("SELECT threshold FROM lakehouse.bronze.connection_test VERSION AS OF 'hw3'").first()[0], 30)
            self.assertEqual(self.spark.sql("SELECT threshold FROM lakehouse.bronze.connection_test").first()[0], 10)
        finally:
            catalog.engine.dispose()

    def test_reference_csv_json_quotes_and_commas_reconcile(self):
        from src.pipeline import reconcile

        output = Path(self.temporary.name) / "reference results"
        output.mkdir(exist_ok=True)
        skills = ["python", 'quoted, "skill"']
        with (output / "reference_hw3_statistics.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["k", "skills", "vacancy_count", "salary_count", "median_salary"])
            for stack in ([skills[0]], [skills[1]], skills):
                writer.writerow([len(stack), json.dumps(stack), 2, 2, 150000])
        frame = self.spark.range(2).select(F.array(*[F.lit(skill) for skill in skills]).alias("skills"),
            (F.lit(100000.0) + F.col("id") * 100000).alias("salary_net_rub"),
            (F.lit(100000.0) + F.col("id") * 100000).alias("salary_hw3"))
        statistics = compute_statistics(frame)
        config = {**self.config, "results_directory": output}
        result = reconcile(self.spark, statistics, gold_version(statistics, 30), config, {"original_min_salary_n": 20})
        self.assertEqual(result["stacks_compared"], 3)
        self.assertEqual(result["compatibility_mismatches"], 0)
        self.assertEqual(result["frequency_mismatches"], 0)


class IcebergSnapshotTests(unittest.TestCase):
    def test_portable_prefix_restores_snapshots_without_original_paths(self):
        from scripts.restore_archive import relocate
        from src.settings import local_file_uri, write_json

        with tempfile.TemporaryDirectory(prefix="lab6 portable ") as temporary:
            base = Path(temporary)
            catalog = open_catalog({"lakehouse_directory": base})
            catalog.create_namespace("gold")
            data = pa.table({"threshold": pa.array([30], pa.int32())})
            table = catalog.create_table("gold.sample", schema=data.schema)
            table.append(data)
            snapshot = table.current_snapshot().snapshot_id
            with table.manage_snapshots() as management:
                management.create_tag(snapshot, "hw3")
            table.overwrite(pa.table({"threshold": pa.array([10], pa.int32())}))
            catalog.engine.dispose()
            write_json(base / "archive_origin.json", {"lakehouse_uri": local_file_uri(base)})

            relocate(base, destination_uri="file:///lakehouse")
            for path in (base / "warehouse").rglob("*.json"):
                metadata = path.read_text(encoding="utf-8")
                self.assertNotIn(local_file_uri(base), metadata)
                self.assertIn("file:///lakehouse/", metadata)
            origin = json.loads((base / "archive_origin.json").read_text(encoding="utf-8"))
            self.assertEqual(origin, {"lakehouse_uri": "file:///lakehouse"})

            relocate(base)
            restored_catalog = open_catalog({"lakehouse_directory": base})
            restored = restored_catalog.load_table("gold.sample")
            self.assertEqual(restored.snapshot_by_name("hw3").snapshot_id, snapshot)
            self.assertEqual(restored.scan(snapshot_id=snapshot).to_arrow()["threshold"].to_pylist(), [30])
            self.assertEqual(restored.scan().to_arrow()["threshold"].to_pylist(), [10])
            restored_catalog.engine.dispose()

    def test_tag_preserves_previous_data_after_overwrite(self):
        with tempfile.TemporaryDirectory(prefix="lab6-iceberg-") as temporary:
            config = {"lakehouse_directory": Path(temporary)}
            catalog = open_catalog(config)
            catalog.create_namespace("gold")
            old = pa.table({"k": pa.array([1], pa.int32()), "min_salary_count": pa.array([30], pa.int32())})
            table = catalog.create_table("gold.sample", schema=old.schema)
            table.append(old)
            snapshot = table.current_snapshot().snapshot_id
            with table.manage_snapshots() as management:
                management.create_tag(snapshot, "hw3")
            table.overwrite(pa.table({"k": pa.array([1], pa.int32()), "min_salary_count": pa.array([10], pa.int32())}))
            self.assertEqual(table.snapshot_by_name("hw3").snapshot_id, snapshot)
            self.assertEqual(table.scan(snapshot_id=snapshot).to_arrow()["min_salary_count"].to_pylist(), [30])
            self.assertEqual(table.scan().to_arrow()["min_salary_count"].to_pylist(), [10])
            catalog.engine.dispose()


if __name__ == "__main__":
    unittest.main(verbosity=2)
