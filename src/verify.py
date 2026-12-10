"""Проверка готовых физических таблиц и обеих версий без повторного запуска Spark."""
import json

from .runtime import open_catalog
from .settings import write_json


def verify(config):
    import pyarrow.compute as pc

    summary = json.loads((config["results_directory"] / "run_summary.json").read_text(encoding="utf-8"))
    catalog = open_catalog(config)
    checks = {}
    bronze = catalog.load_table("bronze.vacancies")
    silver = catalog.load_table("silver.vacancies")
    gold = catalog.load_table("gold.skill_salaries")
    checks["bronze_all_columns_are_strings"] = all(str(field.field_type) == "string" for field in bronze.schema().fields)
    checks["bronze_row_count"] = sum(row["record_count"] for row in bronze.inspect.files().to_pylist()) == summary["bronze_rows"]
    checks["silver_month_partition_transform"] = any(str(field.transform) == "month" for field in silver.spec().fields)
    checks["silver_row_count"] = sum(row["record_count"] for row in silver.inspect.files().to_pylist()) == summary["silver_rows"]
    checks["all_data_files_are_parquet"] = all(
        str(row["file_format"]).upper() == "PARQUET" for table in (bronze, silver, gold) for row in table.inspect.files().to_pylist())
    reference = gold.snapshot_by_name("hw3")
    checks["hw3_tag_snapshot"] = reference is not None and reference.snapshot_id == summary["hw3_snapshot_id"]
    checks["current_snapshot"] = gold.current_snapshot().snapshot_id == summary["current_snapshot_id"]
    for version, snapshot_id, threshold in (("hw3", reference.snapshot_id, 30), ("current", None, 10)):
        data = gold.scan(snapshot_id=snapshot_id).to_arrow()
        checks[f"{version}_row_count"] = data.num_rows == summary["gold_rows"]
        checks[f"{version}_threshold"] = set(data["min_salary_count"].to_pylist()) == {threshold}
        eligible = pc.greater_equal(data["salary_count"], threshold)
        visible = pc.is_valid(data["median_salary_net_rub"])
        checks[f"{version}_null_medians_policy"] = pc.all(pc.equal(eligible, visible)).as_py()
    checks["hw3_compatibility"] = summary["hw3_reconciliation"]["compatibility_mismatches"] == 0
    checks["frequency_reconciliation"] = summary["hw3_reconciliation"]["frequency_mismatches"] == 0
    result = {"passed": all(checks.values()), "checks": checks}
    write_json(config["results_directory"] / "verification.json", result)
    if not result["passed"]:
        raise AssertionError(result)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return result
