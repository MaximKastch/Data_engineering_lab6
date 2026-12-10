"""Независимая сверка с сохранённой ЛР3 или повторением её исходного алгоритма."""
import csv
import hashlib
import importlib.util
import json
import math
import statistics
import shutil
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path

from .settings import write_json


def sha256_file(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def is_cloud_placeholder(path):
    attributes = getattr(Path(path).stat(), "st_file_attributes", 0)
    return bool(attributes & (0x1000 | 0x400000))


def prepare_reference(config):
    directory = config["hw3_directory"]
    output = config["results_directory"]
    bundled = directory / "reference_hw3_statistics.csv"
    provenance = directory / "reference_provenance.json"
    if bundled.is_file() and provenance.is_file():
        info = json.loads(provenance.read_text(encoding="utf-8"))
        if sha256_file(bundled) != info["reference_sha256"]:
            raise ValueError("Контрольная сумма сохранённого эталона ЛР3 не совпала")
        if directory.resolve() != output.resolve():
            for name in ("reference_hw3_statistics.csv", "reference_provenance.json",
                         "hw3_original_summary.json", "hw3_original_config.json"):
                shutil.copyfile(directory / name, output / name)
        return info
    original_config = json.loads((directory / "config.json").read_text(encoding="utf-8-sig"))
    if original_config["role_filter"] != config["role_filter"] or original_config["pattern"] != config["name_pattern"]:
        raise ValueError("Вариант отличается от подтверждённого варианта ЛР3")
    summary = json.loads((directory / "results" / "analysis" / "summary.json").read_text(encoding="utf-8-sig"))
    original_csv = directory / "results" / "analysis" / "skills_statistics.csv"
    reference = {}
    used_original = original_csv.exists() and not is_cloud_placeholder(original_csv)
    if used_original:
        with original_csv.open(encoding="utf-8-sig", newline="") as stream:
            for row in csv.DictReader(stream):
                reference[(int(row["k"]), tuple(json.loads(row["skills"])))] = (
                    int(row["freq_all"]), int(row["salary_n"]), float(row["median"]) if row["median"] else None)
        mode = "saved_hw3_csv"
    else:
        # Импортируем именно selected и skill_set из ЛР3; вычисление ниже независимо от Spark.
        specification = importlib.util.spec_from_file_location("hw3_common", directory / "src" / "common.py")
        original = importlib.util.module_from_spec(specification)
        specification.loader.exec_module(original)
        frequencies, salaries = Counter(), defaultdict(list)
        source_rows = selected_rows = with_skills = usable = 0
        csv.field_size_limit(2147483647)
        with config["source_csv"].open(encoding="utf-8-sig", newline="") as stream:
            for row in csv.DictReader(stream):
                source_rows += 1
                if not original.selected(row, original_config):
                    continue
                selected_rows += 1
                skills = original.skill_set(row["key_skills"])
                with_skills += bool(skills)
                amount = legacy_salary(row)
                usable += amount is not None
                for size in (1, 2, 3):
                    for stack in combinations(skills, size):
                        key = (size, stack)
                        frequencies[key] += 1
                        if amount is not None:
                            salaries[key].append(amount)
        for key, frequency in frequencies.items():
            values = salaries.get(key, [])
            reference[key] = (frequency, len(values), statistics.median(values) if values else None)
        observed = {"source_rows": source_rows, "selected_rows": selected_rows,
            "vacancies_with_skills": with_skills, "usable_salary_n": usable}
        expected = {key: summary[key] for key in ("source_rows", "selected_rows", "vacancies_with_skills")}
        expected["usable_salary_n"] = summary["salary_policy"]["usable_salary_n"]
        if observed != expected:
            raise AssertionError(f"Повтор ЛР3 не совпал со сводкой: {observed} != {expected}")
        mode = "rerun_hw3_original_skill_and_selection_functions"

    top_checks = []
    for row in summary["top_single_skills"]:
        actual = reference[(1, tuple(row["skills"]))]
        expected = (row["freq_all"], row["salary_n"], row["median"])
        top_checks.append({"skills": row["skills"], "matches": actual == expected})
    counts = {str(size): sum(key[0] == size for key in reference) for size in (1, 2, 3)}
    if not all(row["matches"] for row in top_checks) or counts != summary["combination_counts"]:
        raise AssertionError("Эталон не совпал с сохранёнными результатами ЛР3")
    target = output / "reference_hw3_statistics.csv"
    with target.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["k", "skills", "vacancy_count", "salary_count", "median_salary"])
        for (size, stack), values in sorted(reference.items()):
            writer.writerow([size, json.dumps(stack, ensure_ascii=False), *values])
    info = {"mode": mode, "original_csv_available_locally": used_original,
        "rows": len(reference), "combination_counts": counts,
        "saved_summary_top_10_checks": top_checks, "all_saved_summary_checks_passed": True,
        "original_min_salary_n": original_config["min_salary_n"],
        "reference_sha256": sha256_file(target),
        "hw3_code_sha256": {name: sha256_file(directory / "src" / name) for name in ("common.py", "analysis.py")},
        "explanation": "Исходный полный CSV результатов ЛР3 - облачный placeholder; повторена прежняя методика, сверены сохранённые сводные числа и все 10 одиночных навыков."
            if not used_original else "Использован сохранённый полный CSV статистики ЛР3."}
    write_json(output / "reference_provenance.json", info)
    write_json(output / "hw3_original_summary.json", summary)
    write_json(output / "hw3_original_config.json", original_config)
    return info


def legacy_salary(row):
    if row["currency"].strip().upper() not in ("RUR", "RUB") or row["gross"].strip().lower() != "false":
        return None
    bounds = []
    for column in ("salary_from", "salary_to"):
        raw = row[column].strip()
        if not raw:
            bounds.append(None)
            continue
        try:
            value = float(raw)
        except ValueError:
            return None
        if not math.isfinite(value) or value <= 0:
            return None
        bounds.append(value)
    lower, upper = bounds
    if lower is not None and upper is not None:
        return lower / 2 + upper / 2 if lower <= upper else None
    return lower if lower is not None else upper
