import hashlib
import importlib.util
import json
import shutil
import sqlite3
import tempfile
import zipfile
from pathlib import Path

from .runtime import open_catalog
from .settings import ROOT, local_file_uri, write_json, write_public_json
from .verify import verify

PORTABLE_URI = "file:///lakehouse"


def package(config):
    verify(config)
    distribution = ROOT / "dist"
    distribution.mkdir(exist_ok=True)
    runtime = (ROOT / ".runtime").resolve()
    runtime.mkdir(exist_ok=True)
    base = config["lakehouse_directory"]
    write_json(base / "archive_origin.json", {"lakehouse_uri": local_file_uri(base), "format": "iceberg-v2", "catalog": "lakehouse"})
    with tempfile.TemporaryDirectory(prefix="archive-check-", dir=runtime) as temporary:
        check_root = Path(temporary).resolve()
        if not check_root.is_relative_to(runtime):
            raise RuntimeError("Archive test directory escaped the workspace")
        relocated = check_root / "lakehouse"
        # Backup API включает актуальные WAL-страницы; копирование одного live SQLite-файла ненадёжно.
        shutil.copytree(base, relocated, ignore=shutil.ignore_patterns("catalog.sqlite", "catalog.sqlite-wal", "catalog.sqlite-shm", "catalog.sqlite-journal"))
        source_database = sqlite3.connect(base / "catalog.sqlite", timeout=30)
        backup_database = sqlite3.connect(relocated / "catalog.sqlite")
        try:
            source_database.backup(backup_database)
            backup_database.execute("PRAGMA journal_mode=DELETE").fetchone()
        finally:
            backup_database.close()
            source_database.close()
        specification = importlib.util.spec_from_file_location("restore_archive", ROOT / "scripts" / "restore_archive.py")
        restoration = importlib.util.module_from_spec(specification)
        specification.loader.exec_module(restoration)
        restoration.relocate(relocated, destination_uri=PORTABLE_URI)
        rebase = restoration.relocate(relocated)
        check_config = {**config, "lakehouse_directory": relocated}
        catalog = open_catalog(check_config)
        gold = catalog.load_table("gold.skill_salaries")
        tagged = gold.snapshot_by_name("hw3")
        old = gold.scan(snapshot_id=tagged.snapshot_id, selected_fields=("min_salary_count",)).to_arrow()
        new = gold.scan(selected_fields=("min_salary_count",)).to_arrow()
        silver = catalog.load_table("silver.vacancies").scan(selected_fields=("vacancy_id",)).to_arrow()
        original_summary = json.loads((config["results_directory"] / "run_summary.json").read_text(encoding="utf-8"))
        valid = (old.num_rows == new.num_rows == original_summary["gold_rows"]
            and silver.num_rows == original_summary["silver_rows"]
            and set(old.column(0).to_pylist()) == {30} and set(new.column(0).to_pylist()) == {10})
        if not valid:
            raise AssertionError("Relocated archive failed validation")
        # Файлы текущих и именованной версий действительно ссылаются внутрь копии.
        for identifier in ("bronze.vacancies", "silver.vacancies", "gold.skill_salaries"):
            table = catalog.load_table(identifier)
            snapshot_ids = [snapshot.snapshot_id for snapshot in table.metadata.snapshots]
            for snapshot_id in snapshot_ids:
                for task in table.scan(snapshot_id=snapshot_id).plan_files():
                    path = restoration.uri_path(task.file.file_path).resolve()
                    if not path.is_relative_to(relocated) or not path.is_file():
                        raise AssertionError(f"Invalid archive path: {path}")
        # Освобождаем SQLite-соединения перед удалением временной копии на Windows.
        catalog.engine.dispose()
        restoration.relocate(relocated, destination_uri=PORTABLE_URI)
        connection = sqlite3.connect(relocated / "catalog.sqlite", timeout=30)
        try:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        finally:
            connection.close()
        database_bytes = (relocated / "catalog.sqlite").read_bytes()
        write_public_json(config["results_directory"] / "archive_verification.json", {
            "passed": valid, "restored_at_a_different_path": True, "old_gold_rows": old.num_rows,
            "new_gold_rows": new.num_rows, "silver_rows": silver.num_rows, "relocation": rebase})

        archive_path = distribution / "lab6_lakehouse.zip"
        files = sorted(path for path in relocated.rglob("*") if path.is_file() and path.suffix not in (".lock",)
            and path.name not in ("catalog.sqlite", "catalog.sqlite-wal", "catalog.sqlite-shm", "catalog.sqlite-journal"))
        manifest = []
        with zipfile.ZipFile(archive_path, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
            for path in files:
                name = "lakehouse/" + path.relative_to(relocated).as_posix()
                archive.write(path, name)
                manifest.append({"path": name, "bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
            archive.writestr("lakehouse/catalog.sqlite", database_bytes)
            manifest.append({"path": "lakehouse/catalog.sqlite", "bytes": len(database_bytes), "sha256": hashlib.sha256(database_bytes).hexdigest()})
            archive.write(ROOT / "scripts" / "restore_archive.py", "restore_archive.py")
            archive.write(ROOT / "src" / "__init__.py", "src/__init__.py")
            archive.write(ROOT / "src" / "local_io.py", "src/local_io.py")
            archive.writestr("ARCHIVE_README.txt", "Архив содержит SQLite-каталог и все три слоя Iceberg, включая тег hw3.\n"
                "Внутренний префикс file:///lakehouse не содержит пути компьютера. Перед чтением выполните восстановление.\n"
                "Распакуйте в отдельную папку, установите зависимости проекта, затем выполните:\n"
                "python restore_archive.py --lakehouse ./lakehouse\n"
                "Скрипт обновляет абсолютные пути в копии каталога, JSON и Avro; Parquet и snapshot ID не меняются.\n"
                "При чтении PyIceberg используйте имя каталога lakehouse и SQLite-файл lakehouse/catalog.sqlite.\n"
                "Для PyIceberg 0.10 укажите py-io-impl=src.local_io.LocalArrowFileIO (модуль включён в архив).\n"
                "Восстановление обеих версий в другой папке проверено: results/archive_verification.json проекта.\n")
            archive.writestr("manifest.json", json.dumps(manifest, ensure_ascii=False, indent=2))
    write_json(config["results_directory"] / "archive_manifest.json", {"archive": "dist/lab6_lakehouse.zip", "files": len(files) + 1,
        "bytes": archive_path.stat().st_size, "sha256": hashlib.sha256(archive_path.read_bytes()).hexdigest()})
    from .report import build_report
    build_report(config)
    print(f"Created {archive_path.relative_to(ROOT)} ({archive_path.stat().st_size:,} bytes)")
    package_submission(config)


def package_submission(config):
    distribution = ROOT / "dist"
    distribution.mkdir(exist_ok=True)
    submission = distribution / "lab6_submission.zip"
    paths = [ROOT / name for name in ("README.md", "config.json", "requirements.txt", "requirements-lock.txt", ".gitignore", ".gitattributes", "setup.ps1", "run.ps1")]
    for folder in ("src", "scripts", "tests", "sql", "data", "report", "results"):
        paths.extend(path for path in (ROOT / folder).rglob("*")
            if path.is_file() and "__pycache__" not in path.parts and not path.name.startswith("~$")
            and path.resolve() != config["source_csv"])
    with zipfile.ZipFile(submission, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for path in sorted(set(paths)):
            if path.exists():
                archive.write(path, path.relative_to(ROOT).as_posix())
    print(f"Created {submission.relative_to(ROOT)} ({submission.stat().st_size:,} bytes)")
