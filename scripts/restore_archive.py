"""Восстановить Iceberg-архив после перемещения в другую папку.

Запуск: python restore_archive.py --lakehouse ./lakehouse
Потребуется fastavro из requirements.txt проекта. Меняются только внутренние
ссылки в распакованной копии. Snapshot ID, теги и данные Parquet сохраняются.
"""
import argparse
import io
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from urllib.parse import unquote, urlparse
from urllib.request import url2pathname

import fastavro


def uri_path(value):
    parsed = urlparse(value)
    return Path(url2pathname(unquote(parsed.path))) if parsed.scheme == "file" else Path(value)


def relocate(base, destination_uri=None):
    base = Path(base).resolve()
    marker = base / "archive_origin.json"
    origin = json.loads(marker.read_text(encoding="utf-8"))
    previous = origin["lakehouse_uri"]
    # Hadoop Path(String) ожидает неэкранированные пробелы в строке location.
    current = destination_uri.rstrip("/") if destination_uri else unquote(base.as_uri())
    if previous == current:
        return {"rebased": False, "lakehouse_uri": current}

    def replace(value):
        if isinstance(value, str):
            return current + value[len(previous):] if value.startswith(previous + "/") else value
        if isinstance(value, list):
            return [replace(item) for item in value]
        if isinstance(value, dict):
            return {key: replace(item) for key, item in value.items()}
        return value

    def read_avro(path):
        with path.open("rb") as stream:
            reader = fastavro.reader(stream)
            return reader.writer_schema, reader.codec, {key: value for key, value in reader.metadata.items()
                if key not in ("avro.schema", "avro.codec")}, list(reader)

    manifests, lists = [], []
    for path in (base / "warehouse").rglob("*.avro"):
        schema, codec, metadata, records = read_avro(path)
        entry = (path, schema, codec, metadata, records)
        (lists if any(field["name"] == "manifest_path" for field in schema["fields"]) else manifests).append(entry)
    # Сначала манифесты с путями Parquet, затем manifest-list с новыми размерами манифестов.
    for path, schema, codec, metadata, records in manifests + lists:
        records = replace(records)
        for record in records:
            if "manifest_path" in record:
                relative = record["manifest_path"][len(current) + 1:]
                record["manifest_length"] = (base / relative).stat().st_size
        buffer = io.BytesIO()
        fastavro.writer(buffer, schema, records, codec=codec, metadata=metadata)
        path.write_bytes(buffer.getvalue())
    json_count = 0
    for path in (base / "warehouse").rglob("*.json"):
        data = json.loads(path.read_text(encoding="utf-8"))
        path.write_text(json.dumps(replace(data), ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        json_count += 1
    with closing(sqlite3.connect(base / "catalog.sqlite")) as connection:
        connection.execute("PRAGMA secure_delete=ON")
        for table_name, columns in (("iceberg_tables", ("metadata_location", "previous_metadata_location")),
                ("iceberg_namespace_properties", ("property_value",))):
            existing = {row[1] for row in connection.execute(f'PRAGMA table_info("{table_name}")')}
            for column in columns:
                if column not in existing:
                    continue
                for row_id, value in connection.execute(f'SELECT rowid, "{column}" FROM "{table_name}"').fetchall():
                    if value is not None and replace(value) != value:
                        connection.execute(f'UPDATE "{table_name}" SET "{column}"=? WHERE rowid=?', (replace(value), row_id))
        connection.commit()
        connection.execute("VACUUM")
    origin["lakehouse_uri"] = current
    origin.pop("rebased_from", None)
    marker.write_text(json.dumps(origin, ensure_ascii=False, indent=2), encoding="utf-8")
    return {"rebased": True, "manifest_files": len(manifests), "manifest_lists": len(lists), "metadata_json_files": json_count, "lakehouse_uri": current}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse", type=Path, default=Path("lakehouse"))
    arguments = parser.parse_args()
    print(json.dumps(relocate(arguments.lakehouse), ensure_ascii=False, indent=2))
