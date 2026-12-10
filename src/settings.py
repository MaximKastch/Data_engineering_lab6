import json
import re
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[1]


def local_file_uri(path):
    # Hadoop Path(String) сам экранирует пробелы. Уже экранированный %20 стал бы %2520.
    return unquote(Path(path).resolve().as_uri())


def load_config(path=None):
    config = json.loads(Path(path or ROOT / "config.json").read_text(encoding="utf-8-sig"))
    for key in ("source_csv", "hw3_directory", "lakehouse_directory", "results_directory"):
        value = Path(config[key])
        config[key] = (ROOT / value).resolve() if not value.is_absolute() else value.resolve()
    return config


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False, default=str), encoding="utf-8")


def public_text(value):
    """Заменяет пути рабочего компьютера относительными путями проекта."""
    if not isinstance(value, str):
        return value
    bases = {str(ROOT), ROOT.as_posix(), ROOT.as_uri(), local_file_uri(ROOT)}
    bases.update({"file:/" + ROOT.as_posix(), "file://" + ROOT.as_posix()})
    bases.update(base.replace("\\", "\\\\") for base in tuple(bases))
    for base in sorted(bases, key=len, reverse=True):
        for separator in ("/", "\\\\", "\\"):
            value = re.sub(re.escape(base + separator), "", value, flags=re.IGNORECASE)
        if value.casefold() == base.casefold():
            value = "."
    # Пути стандартной библиотеки в traceback не должны раскрывать имя учётной записи.
    return re.sub(
        r"[A-Za-z]:[\\/]+Users[\\/][^\\/\r\n]+[\\/]AppData[\\/]Local[\\/]Programs[\\/]Python[\\/]Python\d+[\\/]",
        "python/", value, flags=re.IGNORECASE)


def public_value(value):
    if isinstance(value, str):
        return public_text(value)
    if isinstance(value, dict):
        return {key: public_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [public_value(item) for item in value]
    return value


def write_public_json(path, value):
    write_json(path, public_value(value))
