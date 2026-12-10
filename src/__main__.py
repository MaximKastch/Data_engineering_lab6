import argparse
from pathlib import Path

from .settings import load_config


def main():
    parser = argparse.ArgumentParser(description="ЛР6: Iceberg + PySpark, вариант 2")
    parser.add_argument("command", choices=("run", "report", "package", "verify"))
    parser.add_argument("--config")
    parser.add_argument("--lakehouse-directory", type=Path)
    parser.add_argument("--results-directory", type=Path)
    args = parser.parse_args()
    config = load_config(args.config)
    for key in ("lakehouse_directory", "results_directory"):
        value = getattr(args, key)
        if value:
            config[key] = value.resolve()
    if args.command == "run":
        from .pipeline import run
        run(config)
    elif args.command == "report":
        from .report import build_report
        build_report(config)
    elif args.command == "package":
        from .archive import package
        package(config)
    else:
        from .verify import verify
        verify(config)


if __name__ == "__main__":
    main()
