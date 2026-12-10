"""Скачивание изолированного JRE, JAR и исторических курсов ЦБ в проект."""
import csv
import hashlib
import json
import os
import shutil
import sys
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.settings import load_config, write_json

RUNTIME = ROOT / ".runtime"
MAVEN = "https://repo.maven.apache.org/maven2"
JARS = {
    "iceberg-spark-runtime-3.5_2.12-1.9.2.jar": "org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.2",
    "sqlite-jdbc-3.49.1.0.jar": "org/xerial/sqlite-jdbc/3.49.1.0",
    "hadoop-bare-naked-local-fs-0.1.0.jar": "com/globalmentor/hadoop-bare-naked-local-fs/0.1.0",
}


def download(url, target, sha256=None):
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists() and (sha256 is None or hashlib.sha256(target.read_bytes()).hexdigest() == sha256):
        return
    print(f"Download: {target.name}", flush=True)
    request = urllib.request.Request(url, headers={"User-Agent": "lab6-lakehouse/1.0"})
    temporary = target.with_suffix(target.suffix + ".part")
    with urllib.request.urlopen(request, timeout=45) as response, temporary.open("wb") as stream:
        received = 0
        while chunk := response.read(1024 * 1024):
            stream.write(chunk)
            received += len(chunk)
            if received % (16 * 1024 * 1024) == 0:
                stream.flush()
                print(f"  {target.name}: {received // (1024 * 1024)} MiB", flush=True)
    digest = hashlib.sha256(temporary.read_bytes()).hexdigest()
    if sha256 and digest != sha256:
        raise ValueError(f"SHA-256 mismatch: {target.name}")
    temporary.replace(target)


def setup_java():
    if os.name != "nt":
        return {"java": "system Java 17 (JAVA_HOME)"}
    marker = RUNTIME / "java.json"
    if marker.exists():
        info = json.loads(marker.read_text(encoding="utf-8"))
        if (RUNTIME / info["directory"] / "bin" / "java.exe").exists():
            return info
    request = urllib.request.Request(
        "https://api.azul.com/metadata/v1/zulu/packages/?java_version=17&os=windows&arch=x86_64&archive_type=zip&java_package_type=jre&release_status=ga&availability_types=CA&latest=true",
        headers={"User-Agent": "lab6-lakehouse/1.0"})
    with urllib.request.urlopen(request, timeout=45) as response:
        package = next(item for item in json.load(response) if "-fx-" not in item["name"])
    with urllib.request.urlopen("https://api.azul.com/metadata/v1/zulu/packages/" + package["package_uuid"], timeout=30) as response:
        details = json.load(response)
    archive = RUNTIME / "downloads" / package["name"]
    download(package["download_url"], archive, details["sha256_hash"])
    with zipfile.ZipFile(archive) as source:
        # JRE is extracted only below .runtime; never changes the system installation.
        for member in source.infolist():
            destination = (RUNTIME / member.filename).resolve()
            if not destination.is_relative_to(RUNTIME.resolve()):
                raise ValueError("Unsafe path in JRE archive")
        directory = source.namelist()[0].split("/")[0]
        source.extractall(RUNTIME)
    info = {"directory": directory, "version": ".".join(map(str, package["java_version"])),
        "url": package["download_url"], "sha256": details["sha256_hash"]}
    write_json(marker, info)
    return info


def setup_jar(item):
    filename, path = item
    url = f"{MAVEN}/{path}/{filename}"
    target = RUNTIME / "jars" / filename
    try:
        with urllib.request.urlopen(url + ".sha256", timeout=30) as response:
            checksum = response.read().decode().strip().split()[0]
        download(url, target, checksum)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        # Maven Central публикует для некоторых артефактов только SHA-1.
        with urllib.request.urlopen(url + ".sha1", timeout=30) as response:
            sha1 = response.read().decode().strip().split()[0]
        download(url, target)
        if hashlib.sha1(target.read_bytes()).hexdigest() != sha1:
            raise ValueError(f"SHA-1 mismatch: {filename}")
        checksum = hashlib.sha256(target.read_bytes()).hexdigest()
    return {"file": filename, "url": url, "sha256": checksum}


def fetch_currency(item, config):
    currency, code = item
    start = datetime.fromisoformat(config["fx_start"]).strftime("%d/%m/%Y")
    end = datetime.fromisoformat(config["fx_end"]).strftime("%d/%m/%Y")
    url = f"https://www.cbr.ru/scripts/XML_dynamic.asp?date_req1={start}&date_req2={end}&VAL_NM_RQ={code}"
    target = ROOT / "data" / "cbr" / f"{currency}.xml"
    download(url, target)
    records = []
    for record in ElementTree.parse(target).getroot().findall("Record"):
        date = datetime.strptime(record.attrib["Date"], "%d.%m.%Y").date().isoformat()
        nominal = float(record.findtext("Nominal").replace(" ", "").replace(",", "."))
        value = float(record.findtext("Value").replace(" ", "").replace(",", "."))
        records.append((date, currency, value / nominal))
    if not records:
        raise ValueError(f"Empty CBR response for {currency}")
    return records, {"currency": currency, "url": url, "rows": len(records), "sha256": hashlib.sha256(target.read_bytes()).hexdigest()}


def main():
    config = load_config()
    RUNTIME.mkdir(exist_ok=True)
    with ThreadPoolExecutor(max_workers=4) as pool:
        java_future = pool.submit(setup_java)
        jar_futures = [pool.submit(setup_jar, item) for item in JARS.items()]
        fx_futures = [pool.submit(fetch_currency, item, config) for item in config["fx_currencies"].items()]
        java = java_future.result()
        jars = [future.result() for future in jar_futures]
        fx = [future.result() for future in fx_futures]
    rate_path = ROOT / "data" / "exchange_rates.csv"
    rate_path.parent.mkdir(exist_ok=True)
    with rate_path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["rate_date", "currency_code", "rub_per_unit"])
        writer.writerows(sorted(row for records, _ in fx for row in records))
    write_json(ROOT / "data" / "sources.json", {"java": java, "jars": jars, "cbr": [info for _, info in fx]})
    print("Runtime and historical exchange rates are ready.", flush=True)


if __name__ == "__main__":
    main()
