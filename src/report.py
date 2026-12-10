"""Обычный отчёт Word из сохранённых результатов запуска."""
import csv
import json
from pathlib import Path

from .settings import ROOT


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def number(value, decimals=0):
    if value in (None, ""):
        return "-"
    return f"{float(value):,.{decimals}f}".replace(",", " ")


def build_blocks(config):
    results = config["results_directory"]
    summary = json.loads((results / "run_summary.json").read_text(encoding="utf-8"))
    quality = summary["quality"]
    comparison = read_csv(results / "hw3_top10_comparison.csv")
    snapshots = read_csv(results / "gold_snapshots.csv")
    partitions = json.loads((results / "silver_partitions.json").read_text(encoding="utf-8"))
    blocks = []

    def add(kind, *content):
        blocks.append((kind, *content))

    add("title", "Лабораторная работа № 6")
    add("subtitle", "Data Lakehouse: Apache Iceberg и PySpark")
    add("p", config["variant"])
    add("repository", config["repository_url"])
    add("p", "Цель: перенести расчёт частот и медианных зарплат для навыков, пар и троек из ЛР3 в PySpark; сохранить исходник, очищенные записи и витрину в настоящих таблицах Iceberg.")
    add("h", "1. Архитектура и исходные данные")
    add("p", "Данные проходят три слоя: Bronze - исходные строки CSV в Parquet; Silver - выбранные вакансии, типизация и очистка; Gold - частоты и медианные зарплаты стеков. Таблицы хранятся локально. PyIceberg и Spark используют общий каталог lakehouse в SQLite.")
    add("table", ["Показатель", "Результат"], [
        ["Исходные строки / размер CSV", f"{number(summary['bronze_rows'])} / {number(summary['source_bytes'])} байт"],
        ["Строки своего варианта в Silver", number(summary["silver_rows"])],
        ["С навыками / без навыков", f"{number(quality['valid_rows'] - quality['empty_skills'])} / {number(quality['empty_skills'])}"],
        ["Зарплат для новой методики / методики ЛР3", f"{number(quality['usable_net_salaries'])} / {number(quality['hw3_salaries'])}"],
        ["Стеки в Gold", number(summary["gold_rows"])],
        ["Партиции Silver", number(len(partitions))],
        ["Время последнего запуска", f"{number(summary['duration_seconds'], 1)} с"],
    ], [240, 280])
    add("p", "Источник: data/it_vacancies_2024.csv. Фильтр полностью сохранён: точное role = «Программист, разработчик» и подстрока python в name без учёта регистра, включая Python3. Все исходные ИТ-вакансии сначала записаны в Bronze.")
    add("p", "SHA-256 исходника: " + summary["source_sha256"])
    add("p", "Bronze импортируется Arrow-блоками по 32 МиБ, чтобы не держать CSV целиком в памяти. Все 23 поля строковые, пустые строки сохранены. PyIceberg создаёт метаданные Iceberg, Avro-манифесты и Parquet; это не отдельная папка Parquet без каталога.")

    add("h", "2. Silver: очистка и контроль качества")
    add("p", "Типизация выполнена в PySpark: идентификаторы вакансии/работодателя - long, даты - date, границы зарплаты - double, gross - boolean. ИНН и ОГРН остаются строками для сохранения ведущих нулей. Навыки разбиваются по «;», пробельные последовательности сжимаются, регистр понижается, пустые элементы и повторы удаляются, массив сортируется.")
    add("table", ["Проверка", "Логика и действие", "Ошибок"], [
        [rule["check"], rule["reason"] + {"quarantine": " Строка в карантин.", "salary_null": " Зарплата становится NULL.", "warning": " Запись сохраняется с флагом."}[rule["action"]], number(rule["failures"])]
        for rule in quality["checks"]], [110, 365, 45])
    add("p", "Все девять проверок имеют поясняющие комментарии в src/transformations.py. Проверки структурных полей отправляют записи в карантин; ошибки зарплаты исключают только зарплатное наблюдение. Вакансии без навыков и без суммы сохраняются в Silver. Полные счётчики - results/data_quality.json, карантин - results/quarantine.csv.")
    chronological = next(rule["failures"] for rule in quality["checks"] if rule["check"] == "snapshot_date")
    add("p", f"У {number(chronological)} вакансий snapshot_date нарушает проверяемую хронологию. Причина по исходнику не устанавливается: это может быть отдельное наблюдение или обновление вакансии. Дата published_at корректна, поэтому такие строки сохранены с предупреждением и участвуют в расчёте; исходные даты не исправлялись. Детали всех аномалий - results/quality_issues.csv.")
    add("h", "Как получена зарплата на руки")
    add("p", "Сумма - середина двух положительных границ либо единственная указанная граница. Для gross=true применяется учебное допущение о единой ставке 13%: сумма × 0,87; для gross=false сумма сохраняется. Это оценка для сравнения вакансий, а не индивидуальный расчёт НДФЛ: годовой доход и вычеты неизвестны. Допущение явно задаётся gross_tax_rate в config.json.")
    add("p", f"RUR/RUB имеют курс 1. USD, EUR и KZT переведены в рубли по последнему курсу ЦБ, действующему на дату публикации; номинал валюты учтён. Для выходных берётся предыдущий действующий курс. Исходные XML и источники сохранены в data/cbr и data/sources.json. Пересчитано gross-зарплат: {number(quality['converted_gross'])}; валютных зарплат: {number(quality['converted_foreign'])}. Категории могут пересекаться.")
    add("p", "Silver физически разбит Iceberg-трансформацией month(published_at), а не только дополнительной строковой колонкой месяца. Фактическая спецификация и метаданные партиций сохранены в results/schemas.json и results/silver_partitions.json.")

    for size, name in ((1, "Одиночные навыки"), (2, "Пары навыков"), (3, "Тройки навыков")):
        add("h", f"3.{size}. Gold: {name.lower()}")
        add("p", "Топ-10 по числу вакансий; при равенстве - лексикографический порядок массива навыков. N - все вакансии со стеком, Nзп - число корректных зарплат новой методики. В таблице показана версия hw3 с порогом 30; «-» означает недостаточную выборку, а не нулевую зарплату. Для сравнения медиана ЛР3 также показана с порогом 30. Суммы в отчёте округлены до рубля; точные значения сохранены в Iceberg и CSV.")
        rows = [row for row in comparison if int(row["k"]) == size]
        add("table", ["№", "Навыки", "N", "Nзп", "ЛР3, ₽", "ЛР6, ₽"], [
            [row["rank"], " + ".join(json.loads(row["skills"])), number(row["vacancy_count"]), number(row["salary_count"]),
                number(row["hw3_median_threshold30"]), number(row["median_salary_net_rub"])] for row in rows], [24, 226, 50, 50, 85, 85])
        ranked = [row for row in read_csv(results / "top10_salary_threshold10.csv") if int(row["k"]) == size]
        add("h", "Топ-10 по медианной зарплате после перехода к порогу 10")
        add("table", ["№", "Навыки", "N", "Nзп", "Медиана, ₽"], [
            [row["rank"], " + ".join(json.loads(row["skills"])), number(row["vacancy_count"]), number(row["salary_count"]),
                number(row["median_salary_net_rub"])] for row in ranked], [24, 276, 50, 50, 120])
        add("p", "Сочетания строятся в Spark через posexplode с возрастающими индексами i < j < k. Один стек учитывается в вакансии один раз; перестановки не создаются. Агрегация использует count(*) для частоты, count(salary_net_rub) для числа зарплат и точную percentile(..., 0.5). Для чётного числа значений усредняются две центральные зарплаты.")
        add("p", "Полные результаты: results/spark_full_statistics.csv. Топы обеих версий по частоте и по медиане: results/top10_frequency_*.csv и results/top10_salary_*.csv. Расчёты выполняются Spark, экспорт CSV и запись PyIceberg происходят после агрегации.")

    add("h", "4. Сверка с лабораторной работой 3")
    rec = summary["hw3_reconciliation"]
    add("p", f"Сопоставлены все {number(rec['stacks_compared'])} стеков, а не только топ-10. Расхождений частот: {number(rec['frequency_mismatches'])}. Дополнительный совместимый режим сохраняет политику ЛР3 - только RUR/RUB, gross=false, без новых зарплатных ограничений. Число расхождений частот, зарплатных наблюдений и точных медиан в таком режиме: {number(rec['compatibility_mismatches'])}.")
    add("p", rec["reference"]["explanation"])
    if rec["reference"]["original_csv_available_locally"]:
        add("p", "Копия полной статистики ЛР3 включена в проект: results/reference_hw3_statistics.csv. Она содержит все частоты, числа зарплат и сырые медианы. Дополнительно проверены число сочетаний каждого размера и все числа сохранённого топ-10 одиночных навыков. Происхождение эталона и контрольные суммы исходного кода ЛР3 зафиксированы в results/reference_provenance.json.")
    else:
        add("p", "При восстановлении эталона импортированы функции selected и skill_set непосредственно из src/common.py ЛР3. Независимый расчёт использует csv, itertools.combinations и statistics.median, без Spark. Проверены сохранённые числа строк, вакансий с навыками, зарплат, число сочетаний каждого размера и все 10 одиночных навыков со всеми их числами. Результаты и контрольные суммы прежнего кода - results/reference_provenance.json.")
    add("p", f"В основной витрине изменились зарплатные объёмы для {number(rec['changed_salary_counts'])} стеков и видимые медианы для {number(rec['changed_medians'])} стеков. Причина - добавленные gross- и валютные суммы и контроль диапазона. Это изменение методики, не ошибка сочетаний. Точная построчная сверка топ-10 каждого размера - results/hw3_top10_comparison.csv.")
    add("p", f"В исходной ЛР3 min_salary_n = {rec['reference']['original_min_salary_n']} применялся к рейтингу прироста зарплаты; skills_statistics.csv хранил сырые медианы. Здесь правило вывода закреплено в самих версиях: hw3 - 30 зарплат, текущая - 10. Частоты никогда не фильтруются этим порогом.")
    add("h", "5. Снапшоты, метка hw3 и сравнение версий")
    add("p", "После записи первой витрины PyIceberg создал настоящий Iceberg-тег hw3. Затем та же таблица полностью перезаписана с min_salary_count = 10. Прежняя версия прочитана Spark-запросом VERSION AS OF 'hw3' и через PyIceberg snapshot_by_name/scan. Новая версия читается без указания снапшота.")
    add("table", ["Snapshot ID", "Parent ID", "Операция"], [[row["snapshot_id"], row["parent_id"] or "-", row["operation"]] for row in snapshots], [210, 210, 100])
    add("p", f"hw3 → {summary['hw3_snapshot_id']}; текущая версия → {summary['current_snapshot_id']}. История и ссылки выгружены независимо из Spark и PyIceberg: gold_snapshots.csv, gold_history.csv, gold_refs.csv и соответствующие JSON.")
    if any(row["operation"] == "delete" for row in snapshots):
        add("p", "PyIceberg реализовал полную перезапись двумя операциями в одной транзакции: удаление старых файлов и добавление новых. Поэтому технических снапшотов больше двух, но сравниваются две завершённые версии; тег hw3 сохраняет первую.")
    add("table", ["Размер", "Стеков", "Медиан ≥30", "Медиан ≥10", "Открылись"], [[str(row["k"]), number(row["stacks"]), number(row["visible_at_30"]), number(row["visible_at_10"]), number(row["new_visible_medians"])] for row in summary["version_comparison"]], [60, 115, 115, 115, 115])
    add("p", "Частоты, количество зарплатных наблюдений и ранее видимые медианы совпали между версиями. Изменилось только число непустых медиан. Полный список вновь доступных стеков - results/newly_visible_medians.csv; машинная проверка - results/version_comparison.json.")

    add("h", "6. Усложнение: прямое чтение Iceberg из Spark SQL")
    add("p", "Выбран вариант прямой работы из Spark SQL: он проверяет совместимость двух движков на одних таблицах и даёт SQL-доступ к истории и тегам без S3 или Kubernetes. PyIceberg SqlCatalog и Spark JdbcCatalog используют одно имя lakehouse и один catalog.sqlite. SQLite работает в WAL; схему V0 создаёт PyIceberg, её повторная инициализация из Spark отключена. После внешней записи вызывается REFRESH TABLE. Spark подключает Iceberg runtime 1.9.2 и SQLite JDBC 3.49.1.0.")
    add("code", "SELECT * FROM lakehouse.bronze.vacancies;\nSELECT * FROM lakehouse.silver.vacancies;\nSELECT * FROM lakehouse.gold.skill_salaries\n  VERSION AS OF 'hw3';\nSELECT * FROM lakehouse.gold.skill_salaries.snapshots;\nSELECT * FROM lakehouse.gold.skill_salaries.refs;")
    add("p", "Результат подтверждён: Spark прочитал все строки Bronze, Silver и обе версии Gold через Iceberg-коннектор; число строк Bronze совпало с PyIceberg. Физические планы и вывод истории сохранены в results/spark_sql_evidence.txt. SQL-примеры - sql/inspect.sql. В вычислениях нет подмены Iceberg ручным чтением каталогов Parquet.")
    add("p", "Практические трудности: системная Java 8 не подходит выбранному Iceberg, поэтому JRE 17 размещён изолированно в .runtime; версия Spark, Scala и runtime JAR согласованы. Для Windows подключена Java-реализация BareLocalFileSystem без Winutils, а LocalArrowFileIO исправляет обработку file:/// URI и пробелов в PyIceberg 0.10. Перенос абсолютных ссылок решён скриптом, обновляющим SQLite, JSON и Avro, включая размеры манифестов. При сверке отделено изменение налоговой/валютной методики от изменения порога.")
    add("h", "7. Воспроизводимость, проверка и сдача")
    add("p", "Версии фактического запуска: " + "; ".join(f"{name} {version}" for name, version in summary["versions"].items())
        + f"; Python {summary['python']}; Java {summary['java']}. Контрольная дата качества: {summary['reference_date']}. Точное окружение закреплено в requirements-lock.txt.")
    add("code", ".\\setup.ps1\n.\\run.ps1\n# Только проверка готовых таблиц:\n.\\.venv\\Scripts\\python.exe -m src verify\n# Тесты границ, NULL, медианы, тегов:\n.\\.venv\\Scripts\\python.exe -m unittest discover -s tests -v")
    for filename, description in (("verification.json", "Проверки готовых таблиц"), ("archive_verification.json", "Восстановление архива в другую папку")):
        path = results / filename
        if path.exists():
            verified = json.loads(path.read_text(encoding="utf-8"))
            add("p", description + ": " + ("успешно." if verified["passed"] else "проверка не пройдена."))
    add("p", "dist/lab6_submission.zip содержит программы, конфигурацию, исходные курсы, результаты и этот отчёт. dist/lab6_lakehouse.zip содержит SQLite-каталог и физические таблицы всех трёх слоёв, в том числе обе версии Gold и тег hw3. Для переноса распакуйте архив и выполните restore_archive.py --lakehouse ./lakehouse. Контрольная сумма архива - results/archive_manifest.json.")
    add("h", "Документация и источники")
    add("p", "PyIceberg: https://py.iceberg.apache.org/api/ ; SQL-каталог: https://py.iceberg.apache.org/configuration/#sql-catalog ; JDBC-каталог Iceberg: https://iceberg.apache.org/docs/1.9.2/jdbc/ ; Spark Iceberg queries: https://iceberg.apache.org/docs/1.9.2/spark-queries/ ; курсы ЦБ: https://www.cbr.ru/development/SXML/ . Точные адреса исторических XML и JAR - data/sources.json.")
    return blocks



def build_report(config):
    from docx import Document
    from docx.enum.text import WD_ALIGN_PARAGRAPH
    from docx.opc.constants import RELATIONSHIP_TYPE
    from docx.oxml import OxmlElement
    from docx.oxml.ns import qn
    from docx.shared import Cm, Pt, RGBColor

    document = Document()
    section = document.sections[0]
    section.page_width, section.page_height = Cm(21), Cm(29.7)
    section.top_margin = section.bottom_margin = Cm(2)
    section.left_margin = section.right_margin = Cm(2)

    normal = document.styles['Normal']
    normal.font.name = 'Times New Roman'
    normal.font.size = Pt(14)
    normal.font.color.rgb = RGBColor(0, 0, 0)
    normal.paragraph_format.line_spacing = 1.5
    normal.paragraph_format.space_after = Pt(6)
    normal.paragraph_format.first_line_indent = Cm(1.25)
    normal.paragraph_format.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY

    def format_text(run, size=14, bold=False):
        run.font.name = 'Times New Roman'
        run.font.size = Pt(size)
        run.font.bold = bold
        run.font.italic = False
        run.font.underline = False
        run.font.color.rgb = RGBColor(0, 0, 0)
        fonts = run._element.get_or_add_rPr().get_or_add_rFonts()
        for attribute in ('ascii', 'hAnsi', 'eastAsia', 'cs'):
            fonts.set(qn('w:' + attribute), 'Times New Roman')

    for kind, *content in build_blocks(config):
        if kind == 'table':
            headers, rows, widths = content
            table = document.add_table(rows=1, cols=len(headers))
            table.style = 'Table Grid'
            table.autofit = False
            for index, width in enumerate(widths):
                table.columns[index].width = Cm(17 * width / sum(widths))
            for cell, value in zip(table.rows[0].cells, headers):
                cell.text = str(value)
            for row in rows:
                for cell, value in zip(table.add_row().cells, row):
                    cell.text = str(value)
            for row_index, row in enumerate(table.rows):
                for index, cell in enumerate(row.cells):
                    cell.width = Cm(17 * widths[index] / sum(widths))
                    for paragraph in cell.paragraphs:
                        paragraph.paragraph_format.first_line_indent = Cm(0)
                        paragraph.paragraph_format.alignment = WD_ALIGN_PARAGRAPH.LEFT
                        paragraph.paragraph_format.line_spacing = 1
                        paragraph.paragraph_format.space_before = Pt(1)
                        paragraph.paragraph_format.space_after = Pt(1)
                        for run in paragraph.runs:
                            format_text(run, size=12, bold=row_index == 0)
            repeat = OxmlElement('w:tblHeader')
            table.rows[0]._tr.get_or_add_trPr().append(repeat)
        else:
            paragraph = document.add_paragraph(style='Normal')
            heading = kind in ('title', 'subtitle', 'h')
            if kind == 'repository':
                format_text(paragraph.add_run('Репозиторий проекта: '))
                hyperlink = OxmlElement('w:hyperlink')
                relationship = document.part.relate_to(content[0], RELATIONSHIP_TYPE.HYPERLINK, is_external=True)
                hyperlink.set(qn('r:id'), relationship)
                run = paragraph.add_run(content[0])
                format_text(run)
                hyperlink.append(run._r)
                paragraph._p.append(hyperlink)
            else:
                format_text(paragraph.add_run(content[0]), bold=heading)
            if heading or kind == 'code':
                paragraph.paragraph_format.first_line_indent = Cm(0)
                paragraph.paragraph_format.alignment = WD_ALIGN_PARAGRAPH.LEFT
            if heading:
                paragraph.paragraph_format.keep_with_next = True
                paragraph.paragraph_format.space_before = Pt(12)
                paragraph.paragraph_format.space_after = Pt(6)

    document.core_properties.title = 'Лабораторная работа № 6'
    document.core_properties.author = ''
    document.core_properties.last_modified_by = ''
    destination = ROOT / 'report' / 'lab6_report.docx'
    destination.parent.mkdir(exist_ok=True)
    document.save(destination)
    print(f'Report: {destination.relative_to(ROOT)}')
