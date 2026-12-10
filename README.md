# Лабораторная работа 6: Iceberg и PySpark

Репозиторий проекта: [Data_engineering_lab6](https://github.com/MaximKastch/Data_engineering_lab6).

Вариант 2 из ЛР3: «Программист, разработчик на Python». Локальный Lakehouse с SQLite-каталогом, PyIceberg и PySpark. Усложнение - прямое чтение Iceberg из Spark SQL, включая метку и метаданные снапшотов.

Выполненный запуск: **229 388 строк Bronze → 3 894 вакансии Silver → 134 188 стеков Gold**. Все стеки сверены с сохранённой ЛР3: при прежней методике расхождений нет. Порог 30 → 10 открыл ещё **1 302 медианы**, сохранив частоты и прежние видимые значения. Пройдены девять тестов, 15 проверок готовых таблиц и восстановление архива в другую папку.

## Готовые материалы

- `report/lab6_report.docx` - единственный отчёт: обычный документ Word с результатами всех этапов.
- `dist/lab6_submission.zip` - код, конфигурация, результаты, курсы и отчёт.
- `dist/lab6_lakehouse.zip` - SQLite-каталог и физические таблицы Bronze, Silver и Gold, включая прежнюю версию `hw3`.
- `results/run_summary.json`, `verification.json`, `archive_verification.json` - результаты запуска, проверки таблиц и переноса архива.

Репозиторий содержит программы, настройки, результаты и отчёт. Для сдачи также нужна ссылка на размещённый архив таблиц. Архивы из `dist/` и исходный CSV исключены из Git; все данные Bronze включены в архив Lakehouse.

## Запуск в Windows

Нужен нативный CPython 3.11 x64 (поддержаны 3.10-3.12), интернет при первой установке, несколько ГБ свободного диска и около 4 ГБ доступной памяти. Системная Java не изменяется: JRE 17 скачивается в `.runtime`. Docker, S3, Kubernetes и облачные учётные записи не требуются.

```powershell
.\setup.ps1
.\run.ps1
```

Если PowerShell блокирует локальные `.ps1`, разрешение можно задать только для запускаемого процесса:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\setup.ps1
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\run.ps1
```

Если `python` указывает на MSYS2, передайте путь к нативному Python:

```powershell
.\setup.ps1 -Python "$env:LOCALAPPDATA\Programs\Python\Python311\python.exe"
```

Если `files.pythonhosted.org` недоступен, можно использовать зеркало PyPI:

```powershell
.\setup.ps1 -IndexUrl 'https://repo.huaweicloud.com/repository/pypi/simple/'
```

Исходный CSV размещается в `data/it_vacancies_2024.csv`. Копия эталона ЛР3 уже включена в `results/`, поэтому соседние лабораторные для запуска не нужны. Эти относительные пути заданы в `config.json`. Исходный CSV исключён из Git и архива программ; физическая копия исходных данных Bronze входит в архив таблиц. Первые команды установки загружают открытые зависимости, JRE, три Maven JAR и исторические XML ЦБ; данные вакансий никуда не отправляются.

## Структура и методика

| Компонент | Реализация |
| --- | --- |
| Bronze | Все строки CSV, все исходные колонки строковые; PyIceberg пишет Parquet и метаданные Iceberg блоками Arrow |
| Silver | PySpark выбирает точную роль и `python` в названии, типизирует поля, нормализует навыки и зарплаты |
| Качество | Девять проверок с комментариями; структурные ошибки - карантин, ошибки зарплаты - NULL, вспомогательная хронология - предупреждение |
| Партиции | Настоящая Iceberg-трансформация `month(published_at)` |
| Gold | Spark строит сочетания размеров 1, 2, 3 без Python UDF, считает частоты и точные медианы |
| Версии | `hw3` с порогом 30 зарплат → полная перезапись с порогом 10 → чтение тега и сравнение |
| Усложнение | Spark Iceberg-коннектор и JDBC читают те же таблицы и SQLite-каталог, которыми управляет PyIceberg |

Навыки разделяются по `;`, пробельные последовательности сжимаются, регистр понижается, пустые элементы и повторы удаляются. Сочетания не учитывают порядок. Вакансии без навыков и без суммы сохраняются в Silver. Частота стека включает вакансии без зарплаты; порог применяется к числу зарплат, а не к частоте.

Хронология `snapshot_date` проверяется отдельно. Если дата снимка раньше публикации, строка сохраняется с предупреждением: семантика вспомогательного поля в исходнике не уточнена, а партиции строятся по корректному `published_at`. Детали аномалий сохраняются в `results/quality_issues.csv`.

Зарплата - середина двух положительных границ либо единственная указанная граница. Для `gross=true` применяется явно заданное **учебное допущение о единой ставке 13%**, а не индивидуальный расчёт налога; для `gross=false` сумма уже считается на руки. USD, EUR и KZT переводятся по последнему действующему на дату публикации курсу ЦБ с учётом номинала. В выходные используется предыдущий курс. Итоговый допустимый диапазон - 10 000-2 000 000 ₽. Отсутствие зарплаты не превращается в ноль.

Сверка с ЛР3 проводится отдельно в прежней методике: RUR/RUB и `gross=false`, без новых ограничений зарплаты. Полный эталон включён в `results/reference_hw3_statistics.csv`. Перед использованием проверяется его SHA-256. Сводка и настройки прежнего расчёта также сохранены в `results/`. Происхождение эталона и контрольные суммы записаны в `results/reference_provenance.json`. Основная витрина добавляет пересчитанные gross/валютные суммы, поэтому её зарплатные объёмы и медианы могут отличаться при совпадении частот.

В ЛР3 порог 20 относился к ранжированию прироста зарплаты; исходная статистика содержала медианы до порога. В этой работе для сравнения выводимых значений на обе стороны явно накладывается порог 30, затем создаётся версия с порогом 10. Медиана точная: Spark `percentile(..., 0.5)` усредняет две центральные суммы при чётном числе наблюдений.

## Команды по отдельности

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m src run
.\.venv\Scripts\python.exe -m src verify
.\.venv\Scripts\python.exe -m src report
.\.venv\Scripts\python.exe -m src package
```

Повторный запуск проверяет SHA-256 и повторно использует завершённый Bronze. Silver и обе версии Gold пересчитываются; метка `hw3` переводится на новую завершённую витрину с порогом 30. История Iceberg не удаляется. Для чистого отдельного эксперимента:

```powershell
.\.venv\Scripts\python.exe -m src run --lakehouse-directory lakehouse_experiment --results-directory results_experiment
```

Тесты проверяют нормализацию и ведущие нули, gross, валютный курс в выходной без использования будущего, некорректные границы/NULL, карантин дубликатов, точную медиану чётной выборки, все размеры сочетаний, границы 9/10/29/30 и сохранение тега после перезаписи. Проверка готовых таблиц читает физические метаданные и обе версии через PyIceberg. Сборка архива дополнительно восстанавливает копию в другую папку и читает её Silver и обе версии Gold.

## Основные результаты

| Файл в `results/` | Содержимое |
| --- | --- |
| `spark_full_statistics.csv` | Все стеки: частота, зарплатные объёмы и точные медианы обеих методик до порогов |
| `top10_frequency_hw3.csv`, `top10_frequency_threshold10.csv` | Топ-10 каждого размера по частоте |
| `top10_salary_*.csv` | Топ-10 каждого размера по медиане среди допустимых значений |
| `hw3_top10_comparison.csv` | Числа топ-10 ЛР3 и ЛР6 рядом |
| `hw3_reconciliation.json` | Полное сравнение с ЛР3, причина различий зарплат |
| `data_quality.json`, `quarantine.csv` | Счётчики каждой проверки и отклонённые записи |
| `silver_partitions.json`, `schemas.json` | Физические партиции и схемы |
| `gold_snapshots.csv`, `gold_history.csv`, `gold_refs.csv` | История и именованная ссылка `hw3` |
| `version_comparison.json`, `newly_visible_medians.csv` | Сравнение версий и вновь доступные медианы |
| `spark_sql_evidence.txt` | Iceberg-планы Spark и вывод метаданных таблицы |

SQL-примеры находятся в `sql/inspect.sql`. Конфигурация общего каталога - `src/runtime.py`, вся логика преобразований - `src/transformations.py`, конвейер - `src/pipeline.py`.

Совместимость с Windows: адаптер `src/local_io.py` корректно обрабатывает `file:///C:/...` и пробелы для PyIceberg 0.10; location передаётся Hadoop без предварительного `%20`, поскольку `Path(String)` сам экранирует строку. Hadoop использует Java-реализацию `BareLocalFileSystem`, JAR передаются через classpath локального процесса. Устанавливать Winutils и Hadoop DLL не нужно. Общий SQLite работает в WAL; архив каталога создаётся SQLite Backup API.

## Перенос архива таблиц

В опубликованном архиве Iceberg адреса SQLite, JSON и Avro используют нейтральный префикс `file:///lakehouse`. Путь исходного компьютера в архив не включается. После распаковки `dist/lab6_lakehouse.zip` в папку `unpacked` выполните из корня проекта:

```powershell
.\.venv\Scripts\python.exe .\unpacked\restore_archive.py --lakehouse .\unpacked\lakehouse
```

Скрипт обновляет пути только в распакованной копии и пересчитывает размеры манифестов. Snapshot ID, тег `hw3` и Parquet сохраняются. При чтении используйте имя каталога `lakehouse`, SQLite `lakehouse/catalog.sqlite`, warehouse `lakehouse/warehouse` и свойство `py-io-impl=src.local_io.LocalArrowFileIO`. Модуль адаптера также включён в архив. Файл `ARCHIVE_README.txt` внутри архива содержит инструкции; SHA-256 архива записан в `results/archive_manifest.json`.

## Источники

- [PyIceberg API: запись, партиции, теги и чтение версий](https://py.iceberg.apache.org/api/)
- [PyIceberg SQL Catalog](https://py.iceberg.apache.org/configuration/#sql-catalog)
- [Iceberg JDBC Catalog](https://iceberg.apache.org/docs/1.9.2/jdbc/)
- [Iceberg Spark Queries: time travel и metadata tables](https://iceberg.apache.org/docs/1.9.2/spark-queries/)
- [PySpark 3.5.7: установка](https://spark.apache.org/docs/3.5.7/api/python/getting_started/install.html)
- [ЦБ: XML-интерфейсы исторических курсов](https://www.cbr.ru/development/SXML/)
- [Локальная Hadoop FileSystem через Java API](https://github.com/globalmentor/hadoop-bare-naked-local-fs)

Точные URL и контрольные суммы скачанных ресурсов находятся в `data/sources.json`. Результаты формируются из собственного полного запуска; синтетические записи используются только в тестах.
