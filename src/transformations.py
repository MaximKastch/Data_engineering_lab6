"""Все фильтры, очистка, типизация и аналитика выполняются выражениями Spark."""
from functools import reduce

from pyspark.sql import Window, functions as F


QUALITY_RULES = {
    "required_fields": ("quarantine", "source, положительный vacancy_id, name и role обязательны: иначе теряется идентичность вакансии."),
    "publication_date": ("quarantine", "Дата публикации должна распознаться и не быть позже контрольной даты; ловит ошибки формата и будущие записи."),
    "snapshot_date": ("warning", "Хронология snapshot_date относительно published_at проверяется отдельно; это вспомогательное поле с неуточнённой семантикой, поэтому аномалия не удаляет вакансию."),
    "unique_vacancy": ("quarantine", "Пара source + vacancy_id уникальна: повторная строка завысила бы частоты и вес зарплаты."),
    "skills_structure": ("quarantine", "Массив навыков отсортирован, уникален, не содержит пустых строк и не увеличился относительно исходных токенов."),
    "salary_bounds": ("salary_null", "Указанные границы конечны, положительны и from <= to; иначе середина интервала не имеет смысла."),
    "gross_known": ("salary_null", "При наличии суммы gross должен быть true/false: неизвестный налоговый статус нельзя угадывать."),
    "currency_rate": ("salary_null", "Для указанной суммы нужен положительный курс на дату публикации, а не будущий курс."),
    "salary_range": ("salary_null", "Рассчитанная рублёвая зарплата на руки находится в диапазоне 10 000-2 000 000; ловит ошибки масштаба и единиц."),
}


def transform_silver(bronze, rates, config):
    selected = bronze.filter(
        (F.col("role") == config["role_filter"])
        & F.lower(F.coalesce(F.col("name"), F.lit(""))).rlike(config["name_pattern"])
    )
    for column in ("vacancy_id", "published_at", "snapshot_date", "salary_from", "salary_to", "gross"):
        selected = selected.withColumn(column + "_raw", F.col(column))
    selected = (selected
        .withColumn("vacancy_id", F.col("vacancy_id").cast("long"))
        .withColumn("employer_id", F.col("employer_id").cast("long"))
        .withColumn("published_at", F.to_date("published_at", "yyyy-MM-dd"))
        .withColumn("snapshot_date", F.to_date("snapshot_date", "yyyy-MM-dd"))
        .withColumn("salary_from", F.col("salary_from").cast("double"))
        .withColumn("salary_to", F.col("salary_to").cast("double"))
        .withColumn("gross", F.when(F.lower(F.trim("gross")) == "true", F.lit(True))
            .when(F.lower(F.trim("gross")) == "false", F.lit(False)))
        .withColumn("currency_code", F.upper(F.trim(F.coalesce(F.col("currency"), F.lit("")))))
        .withColumn("skills", F.array_sort(F.array_distinct(F.filter(F.transform(
            F.split(F.coalesce(F.col("key_skills"), F.lit("")), ";"),
            lambda value: F.lower(F.trim(F.regexp_replace(value, r"[ \t\r\n]+", " ")))),
            lambda value: F.length(value) > 0)))))

    rate_window = Window.partitionBy("currency_code").orderBy("rate_date")
    rates = (rates.withColumn("rate_date", F.to_date("rate_date"))
        .withColumn("rub_per_unit", F.col("rub_per_unit").cast("double"))
        .withColumn("next_rate_date", F.lead("rate_date").over(rate_window)))
    v, r = selected.alias("v"), rates.alias("r")
    selected = (v.join(F.broadcast(r),
        (F.col("v.currency_code") == F.col("r.currency_code"))
        & (F.col("v.published_at") >= F.col("r.rate_date"))
        & ((F.col("v.published_at") < F.col("r.next_rate_date")) | F.col("r.next_rate_date").isNull()), "left")
        .select("v.*", F.col("r.rate_date").alias("exchange_rate_date"), F.col("r.rub_per_unit")))
    ruble = F.col("currency_code").isin("RUR", "RUB")
    selected = (selected.withColumn("rub_per_unit", F.when(ruble, F.lit(1.0)).otherwise(F.col("rub_per_unit")))
        .withColumn("exchange_rate_date", F.when(ruble, F.col("published_at")).otherwise(F.col("exchange_rate_date"))))

    has_from = F.length(F.trim(F.coalesce(F.col("salary_from_raw"), F.lit("")))) > 0
    has_to = F.length(F.trim(F.coalesce(F.col("salary_to_raw"), F.lit("")))) > 0
    has_salary = has_from | has_to

    def valid_bound(name):
        return F.col(name).isNotNull() & ~F.isnan(name) & (F.col(name) > 0) & (F.col(name) < float("inf"))

    bounds_ok = ((~has_from | valid_bound("salary_from")) & (~has_to | valid_bound("salary_to"))
        & (~(has_from & has_to) | (F.col("salary_from") <= F.col("salary_to"))))
    amount = F.when(has_from & has_to, F.col("salary_from") / 2.0 + F.col("salary_to") / 2.0).otherwise(
        F.coalesce(F.col("salary_from"), F.col("salary_to")))
    selected = selected.withColumn("salary_amount", F.when(bounds_ok, amount))
    candidate = (F.col("salary_amount") * F.col("rub_per_unit")
        * F.when(F.col("gross"), F.lit(1.0 - config["gross_tax_rate"])).otherwise(F.lit(1.0)))
    selected = selected.withColumn("salary_net_candidate", F.when(F.col("gross").isNotNull(), F.round(candidate, 2)))

    # Обязательные поля позволяют однозначно считать вакансии, а не анонимные записи.
    required_ok = ((F.col("vacancy_id") > 0) & F.col("vacancy_id").isNotNull()
        & reduce(lambda a, b: a & b,
            (F.length(F.trim(F.coalesce(F.col(name), F.lit("")))) > 0 for name in ("source", "name", "role"))))
    reference = F.lit(config["reference_date"]).cast("date")
    # Нераспознанные и будущие даты исказили бы помесячные партиции.
    publication_ok = F.col("published_at").isNotNull() & (F.col("published_at") <= reference)
    # Снимок до публикации или из будущего - предупреждение: поле не задаёт месяц/зарплату,
    # а исходник не объясняет, является ли оно первым наблюдением или последним обновлением.
    snapshot_ok = (F.col("snapshot_date").isNotNull() & (F.col("snapshot_date") >= F.col("published_at"))
        & (F.col("snapshot_date") <= reference))
    # Один и тот же ID не должен дважды увеличивать частоту навыка и вес зарплаты.
    unique_ok = F.count(F.lit(1)).over(Window.partitionBy("source", "vacancy_id")) == 1
    # Пустой исходный список допустим; непустые элементы обязаны быть уникальны и очищены.
    skills_ok = (F.col("skills").isNotNull() & (F.col("skills") == F.array_sort(F.array_distinct("skills")))
        & F.expr("forall(skills, s -> length(s) > 0 AND s = lower(trim(s)))")
        & (F.size("skills") <= F.size(F.split(F.coalesce(F.col("key_skills"), F.lit("")), ";"))))
    # Испорченная, бесконечная, нулевая или обратная граница не участвует в медианах.
    # При этом сама вакансия сохраняется в знаменателе частот.
    gross_ok = ~has_salary | F.col("gross").isNotNull()
    # Не подставляем сегодняшний или будущий курс: используем последний действующий на дату публикации.
    rate_ok = ~has_salary | ((F.col("rub_per_unit") > 0) & (F.col("exchange_rate_date") <= F.col("published_at")))
    # Диапазон проверяется после конвертации валюты и gross. Отсутствие суммы не является нулевой зарплатой.
    range_ok = (F.col("salary_net_candidate").isNull()
        | F.col("salary_net_candidate").between(config["salary_min"], config["salary_max"]))
    predicates = {
        "required_fields": required_ok, "publication_date": publication_ok, "snapshot_date": snapshot_ok,
        "unique_vacancy": unique_ok, "skills_structure": skills_ok, "salary_bounds": bounds_ok,
        "gross_known": gross_ok, "currency_rate": rate_ok, "salary_range": range_ok,
    }
    for name, predicate in predicates.items():
        selected = selected.withColumn("dq_" + name, F.coalesce(predicate, F.lit(False)))
    selected = selected.withColumn("quality_issues", F.filter(F.array(*[
        F.when(~F.col("dq_" + name), F.lit(name)) for name in predicates]), lambda value: value.isNotNull()))
    structural = [name for name, (action, _) in QUALITY_RULES.items() if action == "quarantine"]
    selected = selected.withColumn("is_valid", reduce(lambda a, b: a & b, (F.col("dq_" + name) for name in structural)))
    salary_valid = reduce(lambda a, b: a & b, (F.col("dq_" + name) for name, (action, _) in QUALITY_RULES.items() if action == "salary_null"))
    selected = (selected.withColumn("salary_net_rub", F.when(salary_valid, F.col("salary_net_candidate")))
        .withColumn("salary_usable", F.col("salary_net_rub").isNotNull())
        # Отдельная колонка сохраняет в точности зарплатную политику ЛР3 для честной сверки.
        .withColumn("salary_hw3", F.when(ruble & (F.col("gross") == False) & bounds_ok, F.col("salary_amount"))))
    return selected


def quality_summary(selected):
    aggregates = [F.count("*").alias("selected_rows"),
        F.sum(F.col("is_valid").cast("long")).alias("valid_rows"),
        F.sum((F.size("skills") == 0).cast("long")).alias("empty_skills"),
        F.count("salary_net_rub").alias("usable_net_salaries"),
        F.count("salary_hw3").alias("hw3_salaries"),
        F.sum((F.col("gross") & F.col("salary_net_rub").isNotNull()).cast("long")).alias("converted_gross"),
        F.sum((~F.col("currency_code").isin("RUR", "RUB") & F.col("salary_net_rub").isNotNull()).cast("long")).alias("converted_foreign")]
    aggregates += [F.sum((~F.col("dq_" + name)).cast("long")).alias(name) for name in QUALITY_RULES]
    result = selected.agg(*aggregates).first().asDict()
    result["checks"] = [{"check": name, "failures": result.pop(name), "action": action, "reason": reason}
        for name, (action, reason) in QUALITY_RULES.items()]
    return result


def compute_statistics(silver):
    # posexplode с возрастающими индексами образует сочетания без перестановок и без Python UDF.
    base = silver.select(F.col("skills").alias("all_skills"), "salary_net_rub", "salary_hw3")
    first = base.select("*", F.posexplode("all_skills").alias("i", "s1"))
    second = first.select("*", F.posexplode("all_skills").alias("j", "s2")).filter(F.col("i") < F.col("j"))
    third = second.select("*", F.posexplode("all_skills").alias("l", "s3")).filter(F.col("j") < F.col("l"))
    combinations = [frame.select(F.lit(size).cast("int").alias("k"),
        F.array(*[F.col("s" + str(index)) for index in range(1, size + 1)]).alias("skills"),
        "salary_net_rub", "salary_hw3") for size, frame in enumerate((first, second, third), 1)]
    emissions = combinations[0].unionByName(combinations[1]).unionByName(combinations[2])
    return emissions.groupBy("k", "skills").agg(
        F.count("*").alias("vacancy_count"), F.count("salary_net_rub").alias("salary_count"),
        # percentile - точная медиана с усреднением центральных чисел при чётном n, как в DuckDB ЛР3.
        F.expr("percentile(salary_net_rub, 0.5)").alias("median_raw"),
        F.count("salary_hw3").alias("hw3_salary_count"),
        F.expr("percentile(salary_hw3, 0.5)").alias("hw3_median_raw"))


def gold_version(statistics, threshold):
    return statistics.select("k", "skills", "vacancy_count", "salary_count",
        F.when(F.col("salary_count") >= threshold, F.col("median_raw")).alias("median_salary_net_rub"),
        F.lit(threshold).cast("int").alias("min_salary_count"))


def top_ten(frame, median_ranking=False):
    order = ([F.col("median_salary_net_rub").desc_nulls_last(), F.col("vacancy_count").desc(), F.col("skills")]
        if median_ranking else [F.col("vacancy_count").desc(), F.col("skills")])
    if median_ranking:
        frame = frame.filter(F.col("median_salary_net_rub").isNotNull())
    return frame.withColumn("rank", F.row_number().over(Window.partitionBy("k").orderBy(*order))).filter("rank <= 10").orderBy("k", "rank")
