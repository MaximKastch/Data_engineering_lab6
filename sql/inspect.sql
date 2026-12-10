-- Запросы выполняются в Spark с каталогом из src/runtime.py.
SHOW TABLES IN lakehouse.bronze;
SHOW TABLES IN lakehouse.silver;
SHOW TABLES IN lakehouse.gold;

SELECT count(*) FROM lakehouse.bronze.vacancies;
SELECT date_format(published_at, 'yyyy-MM') AS month, count(*) AS vacancies
FROM lakehouse.silver.vacancies GROUP BY 1 ORDER BY 1;

SELECT * FROM lakehouse.gold.skill_salaries.snapshots ORDER BY committed_at;
SELECT * FROM lakehouse.gold.skill_salaries.history ORDER BY made_current_at;
SELECT * FROM lakehouse.gold.skill_salaries.refs ORDER BY name;

SELECT * FROM lakehouse.gold.skill_salaries VERSION AS OF 'hw3' WHERE k = 1
ORDER BY vacancy_count DESC, skills LIMIT 10;

SELECT * FROM lakehouse.gold.skill_salaries WHERE k = 1
ORDER BY vacancy_count DESC, skills LIMIT 10;

-- Изменение порога влияет только на видимость медианы.
SELECT current.k, count(*) AS newly_visible_medians
FROM lakehouse.gold.skill_salaries current
JOIN lakehouse.gold.skill_salaries VERSION AS OF 'hw3' previous
  ON current.k = previous.k AND current.skills = previous.skills
WHERE previous.median_salary_net_rub IS NULL AND current.median_salary_net_rub IS NOT NULL
GROUP BY current.k ORDER BY current.k;
