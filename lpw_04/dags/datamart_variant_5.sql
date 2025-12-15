-- Витрина данных для анализа президентов США
-- Вариант задания №30
-- Создает VIEW на основе обогащенных данных из stg_us_presidents

DROP VIEW IF EXISTS datamart_hr_variant;

CREATE VIEW datamart_hr_variant AS
SELECT
    experience_years,
    city_development_index,
    training_hours,
    target,
    education_level_clean
FROM stg_hr_analytics;

-- Комментарий к витрине
COMMENT ON VIEW datamart_hr_variant IS 
'Обогащенная витрина данных для анализа президентов США. Готова для использования в дашбордах.';