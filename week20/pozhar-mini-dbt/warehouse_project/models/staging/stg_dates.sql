-- @description: The calendar, with the date column renamed so it is not confused with the SQL type called date.
-- @column date_sk: The day as a yyyymmdd number
-- @column full_date: The calendar date
-- @column year: Calendar year, like 2024
-- @column quarter: Quarter of the year, 1 to 4
-- @column month: Month number, 1 to 12
-- @column month_name: January, February, ...
-- @column day: Day of the month
-- @column day_of_week: Number of the weekday, as stored in the date dimension
-- @column day_name: Monday, Tuesday, ...
-- @column is_weekend: True for Saturday and Sunday
SELECT
    date_sk,
    "date" AS full_date,
    year,
    quarter,
    month,
    month_name,
    day,
    day_of_week,
    day_name,
    is_weekend
FROM {{ source('public', 'dim_date') }}
