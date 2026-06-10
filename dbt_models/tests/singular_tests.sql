-- dbt_models/tests/singular_tests.sql
-- بيفشل لو الـ test لقى rows — ده هو الـ dbt convention

-- Test 1: لا يوجد مبيعات أكتر من الـ stock الموجود
-- (لو الـ stock نزل تحت صفر معناها في data quality issue)
SELECT
    m.pharmacy_id,
    m.drug_id,
    m.snapshot_date,
    m.current_stock

FROM {{ ref('mart_inventory_kpis') }} m
WHERE
    m.current_stock < -100    -- هامش معقول للـ adjustments
    AND m.snapshot_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)

-- ──────────────────────────────────────────────────────
-- Test 2: تأكد إن الـ demand signals ليها daily_qty_sold موجب
-- شغّليها كملف منفصل: tests/assert_positive_sales.sql

-- SELECT *
-- FROM {{ ref('mart_demand_signals') }}
-- WHERE daily_qty_sold < 0