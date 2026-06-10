-- dbt_models/models/intermediate/int_daily_sales.sql
-- يجمع المبيعات على مستوى اليوم لكل drug × pharmacy
-- ephemeral — بتتدمج في الـ mart query مباشرة

{{
  config(
    materialized = 'ephemeral',
    tags         = ['intermediate']
  )
}}

WITH daily AS (

    SELECT
        sale_date,
        pharmacy_id,
        drug_id,
        drug_name,

        -- Daily aggregates
        SUM(quantity_sold)                      AS daily_qty_sold,
        SUM(total_amount_calc)                  AS daily_revenue,
        COUNT(DISTINCT event_id)                AS daily_transactions,
        AVG(unit_price)                         AS avg_unit_price,
        COUNTIF(is_prescription)                AS rx_count,
        COUNTIF(NOT is_prescription)            AS otc_count,

        -- Peak hour
        APPROX_TOP_COUNT(sale_hour, 1)[OFFSET(0)].value  AS peak_hour,

    FROM {{ ref('stg_sales') }}
    GROUP BY 1, 2, 3, 4

),

with_rolling AS (

    SELECT
        *,

        -- 7-day rolling average — للـ demand forecasting
        AVG(daily_qty_sold) OVER (
            PARTITION BY pharmacy_id, drug_id
            ORDER BY sale_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )                                       AS rolling_7d_avg,

        -- 30-day rolling
        AVG(daily_qty_sold) OVER (
            PARTITION BY pharmacy_id, drug_id
            ORDER BY sale_date
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        )                                       AS rolling_30d_avg,

        -- Day-over-day change
        LAG(daily_qty_sold, 1) OVER (
            PARTITION BY pharmacy_id, drug_id
            ORDER BY sale_date
        )                                       AS prev_day_qty

    FROM daily

)

SELECT
    *,
    ROUND(
        SAFE_DIVIDE(daily_qty_sold - prev_day_qty, prev_day_qty) * 100,
    2)                                          AS dod_change_pct

FROM with_rolling