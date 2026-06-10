-- dbt_models/models/marts/mart_demand_signals.sql
-- يجمع demand signals للـ ML model (Layer 5)
-- بيحسب velocity + seasonality + reorder urgency

{{
  config(
    materialized  = 'table',
    partition_by  = {'field': 'signal_date', 'data_type': 'date'},
    cluster_by    = ['pharmacy_id', 'drug_id'],
    tags          = ['marts', 'ml'],
    description   = 'Demand signals and features for ML forecasting'
  )
}}

WITH sales AS (
    SELECT * FROM {{ ref('int_daily_sales') }}
),

stock AS (
    SELECT * FROM {{ ref('int_stock_level') }}
),

drugs AS (
    SELECT * FROM {{ ref('stg_drugs') }}
),

dates AS (
    SELECT
        date_day                                        AS date_key,
        EXTRACT(DAYOFWEEK FROM date_day)                AS day_of_week,
        EXTRACT(ISOWEEK   FROM date_day)                AS week_of_year,
        EXTRACT(MONTH     FROM date_day)                AS month_number,
        EXTRACT(QUARTER   FROM date_day)                AS quarter,
        CASE
            WHEN EXTRACT(DAYOFWEEK FROM date_day) IN (6, 7) THEN TRUE
            ELSE FALSE
        END                                             AS is_weekend,
        CASE
            WHEN EXTRACT(MONTH FROM date_day) IN (12, 1, 2) THEN 'winter'
            WHEN EXTRACT(MONTH FROM date_day) IN (3, 4, 5)  THEN 'spring'
            WHEN EXTRACT(MONTH FROM date_day) IN (6, 7, 8)  THEN 'summer'
            ELSE 'autumn'
        END                                             AS season
    FROM UNNEST(
        GENERATE_DATE_ARRAY('2023-01-01', CURRENT_DATE(), INTERVAL 1 DAY)
    ) AS date_day
),

combined AS (

    SELECT
        s.sale_date                             AS signal_date,
        s.pharmacy_id,
        s.drug_id,

        -- Drug features
        dr.category,
        dr.requires_rx,
        dr.controlled_drug,
        dr.reorder_level,

        -- Date features (للـ seasonality في Prophet/sklearn)
        d.day_of_week,
        d.week_of_year,
        d.month_number,
        d.quarter,
        d.is_weekend,
        d.season,

        -- Sales features
        s.daily_qty_sold,
        s.rolling_7d_avg,
        s.rolling_30d_avg,
        s.dod_change_pct,
        s.rx_count,
        s.otc_count,

        -- Stock features
        st.running_stock_level          AS current_stock,
        st.stock_status,
        st.needs_reorder,

        -- Days of supply remaining
        SAFE_DIVIDE(
            st.running_stock_level,
            NULLIF(s.rolling_7d_avg, 0)
        )                               AS days_of_supply,

        -- Sales velocity
        CASE
            WHEN s.rolling_7d_avg > s.rolling_30d_avg * 1.2 THEN 'accelerating'
            WHEN s.rolling_7d_avg < s.rolling_30d_avg * 0.8 THEN 'decelerating'
            ELSE 'stable'
        END                             AS demand_velocity,

        -- Priority score للـ reorder
        CASE
            WHEN st.running_stock_level <= 0                 THEN 100
            WHEN st.needs_reorder AND s.rolling_7d_avg > 0  THEN
                CAST(SAFE_DIVIDE(
                    dr.reorder_level,
                    GREATEST(st.running_stock_level, 1)
                ) * 50 AS INT64)
            ELSE 0
        END                             AS reorder_urgency_score,

        CURRENT_TIMESTAMP()             AS dbt_updated_at

    FROM sales s
    LEFT JOIN stock  st ON s.sale_date   = st.snapshot_date
                       AND s.pharmacy_id = st.pharmacy_id
                       AND s.drug_id     = st.drug_id
    LEFT JOIN drugs  dr ON s.drug_id     = dr.drug_id
    LEFT JOIN dates  d  ON s.sale_date   = d.date_key

)

SELECT * FROM combined