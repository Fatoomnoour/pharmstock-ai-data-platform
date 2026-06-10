-- dbt_models/models/intermediate/int_stock_level.sql
-- يحسب الـ running stock level لكل drug × pharmacy × date
-- ده اللي بيقول "الدواء ده كام وحدة موجودة دلوقتي"

{{
  config(
    materialized = 'ephemeral',
    tags         = ['intermediate']
  )
}}

WITH sales_out AS (

    SELECT
        sale_date          AS movement_date,
        pharmacy_id,
        drug_id,
        -SUM(quantity_sold) AS qty_movement    -- مبيعات = سالب
    FROM {{ ref('stg_sales') }}
    GROUP BY 1, 2, 3

),

inventory_in AS (

    SELECT
        restock_date       AS movement_date,
        pharmacy_id,
        drug_id,
        SUM(quantity_added) AS qty_movement    -- استلام = موجب
    FROM {{ ref('stg_inventory') }}
    GROUP BY 1, 2, 3

),

all_movements AS (

    SELECT * FROM sales_out
    UNION ALL
    SELECT * FROM inventory_in

),

daily_net AS (

    SELECT
        movement_date,
        pharmacy_id,
        drug_id,
        SUM(qty_movement)   AS net_daily_movement

    FROM all_movements
    GROUP BY 1, 2, 3

),

running_stock AS (

    SELECT
        movement_date                           AS snapshot_date,
        pharmacy_id,
        drug_id,

        net_daily_movement,

        -- Cumulative stock (running total)
        SUM(net_daily_movement) OVER (
            PARTITION BY pharmacy_id, drug_id
            ORDER BY movement_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                       AS running_stock_level

    FROM daily_net

)

SELECT
    *,
    -- Stock status
    CASE
        WHEN running_stock_level <= 0                             THEN 'out_of_stock'
        WHEN running_stock_level <= {{ var('low_stock_threshold') }} THEN 'low_stock'
        WHEN running_stock_level <= 50                            THEN 'medium_stock'
        ELSE 'healthy'
    END                                         AS stock_status,

    -- Reorder flag
    running_stock_level <= {{ var('low_stock_threshold') }}       AS needs_reorder

FROM running_stock