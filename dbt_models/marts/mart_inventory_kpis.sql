-- dbt_models/models/marts/mart_inventory_kpis.sql
-- KPIs للمخزون — stock levels + reorder alerts + expiry risks

{{
  config(
    materialized  = 'table',
    partition_by  = {'field': 'snapshot_date', 'data_type': 'date'},
    cluster_by    = ['pharmacy_id', 'stock_status'],
    tags          = ['marts', 'inventory'],
    description   = 'Inventory KPIs with stock status and reorder signals'
  )
}}

WITH stock AS (
    SELECT * FROM {{ ref('int_stock_level') }}
),

drugs AS (
    SELECT * FROM {{ ref('stg_drugs') }}
),

inventory AS (
    SELECT * FROM {{ ref('stg_inventory') }}
),

-- آخر batch info لكل drug × pharmacy
latest_batch AS (

    SELECT
        pharmacy_id,
        drug_id,
        MAX(restock_date)                               AS last_restock_date,
        MIN(expiry_date)                                AS nearest_expiry,
        SUM(quantity_added)                             AS total_received_30d,
        AVG(cost_per_unit)                              AS avg_cost_per_unit,

    FROM inventory
    WHERE restock_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
    GROUP BY 1, 2

),

final AS (

    SELECT
        s.snapshot_date,
        s.pharmacy_id,
        s.drug_id,

        -- Drug info
        dr.drug_name,
        dr.category,
        dr.reorder_level,
        dr.standard_price,

        -- Stock metrics
        s.running_stock_level           AS current_stock,
        s.net_daily_movement,
        s.stock_status,
        s.needs_reorder,

        -- Financial value
        ROUND(
            s.running_stock_level * COALESCE(lb.avg_cost_per_unit, dr.standard_price),
        2)                              AS stock_value_egp,

        -- Expiry
        lb.nearest_expiry,
        DATE_DIFF(lb.nearest_expiry, s.snapshot_date, DAY)  AS days_to_nearest_expiry,

        CASE
            WHEN DATE_DIFF(lb.nearest_expiry, s.snapshot_date, DAY) <= 7  THEN 'critical'
            WHEN DATE_DIFF(lb.nearest_expiry, s.snapshot_date, DAY) <= 30 THEN 'warning'
            ELSE 'ok'
        END                             AS expiry_risk,

        -- Restock info
        lb.last_restock_date,
        lb.total_received_30d,
        DATE_DIFF(s.snapshot_date, lb.last_restock_date, DAY) AS days_since_restock,

        -- Metadata
        CURRENT_TIMESTAMP()             AS dbt_updated_at

    FROM stock s
    LEFT JOIN drugs      dr ON s.drug_id    = dr.drug_id
    LEFT JOIN latest_batch lb ON s.pharmacy_id = lb.pharmacy_id
                              AND s.drug_id    = lb.drug_id

)

SELECT * FROM final