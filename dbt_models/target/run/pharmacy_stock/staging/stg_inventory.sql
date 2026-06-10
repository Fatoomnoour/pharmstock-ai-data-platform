

  create or replace view `pharmacy-stock-497016`.`pharmacy_staging`.`stg_inventory`
  OPTIONS()
  as -- dbt_models/models/staging/stg_inventory.sql



WITH source AS (

    SELECT * FROM `pharmacy-stock-497016`.`pharmacy_raw`.`fact_inventory_raw`

),

cleaned AS (

    SELECT
        event_id,
        TRIM(UPPER(pharmacy_id))             AS pharmacy_id,
        TRIM(UPPER(drug_id))                 AS drug_id,
        TRIM(UPPER(supplier_id))             AS supplier_id,

        COALESCE(quantity_added, 0)          AS quantity_added,
        COALESCE(cost_per_unit,  0.0)        AS cost_per_unit,
        ROUND(
            COALESCE(quantity_added, 0) * COALESCE(cost_per_unit, 0.0),
        2)                                   AS total_cost,

        TRIM(batch_number)                   AS batch_number,
        LOWER(TRIM(drug_name))               AS drug_name,

        -- Expiry date — بعض الـ events بيبعتوها كـ string
        SAFE_CAST(expiry_date AS DATE)       AS expiry_date,
        DATE_DIFF(
            SAFE_CAST(expiry_date AS DATE),
            CAST(event_ts AS DATE),
            DAY
        )                                    AS days_to_expiry_at_receipt,

        event_ts,
        ingestion_ts,
        CAST(restock_date AS DATE)           AS restock_date

    FROM source
    WHERE
        event_id IS NOT NULL
        AND quantity_added > 0

)

SELECT * FROM cleaned;

