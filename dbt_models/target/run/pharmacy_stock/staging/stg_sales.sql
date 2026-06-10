

  create or replace view `pharmacy-stock-497016`.`pharmacy_staging`.`stg_sales`
  OPTIONS()
  as -- dbt_models/models/staging/stg_sales.sql
-- ينظّف fact_sales_raw ويعمل type casting صريح



WITH source AS (

    SELECT * FROM `pharmacy-stock-497016`.`pharmacy_raw`.`fact_sales_raw`
    -- فلتر الـ incremental runs لو Airflow بعت var
    WHERE sale_date >= '2024-01-01'

),

cleaned AS (

    SELECT
        -- Keys
        event_id,
        TRIM(UPPER(pharmacy_id))             AS pharmacy_id,
        TRIM(UPPER(drug_id))                 AS drug_id,

        -- Measures — casting صريح
        CAST(quantity_sold  AS INT64)        AS quantity_sold,
        CAST(unit_price     AS FLOAT64)      AS unit_price,
        ROUND(
            CAST(quantity_sold AS FLOAT64) * unit_price,
        2)                                   AS total_amount,

        -- Flags
        COALESCE(prescription, FALSE)        AS is_prescription,

        -- Metadata
        LOWER(TRIM(drug_name))               AS drug_name,
        event_type,
        CAST(event_ts       AS TIMESTAMP)    AS event_ts,
        CAST(ingestion_ts   AS TIMESTAMP)    AS ingestion_ts,
        CAST(sale_date      AS DATE)         AS sale_date,

        -- Derived
        EXTRACT(HOUR FROM event_ts)          AS sale_hour,
        FORMAT_DATE('%A', sale_date)         AS day_name,
        CASE
            WHEN EXTRACT(HOUR FROM event_ts) BETWEEN 6  AND 11 THEN 'morning'
            WHEN EXTRACT(HOUR FROM event_ts) BETWEEN 12 AND 16 THEN 'afternoon'
            WHEN EXTRACT(HOUR FROM event_ts) BETWEEN 17 AND 20 THEN 'evening'
            ELSE 'night'
        END                                  AS time_of_day

    FROM source
    WHERE
        event_id      IS NOT NULL
        AND drug_id   IS NOT NULL
        AND quantity_sold > 0        -- نشيل الـ corrupted records

)

SELECT * FROM cleaned;

