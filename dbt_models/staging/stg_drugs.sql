-- dbt_models/staging/stg_drugs.sql

{{
    config(
        materialized = 'view',
        tags = ['staging', 'dimensions']
    )
}}

SELECT
    TRIM(UPPER(drug_id))                    AS drug_id,

    LOWER(TRIM(drug_name))                 AS drug_name,

    LOWER(TRIM(generic_name))              AS generic_name,

    LOWER(TRIM(category))                  AS category,

    LOWER(TRIM(sub_category))              AS sub_category,

    LOWER(TRIM(dosage_form))               AS dosage_form,

    TRIM(strength)                         AS strength,

    LOWER(TRIM(unit_of_measure))           AS unit_of_measure,

    CAST(requires_rx AS BOOLEAN)           AS requires_rx,

    CAST(controlled_drug AS BOOLEAN)       AS controlled_drug,

    COALESCE(reorder_level, 20)            AS reorder_level,

    COALESCE(standard_price, 0.0)          AS standard_price,

    TRIM(UPPER(supplier_id))               AS supplier_id,

    CAST(is_active AS BOOLEAN)             AS is_active

FROM {{ source('pharmacy_raw', 'drugs') }}

WHERE is_active = TRUE

