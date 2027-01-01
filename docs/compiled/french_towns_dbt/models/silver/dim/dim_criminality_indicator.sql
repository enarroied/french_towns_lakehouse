

SELECT
    indicateur_id::INTEGER          AS criminality_indicator_entity_id,
    indicateur_id::INTEGER          AS indicator_code,
    name_fr::VARCHAR(100)           AS name_fr,
    name_en::VARCHAR(100)           AS name_en,
    unite_de_compte_fr::VARCHAR(50) AS counting_unit_fr,
    unite_de_compte_en::VARCHAR(50) AS counting_unit_en
FROM read_csv_auto('s3://staging-current/dim_criminality_indicateur/dim_criminality_indicateur_*.csv')
ORDER BY indicator_code