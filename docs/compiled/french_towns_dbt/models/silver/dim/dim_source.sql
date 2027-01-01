SELECT
    source_id::INTEGER   AS id,
    source_name::VARCHAR(255)   AS source_name,
    source_label::VARCHAR(255)  AS source_label,
    organization::VARCHAR(255)  AS organization,
    domain::VARCHAR(100)        AS domain,
    source_type::VARCHAR(50)    AS source_type,
    data_types::VARCHAR(255)    AS data_types,
    reference_url::VARCHAR(1024) AS reference_url,
    license::VARCHAR(255)       AS license,
    description::VARCHAR(4096)  AS description
FROM read_csv_auto(
    
    
        's3://staging-current/dim_source/sources_*.csv'
    
)