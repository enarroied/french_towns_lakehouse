WITH monument_domains AS (
    SELECT
        monument_entity_id,
        domain,
        protection_level,
        protection_scope
    FROM "polaris"."lakehouse"."dim_monument"
    WHERE is_current
),

commune_monuments AS (
    SELECT
        b.commune_entity_id,
        b.monument_entity_id,
        d.domain,
        d.protection_level,
        d.protection_scope
    FROM "polaris"."lakehouse"."bridge_monument_communes" b
    JOIN monument_domains d
        ON b.monument_entity_id = d.monument_entity_id
),

communes_current AS (
    SELECT
        commune_entity_id,
        id AS commune_id
    FROM "polaris"."lakehouse"."dim_communes"
    WHERE is_current
)

SELECT
    md5(c.commune_entity_id) AS id,
    c.commune_id,
    c.commune_entity_id,
    COALESCE(COUNT(DISTINCT cm.monument_entity_id), 0) AS total_monuments,

    COUNT(DISTINCT CASE WHEN cm.domain = 'architecture religieuse'
        THEN cm.monument_entity_id END) AS religious_count,
    COUNT(DISTINCT CASE WHEN cm.domain = 'architecture domestique'
        THEN cm.monument_entity_id END) AS domestic_count,
    COUNT(DISTINCT CASE WHEN cm.domain = 'architecture administrative'
        THEN cm.monument_entity_id END) AS administrative_count,
    COUNT(DISTINCT CASE WHEN cm.domain = 'architecture militaire'
        THEN cm.monument_entity_id END) AS military_count,
    COUNT(DISTINCT CASE WHEN cm.domain = 'architecture funéraire et commémorative'
        OR cm.domain = 'architecture funéraire'
        THEN cm.monument_entity_id END) AS funerary_count,
    COUNT(DISTINCT CASE WHEN cm.domain = 'génie civil'
        THEN cm.monument_entity_id END) AS civil_engineering_count,
    COUNT(DISTINCT CASE WHEN cm.domain = 'industrie et artisanat'
        OR cm.domain = 'industrie'
        THEN cm.monument_entity_id END) AS industrial_count,
    COUNT(DISTINCT CASE WHEN cm.domain = 'architecture agricole'
        THEN cm.monument_entity_id END) AS agricultural_count,
    COUNT(DISTINCT CASE WHEN cm.domain = 'architecture scolaire et éducative'
        THEN cm.monument_entity_id END) AS educational_count,
    COUNT(DISTINCT CASE WHEN cm.domain NOT IN (
        'architecture religieuse', 'architecture domestique',
        'architecture administrative', 'architecture militaire',
        'architecture funéraire et commémorative', 'architecture funéraire',
        'génie civil', 'industrie et artisanat', 'industrie',
        'architecture agricole', 'architecture scolaire et éducative'
    ) OR cm.domain IS NULL THEN cm.monument_entity_id END) AS other_count,

    COUNT(DISTINCT CASE WHEN cm.protection_level = 'classé'
        THEN cm.monument_entity_id END) AS classified_count,
    COUNT(DISTINCT CASE WHEN cm.protection_level = 'inscrit'
        THEN cm.monument_entity_id END) AS inscribed_count,
    COUNT(DISTINCT CASE WHEN cm.protection_scope = 'partiellement'
        THEN cm.monument_entity_id END) AS partial_protection_count

FROM communes_current c
LEFT JOIN commune_monuments cm
    ON c.commune_entity_id = cm.commune_entity_id
GROUP BY c.commune_entity_id, c.commune_id