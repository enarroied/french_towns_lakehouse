# Source coverage perimeter — overseas France

This document records which sources and dbt models are expected to contain
overseas French communes/territories, and why some do not. It is enforced by
the `assert_outre_mer_coverage` and `assert_outre_mer_coverage_warn` dbt tests
(issue #108).

## Territories and current code sets

Overseas France is identified by department/territory code in `dim_communes`:

| Code | Name | Current classification |
|---|---|---|
| `971` | Guadeloupe | DROM |
| `972` | Martinique | DROM |
| `973` | Guyane | DROM |
| `974` | La Réunion | DROM |
| `976` | Mayotte | DROM (since 2011) |
| `975` | Saint-Pierre-et-Miquelon | COM |
| `977` | Saint-Barthélemy | COM |
| `978` | Saint-Martin | COM |
| `981` | Île des Faisans | COM / condominium |
| `984` | Terres australes et antarctiques françaises (TAAF) | COM |
| `986` | Wallis-et-Futuna | COM |
| `987` | Polynésie française | COM |
| `988` | Nouvelle-Calédonie | COM |
| `989` | Clipperton | COM |

`dim_communes` classifies all of these with `is_metropolitan_france = false`;
the `territory_type` column uses `METROPOLE_DROM` for the five DROM and
`COM` for the other collectivities/territories. The canonical list lives in
`dbt_project.yml` under `vars.overseas_departments`.

## How coverage is tested

Commune-scoped models declare their overseas perimeter in schema YAML:

```yaml
meta:
  overseas_coverage: required       # required | warning | not_required
  overseas_departments: ['971', '972']
  overseas_coverage_reason: "..."   # required for warning / not_required
```

- `required` — missing any declared overseas department fails dbt.
- `warning` — missing declared departments produces a dbt WARN.
- `not_required` — no assertion; requires a documented reason.
- Every commune-scoped model must declare `overseas_coverage`; omitting it is a
  metadata failure in the error-level test.

The tests check rows by joining each model's commune reference column to current
`dim_communes` and matching `department_code`. SCD models are restricted to
`is_current = true` rows. Bridges with multiple commune columns (for example
`from_commune_entity_id` / `to_commune_entity_id`) match if the territory appears
on either side. `commune_entity_column` overrides the detected column for
non-standard references (currently `dim_monument.primary_commune_code`).

## Model expectations

| Model | Level | Expected overseas codes | Reason / gaps |
|---|---|---|---|
| `dim_communes` | required | all 14 | INSEE COG includes all French communes including COM |
| `dim_geography` | required | all except `981` | IGN contours do not include Île des Faisans |
| `dim_monument` | warning | `971,972,973,974,975,976,977,978` | Monument-level dimension; Mérimée source covers DROM + Saint-Pierre-et-Miquelon/Saint-Barthélemy/Saint-Martin only |
| `fact_population` | required | `971,972,973,974,975,976,977,978,986,987,988` | INSEE historical + overseas population complement; no population for uninhabited `981`, `984`, `989` |
| `mart_population_evolution` | required | same as `fact_population` | Derived from `fact_population` |
| `fact_salaries` | required | `971,972,973,974,976` | INSEE salaries covers DROM only, including Mayotte |
| `fact_equipment` | required | `971,972,973,974,976` | BPE covers DROM only, including Mayotte |
| `fact_income` | required | `972,974` | Filosofi commune files in this lakehouse contain Martinique and La Réunion only |
| `fact_unemployment` | required | `971,972,973,974,975,977,978` | INSEE base-cc-emploi-pop-active covers the four historic DROM + Saint-Pierre-et-Miquelon/Saint-Barthélemy/Saint-Martin; Mayotte and other COM absent |
| `fact_criminality` | required | `971,972,973,974,976` | SSMSI source covers DROM only, including Mayotte |
| `bridge_communes_zip_codes` | required | `971,972,973,974,975,976,977,978,986,987,988,989` | La Poste postal-code file covers DROM + these COM; no postal rows for `981`, `984` |
| `bridge_monument_communes` | required | `971,972,973,974,975,976,977,978` | Mérimée source coverage (same eight territories as `dim_monument`) |
| `bridge_neighbour_communes` | required | `971,972,973,974,976,986,987,988` | Shared-boundary neighbours exist in these territories; `975`/`977`/`978` are single-commune island collectivities with no pair, and `981`/`984`/`989` have no neighbouring pair |
| `bridge_neighbour_communes_symmetric` | required | same as `bridge_neighbour_communes` | Symmetric view of the same pairs |
| `mart_commune_monument_stats` | required | all 14 | Left join from all current `dim_communes` rows, so all overseas communes appear |

## Source-level coverage and rationale

| Source / model | Overseas coverage | Why / source limit |
|---|---|---|
| `historical_population` + `overseas_population` (`fact_population`, `mart_population_evolution`) | DROM + `975,977,978,986,987,988` | INSEE historical population is complemented by the local `overseas_population` CSV; territories with no permanent population/commune data (`981`, `984`, `989`) are absent |
| `salaries` (`fact_salaries`) | DROM + Mayotte | INSEE Base Recensement Tous Salaires only has DROM rows; no COM rows |
| `bpe` (`fact_equipment`) | DROM + Mayotte | BPE only has DROM rows; no COM rows |
| `filosofi_income` (`fact_income`) | `972`, `974` only | The Filosofi files used here only provide Martinique and La Réunion; Guadeloupe, Guyane, Mayotte, and COM are absent |
| `unemployment` (`fact_unemployment`) | `971,972,973,974,975,977,978` | INSEE base-cc-emploi-pop-active source does not include Mayotte or the other COM |
| `criminality` (`fact_criminality`) | DROM + Mayotte | SSMSI crime statistics source covers DROM only; no COM rows |
| `zip_codes` (`bridge_communes_zip_codes`) | DROM + `975,977,978,986,987,988,989` | La Poste postal-code file has no rows for `981` (Faisans) or `984` (TAAF) |
| `monuments_historiques` (`dim_monument`, `bridge_monument_communes`) | DROM + `975,977,978` | Base Mérimée covers DROM and Saint-Pierre-et-Miquelon/Saint-Barthélemy/Saint-Martin only; no other COM |
| `french_communes` (`dim_geography`) | all except `981` | IGN contours file has no Île des Faisans geometry |
| `cog_ensemble` (`dim_communes`) | all 14 | COG is the national administrative reference |

## DROM scope changes and historical years

- **Mayotte (`976`)** became a DROM in **2011** (previously a COM). The current
  COG classifies it as `METROPOLE_DROM`; coverage tests use explicit territory
  codes rather than a hardcoded 971–974 list. Mayotte is covered by
  population (2007–2024 and 2026), salaries (2023–2024), equipment (2025), and
  criminality (2016–2025), but not by unemployment or Filosofi because those
  source datasets do not cover it.
- **Saint-Barthélemy (`977`) and Saint-Martin (`978`)** became separate COM in
  **2007** (split from Guadeloupe). They are separate codes in current COG and
  are covered where the source includes them (population, unemployment, postal
  codes, monuments).
- **Other territories** (`975`, `981`, `984`, `986`, `987`, `988`, `989`) are
  COM/other territories; their presence is defined per source/model in the
  tables above, not assumed universally.
- The tests assert **at least one row per expected territory** in each model
  (current rows for SCD models). They do not require annual continuity; a
  source may legitimately have census-year gaps (for example overseas
  population census years). Yearly coverage expectations can be added later if
  a model makes year-specific claims.

## Models intentionally out of scope

- `dim_zip_codes` — postal-code-grain dimension; it has no commune foreign key
  (only aggregate `commune_count`). The commune-to-postal-code relationship is
  tested through `bridge_communes_zip_codes`.
- `fact_classification_history`, `bridge_source_links` — no commune foreign key.
- `dim_calendar`, `dim_equipment`, `dim_criminality_indicator`, `dim_source`,
  `dim_labels` — no commune foreign key (or placeholder).

## Adding a new source or model

1. Declare the expected perimeter in the model schema `meta` using
   `overseas_coverage` and `overseas_departments` (and `overseas_coverage_reason`
   when `warning`/`not_required`).
2. Add the model to `vars.commune_scoped_models` in `dbt_project.yml` so dbt
   registers test dependencies.
3. Update this document with the source/model perimeter and why gaps exist.
4. Run `dbt test --select assert_outre_mer_coverage assert_outre_mer_coverage_warn`
   and the metadata pytest guard.
