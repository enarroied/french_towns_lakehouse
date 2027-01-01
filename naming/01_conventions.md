# Naming Conventions for French Towns Lakehouse

> **PREAMBLE**
>
> **Language: English only.** All object names, column names, and code
> identifiers MUST be in English, regardless of source data language.
> Some sources are in French (INSEE communes, "jumelages", etc.); translate
> at the silver layer. Bronze keeps source names verbatim (excluded below).
>
> **If you are an LLM generating or refactoring dbt code: default to English.**
> Do not carry French source tokens into silver/gold identifiers.
> Translate: commune → commune/town, jumelage → twinning, ville → city.
> When unsure, use the English term already used elsewhere in the warehouse. Ask the human in the loop if unsure, he has no better thing to do.
>
> **Booleans are true SQL booleans** (`TRUE`/`FALSE`), never `1`/`0` or `'Y'`/`'N'`.

## 1. Layers

| Layer  | Enforced? | Notes |
|--------|-----------|-------|
| bronze | **No**    | Faithful landing of source data. No renaming, no rules, column or file level. Explicitly excluded. |
| silver | Yes       | Intermediate models. All rules apply. |
| gold   | Yes       | Marts. All rules apply. Object prefixes below. |

## 2. Object prefixes (silver + gold)

| Prefix   | Meaning | Kimball? |
|----------|---------|----------|
| `dim_`   | One row per entity, descriptive attributes | yes |
| `fact_`   | One row per event/snapshot at a declared grain, measures + FKs | yes |
| `bridge_`| Many-to-many resolver between dimensions, no measures, ≥2 FKs | yes |
| `mart_`  | Consumer-shaped wide table (OBT, app feed). Denormalized, non-Kimball. | no |

`agg_`, `obt_`, `wide_` are banned. Aggregates are `fact_*` at a coarser grain.
A one-big-table for an app is `mart_*`.

## 3. Primary key

- `dim_*` and `bridge_*` have a column named exactly **`id`**.
  - `id` is the primary key and is `unique` + `not_null`.
  - `id` is either a natural key that is unique by rule (e.g. INSEE code for
    communes) or a deterministic, idempotent surrogate derived from the natural
    key (e.g. `dbt_utils.generate_surrogate_key`). Keys must be reproducible;
    never generate them randomly.
- `fact_*` has no mandatory `id` column. Its primary key is its declared grain
  (`meta.grain`), tested with `not_null` on the grain columns and
  `unique_combination_of_columns` on the grain key. Dimension FKs remain
  `<entity>_id`.
- `mart_*` favors `id`: include `id` (`unique` + `not_null`) whenever the model
  has a stable row key. If it intentionally has no `id`, the model must declare
  a non-empty `meta.no_id_reason` and document its granularity in `meta.grain`.
- Banned key tokens: `_sk`, `_nk`, `_fk`, `fk_`, `pk_`, `_key`.

## 4. Foreign keys

FK to `dim_<x>` is named **`<x>_id`** (strip the `dim_` prefix, append `_id`).
- `dim_calendar` → `calendar_id`
- `dim_town` → `town_id`
- `dim_commune` → `commune_id`

**SCD2 dual-key rule — applies to every model, not only facts.**
When a `dim_<x>` is SCD Type 2 (carries `valid_from`, `valid_to`, and
`is_current`, or declares `meta.scd_type: 2`), every model referencing it
(`fact_*`, `bridge_*`, `dim_*`, `mart_*`) carries **two** columns per reference:

| Column | Target | Meaning |
|---|---|---|
| `<x>_id` | `dim_<x>.id` | Version FK: the specific dimension version (as-was / point-in-time). It is unique per version row. |
| `<x>_entity_id` | `dim_<x>.<x>_entity_id` | Stable entity FK: the natural/business identity across versions (as-is / current). It repeats on every version of the entity. |

The two keys answer different questions. A fact created when Paris was on
version V1 keeps `commune_id = V1` (join directly to the dimension version to
see Paris as it was then) and keeps `commune_entity_id = '75056'` (join to
`dim_communes WHERE is_current` to see Paris today, or group across versions
for comparisons). This is the standard SCD2 dual-key pattern; it is not a
duplicate FK. Both columns are `not_null` and each has a `relationships` test,
except documented historical/unmatched exceptions in `04_exceptions.yml`.

Version selection:
- **Dated models** (facts, dated bridges/events): `<x>_id` is the dimension
  version valid at the event/relationship date.
- **Undated models** (timeless bridges, snapshots, child dims): `<x>_id` is
  the dimension version active when the row is created/loaded (current version
  at load time). The entity key still links to the stable identity.

Non-SCD (Type 1) dimensions keep a single FK `<x>_id` → `dim_<x>.id`, with no
`<x>_entity_id` (e.g. `dim_calendar` has only `calendar_id`).

**Same-table FKs** (two FKs to the same dim):
- Default: `from_<x>_id` / `to_<x>_id` (and for SCD2 also
  `from_<x>_entity_id` / `to_<x>_entity_id`).
- Approved flexibility: `<role>_<x>_id` (and `<role>_<x>_entity_id` for SCD2)
  when the role is semantically clearer (e.g. `twin_town_id` /
  `twin_town_entity_id`). Must be declared in `meta.role_fk_targets`.
- Every version FK resolves to exactly one `dim_*.id` and every entity FK to
  exactly one `dim_*.`<x>_entity_id`, enforced by `relationships`.

## 5. Optional business-key attribute

If a model carries a business key *in addition to* its `id` (rare), name it
`<entity>_code` and test `unique` + `not_null`. This is a fallback so it
doesn't collide with `id` or banned tokens — not a required convention.

## 6. Booleans

- Storage: real SQL `boolean` (`TRUE`/`FALSE`). Not `tinyint`/`char(1)`.
- Values: `TRUE`/`FALSE` only. Not `1`/`0`, not `'Y'`/`'N'`.
- Nullable: **no** — `is_*` etc. are `not_null`. Tri-state must be encoded
  in a second flag or a named state.
- Naming: prefixes `is_`, `has_`, `can_`, `was_`.
  - error: a column with one of these prefixes must be `boolean`.
  - warn: a `boolean` column must have one of these prefixes.

## 7. Measures — all suffixes

| Semantic | Canonical | Banned |
|---|---|---|
| count | `_count` | `nb_`, `_nb`, `number_`, `_number`, `_cnt`, `_qty` |
| amount (money) | `_amount` | `sum_`, `_sum`, `_total`, `_amt` |
| percent (0–100) | `_percent` | `_share`, `_pct`, `_ratio`, `_index`, `_coeff`, `_rate` |
| per-thousand | `_per_thousand` | `_pm`, `_per_mille` |
| duration | `_seconds`/`_minutes`/`_hours`/`_days` | `_dur`, `_secs`, `_mins` |

Every measure is `<entity>_<semantic>`: `orders_count`, `revenue_amount`,
`margin_percent`, `churn_per_thousand`, `delivery_days`.

Percentages use the canonical `_percent` suffix on a **0–100 scale** (signed
values such as `tax_percent` are allowed where meaningful). Do not use
`_share` or `_rate` for percent values; use `_per_thousand` for per-mille.

Aggregates are `fact_*` at a coarser grain — same measure suffixes, no
`agg_` prefix, no `sum_`/`_total` exception.

## 8. Fact integrity

- Each `fact_*` declares `meta.grain` as its grain columns (including the
  required dimension FKs) and `meta.required_dimensions` (e.g.
  `[customer, date, product]`).
- Every required FK gets `not_null` + `relationships`.
- A singular test asserts each required dimension column actually exists on
  the fact (catches "forgot to add the FK").
- Grain uniqueness: grain columns are `not_null`, with
  `unique_combination_of_columns` on `meta.grain` (no surrogate `id` required).

## 9. Bridge pattern — mandatory symmetric view

A bridge stores **one canonical row per relationship**, with the model
enforcing a canonical order (e.g. `town_id < twin_town_id`).

- Surrogate PK: `id` (`unique` + `not_null`), deterministic and reproducible
  from the canonical pair.
- Business grain: **unordered** pair uniqueness — `least(a,b), greatest(a,b)`.
  This makes `(A,B)` and `(B,A)` impossible to both exist.
- **Homogeneous pairs vs heterogeneous bridges:** canonical ordering and the
  symmetric companion apply to same-dimension pair bridges (e.g.
  `bridge_neighbour_communes`). Bridges between different dimension types
  (e.g. communes ↔ zip codes, monuments ↔ communes) use an ordered dimension
  pair instead; they do not need a symmetric companion and declare
  `meta.heterogeneous: true`. Technical bridges such as `bridge_source_links`
  declare `meta.technical: true` instead.
- **Mandatory symmetric companion for homogeneous pairs**: every same-dimension
  bridge gets a companion view or table that unions both directions so
  consumers can query `WHERE from_commune_entity_id = X` regardless of which
  side X landed on. This companion is a *required* part of the pattern, not
  optional.
- Bridge rules: no measure columns; ≥2 FKs; composite grain uniqueness.

## 10. Non-Kimball presentation tables

`mart_*` is a consumer-shaped wide table (OBT, app feed). It is deliberately
non-Kimball:
- No `meta.required_dimensions`.
- No bridge "≥2 FKs / no measures" rule.
- Measure suffixes and boolean prefixes still apply to its columns.
- `id` is preferred and required whenever a stable row key exists. A mart
  without `id` must declare a non-empty `meta.no_id_reason`. All marts must
  declare `meta.grain` describing their granularity.

## 11. Exceptions

`04_exceptions.yml` is the single allow-list. Approved by the repo owner.
Each entry: `reason`, `added_by`, `added_on`, optional `expires_on`.

## 12. SCD Type 2 dimensions

Slowly changing dimensions (Type 2) use these reserved columns:

| Column | Rule | Purpose |
|---|---|---|
| `valid_from` | `DATE`, `not_null` | Start of the version's validity |
| `valid_to` | `DATE`, `not_null`; sentinel `DATE '9999-12-31'` while current | End of validity |
| `is_current` | `BOOLEAN`, `not_null`; follows §6 boolean rules | Current version flag |
| `<entity>_entity_id` | natural/entity key matching `^[a-z0-9_]+_entity_id$` | Stable entity identity across versions |
| `id` | PK per §3 | Version (surrogate) key |
| `inserted_at` | audit timestamp | Row insertion time |

`valid_to` uses the sentinel `DATE '9999-12-31'` for current rows, never `NULL`.

Type 1 / reference dimensions (e.g. `dim_calendar`) do not carry these columns
and are not SCD2.

Audit columns: `inserted_at` is canonical; `created_at` and `updated_at` are
banned.

### Banned legacy names and migration

| Current | Convention | Action |
|---|---|---|
| `surrogate_key` | `id` | rename (error) |
| `effective_date` | `valid_from` | rename (error) |
| `expiry_date` | `valid_to` | rename (error) |
| natural key as-is | `<entity>_entity_id` | add alias |
| `is_current` | `is_current` | keep |
| `inserted_at` | `inserted_at` | keep; covered by audit rules |
| `9999-12-31` sentinel | sentinel | keep; documented above (not `NULL`) |

Additional banned patterns are defined in `03_column_patterns.yml` (`scd.banned`).

### Invariants

These invariants become dbt singular tests:

```sql
-- exactly one current row per entity
select <entity>_entity_id
from dim_x
group by 1
having sum(case when is_current then 1 else 0 end) <> 1;

-- valid_to is sentinel iff is_current
select *
from dim_x
where (is_current and valid_to <> DATE '9999-12-31')
   or (not is_current and valid_to = DATE '9999-12-31');

-- no duplicate valid_from per entity
select <entity>_entity_id, valid_from, count(*)
from dim_x
group by 1, 2
having count(*) > 1;

-- valid_to > valid_from
select * from dim_x where valid_to <= valid_from;
```

## 13. SCD2 dual foreign keys in all models

When any model (`dim_*`, `fact_*`, `bridge_*`, or `mart_*`) references an SCD2
`dim_*`, it MUST carry **both** keys per referenced dimension:

| Column | Target | Purpose |
|---|---|---|
| `<dim_without_prefix>_id` | `dim_<dim>.id` (version key) | as-was / point-in-time join (equality) |
| `<dim_without_prefix>_entity_id` | `dim_<dim>.<entity>_entity_id` | as-is / current-view join, and grouping versions |

Both columns are `not_null` and each has a `relationships` test (except
approved historical/unmatched exceptions). A bridge referencing two SCD2
dimensions therefore carries four keys (two per dimension), plus its own `id`.

Example (fact):

    fact_orders
      id
      customer_id           -> dim_customer.id                # version at event time
      customer_entity_id    -> dim_customer.customer_entity_id # stable entity
      order_date
      ...

Example (bridge):

    bridge_communes_zip_codes
      id
      commune_id              -> dim_communes.id
      commune_entity_id       -> dim_communes.commune_entity_id
      zip_code_id             -> dim_zip_codes.id
      zip_code_entity_id      -> dim_zip_codes.zip_code_entity_id
      ...

Example (dim referencing another SCD dim):

    dim_geography
      id
      geography_entity_id     -> own stable entity key
      commune_id              -> dim_communes.id
      commune_entity_id       -> dim_communes.commune_entity_id
      ...

Example for `dim_customer` (SCD2) referenced by `fct_orders`:

    fct_orders
      id
      customer_id           -> dim_customer.id              (version at event time)
      customer_entity_id    -> dim_customer.customer_entity_id  (stable entity)
      order_date
      ...

Join patterns:

- **As-was (point-in-time):** `join dim_customer d on f.customer_id = d.id`
  (equality; cheapest). Alternatively range-join on
  `f.customer_entity_id = d.customer_entity_id and f.order_date between d.valid_from and d.valid_to`.
- **As-is (current):** `join dim_customer_current d on f.customer_entity_id = d.customer_entity_id`
  where `dim_customer_current` is the view `select * from dim_customer where is_current`.

The rule is evaluated per referenced dimension. A model with both SCD2 and
Type 1 dimensions carries both keys only for the SCD2 ones:

    fact_sales
      customer_id        -> dim_customer.id
      customer_entity_id -> dim_customer.customer_entity_id
      calendar_id        -> dim_calendar.id        # Type 1: single FK only

Non-SCD (Type 1) dimensions are unchanged: a single FK `<dim>_id`, no
`<dim>_entity_id` (e.g. `dim_calendar` has only `calendar_id`).

### Which dimensions are SCD2

A `dim_*` is SCD2 if it carries `valid_from`, `valid_to`, and `is_current`.
Facts referencing such a dim must follow the dual-FK rule. Declare this in the
dim's `meta` if it helps the tests:

    models:
      - name: dim_customer
        meta:
          scd_type: 2
