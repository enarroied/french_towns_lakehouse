# Naming ruleset

Single source of truth for object and column naming in the lakehouse.
Intended readers: dbt singular tests (via `var()`/`fromyaml`), the PR-time
naming checker in `ci/`, and humans.

> **Status: not enforced yet.** These files define the target contract.
> Enforcement tooling (`ci/check_naming.py` and dbt naming tests) will be added
> in a later issue; the commands below are planned and not available yet.

## Files

| File | Purpose |
|------|---------|
| `01_conventions.md` | Human-readable style guide. **Read the preamble first** (English-only, LLM reminder). |
| `02_object_patterns.yml` | Layer enforcement (bronze excluded; target silver+gold, folder mapping TBD) and object prefixes (`dim_`, `fact_`, `bridge_`, `mart_`). |
| `03_column_patterns.yml` | Column rules: booleans, measures, keys, SCD2, audit. |
| `04_exceptions.yml` | Approved deviations. Owner-approved. Each entry has reason, added_by, added_on, optional expires_on. |

## How the rules will be enforced

1. **PR time** — `ci/check_naming.py` will validate declared model names against
   `02_object_patterns.yml` for their layer, and scan for banned tokens.
   Fast, no warehouse needed. Directory-to-layer mapping is TBD until the dbt
   folder reorganization.
2. **Build time** — `dbt test` will run:
   - **Schema tests** on values: `unique`/`not_null` on `id` (dims, bridges,
     and marts that have one) and business-key `*_code` columns,
     `relationships` on FKs, `accepted_values: [true,false]` on booleans,
     `unique_combination_of_columns` on fact grain and bridge pairs,
     `accepted_range` on `_percent`/`_per_thousand`.
   - **Singular tests** on metadata: `dbt/tests/assert_*.sql`
     querying `information_schema.columns` (prefix→type, banned synonyms,
     dims/bridges PK is `id`, fact grain uniqueness, marts have `id` or an
     explicit `meta.no_id_reason` + `meta.grain`, FK name matches target,
     bridge unordered-pair uniqueness, required dimensions exist).
   - **Planned SCD dual-FK test:** `assert_scd_dual_fk` — every model
     (dim, fact, bridge, mart) referencing an SCD2 dim carries both
     `<dim>_id` and `<dim>_entity_id`, both not-null and relationship-tested
     (approved exceptions only). See `01_conventions.md` §4 and §13.
3. **Soft → hard** — new rules start as `warn`; promote to `error` once the
   backlog is cleared. Severity will live in the test config and the YAML.

## Running locally (once implemented)

    dbt build --select state:modified+ --state path/to/manifest
    dbt test --select state:modified+ --state path/to/manifest
    python ci/check_naming.py

## Adding a rule

1. Add the pattern to `02_` or `03_` YAML with `severity`, `owner`, `rationale`.
2. Add or extend the singular test to consume it (load the YAML into a dbt var;
   `fromyaml` parses the YAML string, it does not read files itself — don't
   hardcode the regex).
3. Add the schema test to the affected models' `*_schema.yml` if it's a value rule.
4. Document it in `01_conventions.md`.
5. Start as `warn`, measure blast radius, then promote.

## Adding an exception

Append an entry to `04_exceptions.yml` with `reason`, `added_by`, `added_on`,
and `expires_on` if you want it to self-expire. Owner approval required.

## Excluded

**Bronze is excluded from all naming rules** (column and file level). It is a
faithful landing of source data; source names are not ours to rename.
