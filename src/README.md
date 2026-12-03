# Reporting Scripts

This directory contains Python scripts that generate reporting datasets. Each script fetches data from various sources (APIs, CSV feeds, parquet files) and outputs a CSV file for reporting purposes.

Scripts are listed alphabetically below. `utils.py` is not a standalone script — it's a shared module (`get_http_session`, `read_csv_with_retry`) imported by many of the scripts below to add retry handling around HTTP/CSV requests.

## Downloading Generated Reports

All scripts in this directory are run automatically every night, and their CSV outputs are published at:

```text
https://files.planning.data.gov.uk/reporting/<filename>.csv
```

just swap in the filename from the script's **Output(s)** entry below — e.g. `deleted_entities.csv` (from `check_deleted_entities.py`) is published at `https://files.planning.data.gov.uk/reporting/deleted_entities.csv`.

## Scripts

### check_deleted_entities.py

Identifies entities that have been removed from datasets but were previously expected to be present.

**What it does:**

- Fetches expectations data to identify datasets with deleted entities
- Extracts entity IDs from the expectation details
- Enriches entity data by looking up names and references from parquet files (one file per dataset)
- Merges with organisation information for context
- Outputs a CSV with all required reporting columns

**Output:** `deleted_entities.csv`

**Run:** `python src/check_deleted_entities.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### dataset_resource_vs_platform_report.py

Compares entity counts between the Platform and dataset_resource data for ODP datasets to identify potential data duplication.

**What it does:**

- Fetches reporting_historic_endpoints from Datasette (paginated JSON)
- Filters to 5 ODP datasets (article-4-direction-area, conservation-area, listed-building-outline, tree, tree-preservation-zone) and active endpoints, deduplicates on resource
- Fetches dataset_resource.csv for each dataset and merges on (dataset, resource)
- Aggregates entity/entry/line counts per LPA
- Fetches platform dataset CSVs and counts entities per organisation, excluding entities with quality "some"
- Compares platform entity counts against dataset_resource line counts via a ratio
- Carries through each endpoint's latest status (200, 404, etc, from reporting_historic_endpoints) so stale/broken endpoints are visible alongside their counts

**Outputs:**

- `dataset_resource_odp_detailed_counts.csv`
- `dataset_resource_vs_platform_odp_summary.csv`

**Run:** `python src/dataset_resource_vs_platform_report.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### distant_geometry_facts.py

Lists geometry facts that are far from their entity's current geometry because of a redirect or lookup on our side, so the config can be fixed. Facts that are far away because of the publisher's own data, such as corrected coordinates or a reused reference, are left out.

**What it does:**

- Downloads each geography dataset's sqlite file in turn, skipping files over `--max-download-mb` (default 2,500 MB). That currently leaves out flood-risk-zone, listed-building-outline, scheduled-monument, tree and tree-preservation-zone
- Flags a geometry or point fact as distant when its centroid is more than 2 km from the centroid of the entity's current geometry, and more than 10 times the size of that geometry (the square root of its area). The second test stops large shapes being flagged when their boundary is redrawn
- Finds the source rows that supplied each distant fact, with the reference and name on the same row, and the publisher, collection dates and endpoint from the collection's `resource.csv` and `endpoint.csv`
- Works out how each source record reached the entity, using the collection's `lookup.csv` and `old-entity.csv` and resolving lookups as the pipeline does (organisation and reference, then reference alone, with a later row replacing an earlier one):
  - `redirect` - the record's lookup points at another entity, which is redirected to this one. `high` confidence when the record's name is clearly different from the entity's name, `medium` when there are no names to compare and the references differ. Names that are only a copy of the reference, a bare number or a GIS layer id are not compared. A redirect of a record with the same reference as the entity is treated as the publisher's data, as it is the same record re-keyed
  - `lookup-to-another-publishers-entity` - the lookup puts another publisher's record, with a clearly different name, straight onto this entity
- Gives one row per entity and source record, with a `suggested_action` naming the redirect or lookup row to check
- Sorts records that are still being published first, as they come back on every rebuild until the config is fixed
- Prints a count of every cause per dataset, including `publisher-data` and `unresolved` records that are not written to the report

**Output:** `distant_geometry_facts.csv`

**Run:** `python src/distant_geometry_facts.py --output-dir <directory>` (or `python3` depending on your system setup). Add `--datasets conservation-area,article-4-direction-area` to check only some datasets

---

### documentation_url_tasks.py

Reports endpoints that are no longer linked from their documentation page, for spotting an LPA that has moved its data to a new URL.

**What it does:**

- Fetches the nightly task table (from S3 when `COLLECTION_DATA_BUCKET` is set, so the CDN cache can't serve an old copy, otherwise from the public files site) and keeps the tasks with `task_source = documentation-url`. These are raised by the task pipeline in [pyspark-jobs](https://github.com/digital-land/pyspark-jobs), which fetches each live endpoint's documentation page and checks it still links to the endpoint URL, so this report reads the task table rather than checking anything itself
- Spreads each task's details into columns: the endpoint URL, the documentation URL(s) checked, the result, and any fetch errors (`http-403`, `timeout`, ...). The result is one of:
  - `not-found` — the page was read but no longer links to the endpoint (for an ArcGIS or WFS endpoint, to its service)
  - `documentation-url-gone` — the page returns 404 or 410, so it has been removed
  - `unreachable` — the page could not be read for another reason, usually a site blocking automated requests (403)
- Lists the data-file links found on the page (`candidate_links`), and picks out `likely_replacement`: a link with the same file name as the endpoint at a new URL, as a council website gives each new upload
- Shows where a documentation page now redirects to (`redirects`), when it has moved to a different page
- Adds `guidance` for each row on what the LPA needs to do, worded so it can be forwarded to them
- Adds organisation names, and sorts `not-found` rows first, then `documentation-url-gone`, then `unreachable`

**Output:** `documentation_url_tasks.csv`

**Run:** `python src/documentation_url_tasks.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### duplicate_geometry_expectations.py

Extracts and enriches duplicate-geometry entity matches flagged by expectation checks, with organisation and ODP context.

**What it does:**

- Fetches the expectations table and filters to `duplicate_geometry_check` operations
- Parses complete/single geometry matches out of the expectation details
- Enriches each matched entity pair (A/B) with name, dates, geometry and organisation from the relevant dataset's parquet file
- Looks up organisation references via each dataset's pipeline lookup file, and flags whether the two matched entities belong to the same organisation
- Flags whether entity B's organisation is part of the open-digital-planning (ODP) project

**Outputs:**

- `duplicate_entity_expectation.csv` (geometry columns dropped, for reporting)
- `duplicate_entity_expectation_geographies.csv` (geometry columns retained, for geospatial analysis)

**Run:** `python src/duplicate_geometry_expectations.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### endpoint_dataset_issue_type_summary.py

Exports the full `endpoint_dataset_issue_type_summary` Datasette performance table as-is.

**What it does:**

- Streams the complete `endpoint_dataset_issue_type_summary` table from the performance Datasette database

**Output:** `endpoint_dataset_issue_type_summary.csv`

**Run:** `python src/endpoint_dataset_issue_type_summary.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### endpoints_missing_doc_urls.py

Reports on endpoints missing a documentation URL, with summary statistics printed to the console.

**What it does:**

- Fetches endpoint/source/organisation metadata via a paginated SQL query against Datasette
- Flags rows where `documentation_url` is blank, and whether the endpoint is active (no `end_date`)
- Prints summary stats to the console: total/percent missing, top affected pipelines, active vs ended counts, most recent missing entry
- Saves all endpoint rows, with the missing-documentation flag, to CSV

**Output:** `all_endpoints_and_documentation_urls.csv`

**Run:** `python src/endpoints_missing_doc_urls.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### entities_conflicting_organisations.py

Flags entities with facts from two or more active LPAs. These usually come from our own config rather than the LPAs' data, so this is for internal monitoring.

**What it does:**

- Compares active LPAs only (anything with a `local_planning_authority` code, including national parks). Organisations with an `end_date` are ignored, so councils merged by local government reorganisation don't count
- Leaves out counties, combined authorities and the GLA, as their regional registers overlap LPA data by design and every case found was historic. This means a district's file registered to its county by mistake wouldn't be caught. Government bodies such as Historic England are also out of scope, as their national data is expected to overlap with LPAs'
- Finds each LPA's files per dataset from `resource_organisation` and `resource_dataset`, for published datasets with two or more LPAs. Files registered to several active organisations, including non-LPAs such as the GLA, are left out, as they can't show who supplied a fact
- Queries `fact_resource` for the entities each organisation has facts for, in batches of files. `fact_resource` has redirects applied, so entities that were redirected into one another are included
- Reports entities with facts from more than one LPA, sorted by dataset and entity
- For each one, adds the entity's name, reference and current organisation, each organisation's latest file and whether it is still current (`organisation_files`), any old entities redirected into it (from `old_entity`), and a `likely_cause` from the dataset's `lookup.csv`:
  - `redirect from another organisation's entity` — an organisation's lookup is only for an old entity that was redirected into this one
  - `file registered to an organisation with no lookup for this entity` — usually a source registered to the wrong organisation
  - `each organisation has a lookup for this entity`
- Takes around 15 minutes, most of it the `fact_resource` queries

**Output:** `entities_conflicting_organisations.csv`

**Run:** `python src/entities_conflicting_organisations.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### flag_endpoints_no_provison.py

Identifies active endpoints that don't correspond to any expected dataset provision.

**What it does:**

- Fetches endpoint, source, organisation, resource and provision tables from Datasette
- Joins endpoints through source/resource to determine the dataset each endpoint supplies
- Compares against the provision table to find endpoint/organisation/dataset combinations with no matching provision
- Splits the missing rows into PDF and non-PDF endpoint URLs, saving both

**Outputs:**

- `flag_endpoints_no_provision.csv` (all endpoints missing provision)
- `flag_endpoints_pdf_only.csv` (PDF-only subset)

**Run:** `python src/flag_endpoints_no_provison.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### flagged_failed_resources.py

Classifies recently failed resource conversions by likely cause and flags candidates for endpoint retirement.

**What it does:**

- Queries the most recent 1000 failed `converted_resource` rows (active resources only) from Datasette
- Joins in endpoint, source and collection metadata
- Classifies each failure by inspecting the endpoint URL and exception text: zipped files, document formats (pdf/doc/xls etc., including a live Content-Type check), auth/token errors, and WFS `ServiceException` errors
- Applies a small manual override list for known PDF endpoints
- Recommends retirement for anything classified as an active document link

**Output:** `flagged_failed_resources.csv`

**Run:** `python src/flagged_failed_resources.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### generate_odp_conformance_csv.py

Calculates field-level conformance scores for ODP cohort organisations against the dataset specification.

**What it does:**

- Downloads the digital-land specification (`specification.csv`) into `--specification-dir` if not already present locally
- Retrieves expected provisions for ODP cohorts, endpoint/resource field-mapping summaries, and issue counts from Datasette (paginated)
- Filters mapped/unmapped fields and issues down to only those fields defined in the specification for each dataset
- Computes, per organisation/dataset/endpoint/resource: fields supplied, fields matched, and error-free fields (as counts and percentages)
- Filters output rows to ODP Track 1-4 cohorts only

**Output:** `odp_conformance.csv`

**Run:** `python src/generate_odp_conformance_csv.py --output-dir <directory> --specification-dir <directory>` (or `python3` depending on your system setup)

---

### generate_odp_issues_csv.py

Generates a detailed issue-level CSV for ODP spatial and document datasets, joined against expected provisions.

**What it does:**

- Retrieves expected ODP provisions (organisation, cohort, cohort start date)
- Fetches `endpoint_dataset_issue_type_summary`, joined with endpoint status/exception details, paginated, across all ODP spatial and document datasets
- Inner-joins issues to provisions on organisation and cohort

**Output:** `odp_issue.csv`

**Run:** `python src/generate_odp_issues_csv.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### generate_odp_status_csv.py

Generates an ODP status CSV showing, per organisation and pipeline, whether an expected endpoint exists and its current status.

**What it does:**

- Retrieves expected ODP provisions and all endpoint reporting rows from `reporting_latest_endpoints` (paginated)
- For each provisioned organisation, checks every pipeline under the article-4-direction, conservation-area, listed-building and tree-preservation-order collections
- Emits one row per matching endpoint, or a `No endpoint added` row where none exists

**Output:** `odp_status.csv`

**Run:** `python src/generate_odp_status_csv.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### generate_plans_issues_csv.py

Generates a detailed issue-level CSV for Plans datasets, joining issue summaries with statutory provision data.

**What it does:**

- Retrieves all organisations with a statutory provision to provide plan datasets (where `specification = "local-plan"`)
- Fetches issue type summaries from `endpoint_dataset_issue_type_summary` for the five plan pipelines (paginated)
- Joins with `endpoint_dataset_summary` on both `endpoint` and `dataset` to retrieve endpoint status metadata
- Merges issues against provisions on `organisation`
- Outputs one row per organisation / pipeline / issue type / field combination

**Output:** `plan_issue.csv`

**Run:** `python src/generate_plans_issues_csv.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### generate_plans_status_csv.py

Generates a plan status CSV summarising endpoint presence against expected plan dataset provisions for the local-plan collection.

**What it does:**

- Retrieves all organisations with a statutory provision to provide plan datasets (where `specification = "local-plan"`)
- Fetches endpoint status from the `reporting_latest_endpoints` table (paginated)
- Checks five pipelines per organisation: `local-plan`, `minerals-plan`, `plan-timetable`, `supplementary-plan`, `waste-plan`
- Rows with no matching endpoint are marked as `No endpoint added`

**Output:** `plan_status.csv`

**Run:** `python src/generate_plans_status_csv.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### listed_building_end_date.py

Extracts listed building end dates associated with organisations.

**What it does:**

- Fetches listed-building and listed-building-outline datasets
- Merges them on the listed-building reference field to associate end dates with outlines
- Enriches with organisation names from the organisation dataset
- Outputs a CSV sorted by organisation name

**Output:** `listed-building-end-date.csv` with columns: `reference`, `end-date`, `organisation-entity`, `organisation`

**Run:** `python src/listed_building_end_date.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### logs_by_week.py

Summarises endpoint request status codes (200 vs failed) by week over the last 6 months.

**What it does:**

- Runs a SQL query against the `log` table in Datasette, grouping request counts by week and status (`200` vs `FAIL`)

**Output:** `logs_by_week.csv`

**Run:** `python src/logs_by_week.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### measure_odp_mandated_data_quality.py

Generates ODP and mandated dataset quality reporting outputs for provider and dataset coverage, as separate ODP and mandated CSV pairs.

**What it does:**

- Builds quality scores for each provider across ODP datasets and mandated datasets (statutory, or "encouraged" specifically for LPAs - computed live from `provision_rule` rather than hardcoded)
- Determines authoritative sourcing from each dataset's own entity-level `quality` signal (rather than a geospatial join)
- Combines authoritative status with issue severity into a 0-6 quality level (authoritative axis x rung axis), plus criteria pass/fail detail
- Produces an LPA-by-dataset quality summary table for ODP datasets (with `cohort`/`start_date` and a `ready_for_ODP_adoption` flag) and a separate one for mandated datasets (which have no cohort/provision concept)
- Produces a dataset quality criteria detail table by provider, again as separate ODP and mandated tables
- Writes all four reporting tables as CSV files

**Outputs:**

- `quality_ODP_dataset_scores_by_LPA.csv`
- `quality_mandated_dataset_scores_by_LPA.csv`
- `quality_ODP_dataset_quality_detail.csv`
- `quality_mandated_dataset_quality_detail.csv`

**Run:** `python src/measure_odp_mandated_data_quality.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### measure_single_source_data_quality.py

Generates a data quality detail report for "single source" datasets - everything that isn't ODP-scoped or mandated (see measure_odp_mandated_data_quality.py, which covers those with slightly different checks).

**What it does:**

- Determines single-source pipelines as everything in `provision_rule` that isn't ODP or mandated
- Scores each provider's data on the same 0-6 scale (authoritative axis x rung axis) as the ODP/mandated report
- Applies a staleness cap specific to single-source datasets: data older than 365 days can't score above "usable", since these datasets have no alternative source to cross-check freshness against
- Produces a dataset quality criteria detail table by provider
- Writes the detail table as a CSV file

**Output:** `quality_single_source_dataset_quality_detail.csv`

**Run:** `python src/measure_single_source_data_quality.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### monitoring_active_endpoints_ended_orgs.py

Flags active endpoints that belong to organisations which have since ended.

**What it does:**

- Fetches organisations with an `end_date` set (ended organisations)
- Fetches active endpoints (no `endpoint_end_date`) from `reporting_historic_endpoints`
- Merges the two on organisation code to find active endpoints still attached to ended organisations

**Output:** `ended_orgs_active_endpoints.csv`

**Run:** `python src/monitoring_active_endpoints_ended_orgs.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### monitoring_entities_ended_orgs.py

Flags entities that belong to organisations which have since ended, across all registered datasets.

**What it does:**

- Discovers all registered dataset slugs, then probes and downloads each dataset's `entity.csv` where available
- Fetches organisations with an `end_date` set (ended organisations)
- Merges entities against ended organisations on `organisation_entity`

**Output:** `entities_with_ended_orgs.csv`

**Run:** `python src/monitoring_entities_ended_orgs.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### operational_issues.py

Counts operational issues logged per day over the last 6 months.

**What it does:**

- Runs a SQL query against the `operational_issue` table in Datasette, grouping issue counts by entry date

**Output:** `operational_issues.csv`

**Run:** `python src/operational_issues.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### plan_timetable_event_date_history.py

Produces an event-date history for every local plan's plan-timetable entities (authoritative data only), so users can track slippage and confirm which plan events have held steady. The same history is written in two layouts so users can pick whichever suits them.

**What it does:**

- Fetches every `event-date` fact from the plan-timetable `fact`/`fact_resource` tables where `priority = 2` (data supplied by the organisation that owns the entity, i.e. authoritative)
- Includes every authoritative local plan event, including those with no event-date yet (often optional stages such as an examination pause): these get a single `no event-date` row in the long layout and blank `FIRST`/`REVISION` columns in the wide layout
- Excludes plan events owned by MHCLG (`government-organisation:D1342`), which pass the authoritative filter but aren't an authority's own timetable
- Works out each plan's `plan_type` by looking its reference (or name) up in the `local-plan`, `minerals-plan`, `waste-plan` and `supplementary-plan` datasets. A combined plan has more than one, separated by semicolons; where the timetable's plan isn't in any of them it's `local-plan (inferred)` if its reference says it's a local plan and doesn't mention minerals or waste, and otherwise `unknown`. This is usually a local plan whose timetable doesn't use the plan's reference
- Excludes anything that isn't a local plan: plans only in the minerals, waste or supplementary plan datasets, county councils (`E10` ONS codes), and a list of individually reviewed plans the datasets can't identify, including development plan documents (`EXCLUDED_PLANS`). Combined plans, core strategies and plans of inferred or unknown type are kept. The log warns when a listed plan no longer matches anything
- Adds each organisation's ONS code from the organisation table's `statistical_geography`. Joint planning groups have none of their own, so they get their members' codes separated by semicolons
- Looks up when each resource was collected from the digital-land `resource` table
- Orders each entity's values by `entry_date` (as the platform does when choosing an entity's current value), breaking ties by collection date then line in the file - publishers have changed an event-date without updating its entry-date, and `entry_date` is often publisher-supplied rather than the collection date
- Takes one event-date per entity per upload (where a file has two lines for the same entity, the one with the later entry-date, then the later line, as the platform would), and collapses consecutive uploads of an unchanged value, so only real changes count - a value that changes and then changes back is two changes
- **Long layout:** a `first recorded` row per entity plus one row per change, marked `moved later` or `moved earlier`, with `days_moved` giving the size of the move (positive for later, negative for earlier) and `notes` from the upload where that event-date first appeared - which is where publishers sometimes explain a move (e.g. "consultation end date extended by 2 weeks"). `status` is `changed` for every row of an entity whose event-date has ever changed, and `unchanged` otherwise, so the report can be filtered either way. Includes organisation, and the event's current `actual_date` on each of its rows, sorted by entity then entry date
- **Wide layout:** one row per entity - its `FIRST` event-date followed by `REVISION 1`, `REVISION 2`, ... for each change, with at least two `REVISION` columns and more added when an entity has been revised more often. Includes `organisation` and `organisation-name`, so joint plans published by more than one authority under the same reference can be told apart. Adds the current `entry-date`, `actual-date` and `notes` as the platform shows them - the latest non-blank value of each from any line of the organisation's data, since the platform doesn't clear a value when a later upload leaves it blank. Sorted by entity
- **Plan duration:** one row per organisation and plan with a `gateway-1-self-assessment` or `adopted` event, with the number of days to the currently predicted adoption date from when Gateway 1 actually happened and from when it was first predicted, and whether each is within 30 calendar months. Values are blank where the timetable doesn't have the dates, and the 30 month columns are also blank where adoption isn't after Gateway 1. "First predicted" is the earliest version collected. A joint plan has a row for each organisation that publishes it

**Outputs:**

- `plan_timetable_event_date_history_long.csv`
- `plan_timetable_event_date_history_wide.csv`
- `plan_timetable_plan_duration.csv`

**Run:** `python src/plan_timetable_event_date_history.py --output-dir <directory>` (or `python3` depending on your system setup)

---

### runaway_resources.py

Flags endpoints producing an unusually high number of resources, indicating a possible "runaway" pipeline producing excess snapshots.

**What it does:**

- Fetches active endpoints (no `endpoint_end_date`) from `reporting_historic_endpoints`
- Counts resources per endpoint, keeping only endpoints with more than one resource
- Flags endpoints that have: a new resource every day for the last 7 days, more than 20 new resources in the last 30 days, and/or a stale resource end date (over 30 days old)

**Output:** `runaway_resources.csv`

**Run:** `python src/runaway_resources.py --output-dir <directory>` (or `python3` depending on your system setup)

---

## Adding New Scripts

When creating a new reporting script, please add a brief description to this README in alphabetical order, following the format above. Include:

- What the script does
- What data it outputs
- How to run it
