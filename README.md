# AI Technology Radar

Which AI Python tools will see sustained growth in package downloads? We compare forecasts for 30 tools using download history, request mix, and signals from research and software development. PyPI downloads include automated requests, so they measure package demand rather than individual users.

[Live dashboard](https://6893.imfinethanku.me/) · [Presentation slides](Slides.pdf) · [Video walkthrough](https://youtu.be/NLIRGelosUo) · [Report (repository copy)](AI_Technology_Radar__Forecasting_Sustained_Adoption_of_AI_Python_Tools_from_Cross_Source_Signals.pdf)

## Forecast and findings

For each tool, we compare median weekly downloads over eight past weeks with the median over eight future weeks, leaving a one-week gap. The regression target is the difference between the two log1p medians. Mean absolute error (MAE) is measured on this log scale. The separate sustained-growth label requires at least six future weeks above 110% of the historical median.

We selected models using mature 2025 labels. The exploratory 2026 evaluation covers 990 tool-weeks. In the eight-model comparison, adding request mix (including Python versions, operating systems and installers) reduced CatBoost MAE from **0.112 to 0.104**. Its top-five precision for sustained growth was **77.6%**. Adding research and developer signals increased its MAE by 0.0032.

With five tools held out at a time, CatBoost achieved 0.109 MAE versus 0.116 for HistGB. Only seven tools had verified pre-2023 history. Including older history raised MAE to 0.106.

The **live forecast uses HistGB with request mix**. Check the issuance date on Radar before interpreting the rankings. Slides 6–10 document the experimental results. Reproducing Table V requires the November 15 study code, input snapshot and run configuration. The earlier study guide and checked-in baseline metrics alone do not reproduce that comparison.

## Deployment

- **c0** runs collection, DuckDB, the Spark master, driver and one worker, model jobs and snapshot publication.
- **c1** runs the second Spark worker. In the November 24 validation, the workers processed 42,690 daily rows. After excluding 60 rows outside the reference weeks, all 6,090 weekly rows matched the reference for downloads, observed GitHub events and releases.
- **c2** serves the public Streamlit dashboard behind Nginx. The scheduled publisher on c0 sends validated snapshots to c2. The dashboard retains the last verified release if an update fails.

The deployed pages are Radar, Tool explorer, Research evidence, Methods lab, Evaluation, Data spine and Monitoring. See the [deployed source and offline tests](deployed/README.md) for the production entry point and its required modules. The original standalone viewer remains available in [dashboard](dashboard/).

## Offline budget checks

Run from the repository root with Python 3. The tests use synthetic query receipts and require no cloud credentials. The standalone verifier checks completed CTE jobs for SELECT evidence. The earlier weekly builder in this checkout still uses its original conservative reservation sum.

```sh
python3 -m unittest discover -s pipeline -p 'tests_budget_evidence.py'
```

## November 2 baseline and collection notes

The registry maps **30 AI tools** to their PyPI distributions and GitHub repositories. Collection covers January 2023 through completed available dates in 2026. See the [tool registry](config/tools.study.json) for package names and repository mappings.

The validated snapshot published on **November 2, 2026 (New York time)** contains **42,060 tool-day rows**, **6,000 calendar tool-weeks**, and **5,480 mature download labels**. Its daily panel runs through November 2 UTC. The primary models use download history, release activity, and a package-age control; other sources have separate roles below.

The weekly panel aggregates the underlying records into one row per tool and week. The full collection also keeps source objects, artifact metadata and the richer daily download dimensions.

### Source overview

| Source | Data retained | Use and status |
| --- | --- | --- |
| **PyPI artifact requests** | Daily totals plus version, artifact, Python, OS, installer, country and reported CI dimensions | Rich history is validated: **368,159,148** daily dimension records across all **1,402 UTC dates** through November 2, 2026, matching the frozen download totals exactly. Requests are not users. |
| **PyPI releases** | Visible versions, earliest artifact uploads, filenames and digests | Primary release features; deleted history may be absent. |
| **Immutable PyPI metadata** | **3,079,014** distinct metadata records, including artifact identities, requirements, extras and environment markers | Full history retrieved, with **73,866,993** parsed declaration edges. Conflicting claims and malformed requirements retain quality flags. |
| **Direct GitHub releases** | **5,383** visible release objects across all 30 repositories, including tags, full notes, flags and embedded assets | Supplementary repository-wide publications; event dates use `published_at`, and correspondence to the selected PyPI package is unverified. |
| **Git history and contributors** | Commits, parent links, author/committer dates and stable pseudonymous contributor IDs | All 30 repositories collected; retrospective development features remain separate from primary models. |
| **Direct GitHub issues/PRs** | **528,085** native PRs and **140,565** true issues, with object records, event fields and pagination receipts | All 30 repositories retrieved. Independent API views and unavailable objects retain quality flags; deleted history and intermediate states remain unknown. |
| **Direct GitHub stars** | API calendar-week counts and daily bins for surviving stars | All 30 histories retrieved. Removed stars and uncertified UTC boundaries limit interpretation. |
| **arXiv first versions** | Metadata for **5,819 papers**, **6,924** tool–paper candidate pairs and review evidence | Version-specific retrieval is complete for the discovered set; relevance and discovery coverage still need review. |
| **deps.dev** | Dated current selected-version requirements and resolved graphs | **29/30 tools** have complete observations; LangChain's provider gap stays explicit. Current graphs are not historical snapshots. |
| **GH Archive** | Captured event-type counts and distinct actors | Capture diagnostics only; upstream gaps exclude these counts from primary models. |

Git timestamps do not establish first public availability, and these sources do not repair missing GH Archive events. The [full data guide](full_scope_data.md) describes raw evidence, coverage and source constraints.

### Storage and collection pipeline

Compressed raw responses and checksum manifests are retained on **c0**. DuckDB stores collection records and job metadata; analysis exports include weekly CSV/Parquet datasets. The repository contains code, configuration, guides, and compact validation results. Runtime databases and raw datasets stay on the server.

The main worker dispatches resumable jobs every **15 minutes**. It adds newer completed UTC dates and rechecks the recent seven days once per daily cycle. Completed historical windows are reused. Six additional bounded workers handle rich exports, source refreshes and data-spine materialization. Their dispatch and refresh schedules are listed in the [backfill guide](backfill_guide.md#full-project-source-workers).

New rich-download queries now prefer two **unbilled BigQuery sandbox projects**, with paid fallback disabled. Existing jobs keep their original project and job ID. The cumulative BigQuery budget remains **$80**, with a **15 GiB free-space guard**. Fetching newer data does **not** automatically retrain models or publish a new dashboard forecasting snapshot; those are separate validated steps. See the [backfill guide](backfill_guide.md) for limits and progress checks.

## Project guides

- [Full project data](full_scope_data.md), [backfill and budget](backfill_guide.md), and [initial collection pilot](data_collection.md).
- [Study results, source quality, and reproduction](study_guide.md).
- [GitHub rebuild and comparison](study/GitHub_Rebuild_and_Sensitivity.md).
