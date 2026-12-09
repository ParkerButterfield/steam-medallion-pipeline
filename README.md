# Competitive Multiplayer Gaming Intelligence

DATA 5330/6330 starter project, based on the course's medallion architecture. This is a draft to review, test, and adapt as a group, not a completed deployment or evidence of a live run.

## Business case

A product strategy team at a multiplayer game publisher wants to benchmark competitors and prioritize investigation of customer complaints. Five configurable Steam apps: Counter-Strike 2, PUBG: Battlegrounds, Rainbow Six Siege, Apex Legends, Marvel Rivals.

1. Which games have the highest and lowest share of positive reviews, and how is that changing by hour?
2. Which games have lower recommendation rates among veteran reviewers (e.g., 100+ hours at review)?
3. Which potential issues are most frequently mentioned in English negative reviews, by game and date?

Reviewers are a self-selected sample, not all players. Keyword matches are signals for investigation, not proof of root causes. Counts of mentions may overlap. No user-level data should be published; only aggregated Gold outputs belong in the dashboard. Do not commit raw reviews or storage credentials.

## API verification FIRST

Official documentation: https://partner.steamgames.com/doc/webapi/IUserReviewsService

Current GET endpoint: `https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/`.

Requires `input_json`; anonymous requests are documented as allowed. Creation bounds are Unix seconds. Use Recent (1), all review types (0), all purchase types (1), all languages, cursor pagination. Steam excludes off-topic review activity by default; this project keeps that default. The code checks HTTP status, rejects unexpected response shapes and fails rather than silently committing a partial batch. A 500-page safety cap per game is a failure, not a truncation. Reduce the initial window or split an unusually long outage into smaller ranges if needed.

From repo root (Python 3.11+ recommended):

```bash
python -m venv .venv
# WSL/Linux/macOS:
source .venv/bin/activate
# Windows PowerShell instead: .venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python pipeline/check_api.py
python -m unittest discover -s tests -v
```

The API check fetches twelve complete two-hour UTC windows over 24 hours, prints a per-game count and nonempty window count, saves `api_volume_check.csv` and writes a redacted example record to `sample_review_redacted.json`. It needs no Azure account. Send actual counts, redacted sample, endpoint, watermark description, key requirement and three questions to the instructor for approval. Do not present synthetic unit tests as evidence of live update frequency. If the live request returns a different schema, investigate before deploying. The sample removes reviewer ID and text for sharing, so the raw API record contains additional fields.

## Storage and watermarks

| Layer | Path (container / prefix) | Partition | Write strategy |
|---|---|---|---|
| Bronze | `bronze/steam` | `load_date`, `load_hr` | Append JSONL; original review intact inside metadata envelope |
| Silver | `silver/reviews` | `review_date`, `review_hr` | Merge existing touched hour; keep latest review version |
| Gold | `gold/<table>` | `review_date` | Rebuild current UTC date and previous two dates; export CSV |
| Meta | `meta/*.json` | None | Overwrite after successful processing |

Bronze reads the previous successful source upper bound and queries from that timestamp minus 30 minutes through current UTC time minus 15 minutes. The first run looks back 24 hours. Lag and overlap mitigate anonymous caching (documented up to 10 minutes) and late visibility; they cannot guarantee coverage of reviews delayed more than the overlap/lag. When a 12:00 run fails, the 14:00 run still starts from the 10:00 run's successful bound minus overlap. Advance only after all five games finish and the raw batch is written, including a verified empty batch. A single shared watermark assumes all five games remain configured; changing game list requires explicit backfill or a separate lake. Creation-time querying does not systematically capture edits/deletions of older reviews, as permitted by the assignment. Overlap may capture recent revisions. Silver deduplicates by app and review ID, ordering by source update timestamp and ingestion timestamp. Silver's separate load-time watermark advances after all touched partitions are written. Bronze stores raw review plus app ID and load timestamp (needed to distinguish source games). No review text or reviewer IDs in Gold. Gold exports cover three UTC calendar dates, not a full rolling 72 hours; older Silver remains stored, but late arrivals older than that window won't refresh older Gold partitions automatically.

## Run locally before Azure

Use an explicit local lake to test actual JSONL/Parquet/CSV serialization (live API required):

```bash
# WSL/Linux/macOS, from repository root:
export LOCAL_LAKE_DIR="$PWD/local_lake"
cd pipeline
python bronze.py
python silver.py
python gold.py
```

For PowerShell use `$env:LOCAL_LAKE_DIR = "$PWD/local_lake"` instead, then the same Python commands. Inspect `local_lake` under the repository root. Run again after a few minutes and confirm the source watermark and Silver deduplication. The overlap intentionally returns some already-seen rows. The very first check may be larger than later batches. Local mode is only for development; do not submit it as Azure deployment evidence.

## Run against ADLS Gen2

Create one Standard LRS storage account with hierarchical namespace enabled and four containers `bronze`, `silver`, `gold`, `meta`. Copy `.env.example` to `pipeline/.env` and fill `STORAGE_ACCOUNT`, `STORAGE_KEY`. Leave `LOCAL_LAKE_DIR` blank and unset it in your terminal (`unset LOCAL_LAKE_DIR` in bash, `Remove-Item Env:LOCAL_LAKE_DIR` in PowerShell). Run the same scripts in order. Verify folders in the Azure portal. Confirm `.env` is ignored before pushing.

## Airflow: reuse the instructor's infrastructure

References:
- https://github.com/Shikhar-55/earthquake_medallion_pipeline
- https://github.com/Shikhar-55/airflow-dags

The starter has the same root requirements and `pipeline/bronze.py`, `silver.py`, `gold.py` entry points. The teacher's current `medallion_utils.py` clones `REPO_URL`, installs root requirements and exports `STORAGE_ACCOUNT` / `STORAGE_KEY` before invoking the layer. Use the teacher's three DAGs and shared helper as your starting point rather than rewriting Azure SDK logic. Change `REPO_URL` to your group's public repo; keep `REPO_SUBDIR = 'pipeline'`. Review the VM region, quota, size and managed identity permissions. Set Airflow Variables `AZURE_SUBSCRIPTION_ID`, `STORAGE_ACCOUNT`, `STORAGE_SECRET_KEY`, `ALERT_EMAIL`; set `smtp_default` per the course instructions. Never commit values or include them in logs/screenshots.

Confirm Bronze's schedule `0 */2 * * *`, Silver/Gold trigger-only, two retries with five-minute delay, `catchup=False`, `max_active_runs=1`, final failure email, and cleanup with `all_done`. The next DAG must depend on both successful run and cleanup. The reference shares a VM name across layers; avoid overlapping chains/manual triggers and address potential cross-DAG resource collisions if a run can last beyond two hours. Per-DAG max_active_runs alone is not a cross-DAG lock. Check VM, disk, NIC and public IP costs and cleanup after grading. Do not create paid services. This starter does not contain the DAG repo or deploy anything; the infrastructure teammate owns that adaptation and testing.

## Gold dashboard tables

All tables have `review_date` and `game`; CSVs are in `gold/tableau/` (the same paths can be used with Power BI). Import these files only, not Silver or Bronze.

- `hourly_summary`: UTC hour, game, review_count, positive_count, negative_count, positive_pct, average_playtime_hours. Line chart: recommendation rate over time, colored by game.
- `daily_summary`: date/game counts and rates. KPI card: total review count; bar: recommendation rate by game.
- `playtime_summary`: date/game/playtime group. Compare recommendation rate across experience groups.
- `complaint_summary`: date/game/topic, mention_count, english_negative_count, mention_pct. Bar: topic mentions by game. A review can appear in multiple topics, so shares need not sum to 100%. Unclassified = no matching keyword; unknown playtime stays unknown.

For a Power BI rate across multiple hours/dates, use `DIVIDE(SUM(table[positive_count]), SUM(table[review_count]))` formatted as percentage, rather than averaging the per-row percentages. Keep the complaint denominator at one value per day/game when comparing topics; do not sum it across topics. Use game/date slicers (shared dimension tables if using multiple visuals with different tables). For a quick submission, a dashboard built from the Gold CSV downloads is fine if accepted by instructor; refresh before recording.

## Group handoff

- API/Bronze lead: confirm live endpoint, approval, raw schema, watermarks.
- Silver lead: verify types, partitions, duplicate and missing-value behavior.
- Infrastructure lead: adapt both repos, Azure/SMTP, scheduled and manual runs, evidence.
- Gold/dashboard lead: validate aggregations and visuals, write-up and recording coordination.

Every member needs genuine commits in the pipeline repository (tests/docs included). Review all helper functions and rewrite comments in your own words as explicitly required by the instructor. Test the failure email with the instructor's method and restore configuration. Start the 48-hour unattended run early; capture three consecutive successful chains, partition folders and failure email. A simulated test is not a substitute for the real demo.
