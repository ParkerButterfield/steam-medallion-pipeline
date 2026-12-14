# Steam Review Data Pipeline and Analytics

DATA 5330/6330 Final Project | Fall 2026 | Utah State University

[Power BI workbook](dashboard/Dashboard%20-%20Data%20Pipeline.pbix) · [Dashboard screenshots](dashboard/screenshots/) · [Airflow DAGs](https://github.com/SaltyBrown/airflow-dags) · [Local setup](#setup)

## Project Overview

Every two hours, our pipeline collects Steam reviews for ten games, cleans them in Azure Data Lake Storage Gen2, and produces five tables for Power BI. A game studio can use the dashboard to compare recommendation rates, investigate complaints, and see how feedback varies with playtime.

## Business Questions

Our stakeholder is a product development or strategy team at a video game company.

1. Which games have the highest player satisfaction, and how does satisfaction change over time?
2. What are players complaining about the most, and which issues should developers prioritize investigating?
3. How does player satisfaction differ between newer and more experienced players?

## Games

| Game | Steam App ID |
|---|---:|
| Counter-Strike 2 | 730 |
| PUBG: Battlegrounds | 578080 |
| Apex Legends | 1172470 |
| Rainbow Six Siege | 359550 |
| Marvel Rivals | 2767030 |
| Overwatch | 2357570 |
| Grand Theft Auto V Enhanced | 3240220 |
| Rust | 252490 |
| Helldivers 2 | 553850 |
| NBA 2K27 | 4356430 |

## Data Source

The project uses the Steam User Reviews API, which provides review text, positive and negative recommendations, timestamps, player playtime, helpful votes, and other review information.

- API documentation: https://partner.steamgames.com/doc/webapi/IUserReviewsService
- API endpoint: https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/
- Authentication: No required API key
- Format: JSON
- Scheduled ingestion frequency: Every two hours
- Initial lookback: 24 hours
- Source delay: 15 minutes
- Ingestion overlap: 30 minutes

The pipeline uses a creation-time watermark and historical date-range queries to recover reviews from missed runs. The overlap provides additional protection against late-arriving records, while Silver removes duplicate reviews.

The source watermark advances only after Bronze successfully completes ingestion and storage. Changes to older reviews outside the ingestion window will not necessarily be captured.

## Architecture

| Layer | Output | Partition choice | Write behavior |
|---|---|---|---|
| Bronze | Raw Steam reviews in JSONL | Load date and hour let Silver locate new batches. | Append one file per nonempty run. |
| Silver | Clean reviews in Parquet | Review date and hour place late arrivals in the hour they were written. | Merge and deduplicate each affected partition before replacing it. |
| Gold | Five Parquet tables and five CSV exports | Review date keeps daily rebuilds small. | Rebuild the latest three UTC dates and replace the CSV exports. |

The fourth container, `meta`, holds the Bronze and Silver watermarks. Local runs use the same directory layout.

**Missed-run example.** If Bronze saved a 10:00 UTC watermark and the noon run failed, a run at 14:15 requests reviews from 09:30 through 14:00. The 30-minute overlap covers late arrivals, and the 15-minute delay gives Steam time to publish recent reviews. Silver removes duplicates from the overlap.

### Bronze

- Collect reviews for all ten games using API pagination.
- Retrieve positive and negative reviews across all available languages.
- Use historical date-range queries and a watermark to recover data from missed runs.
- Preserve raw review responses without cleaning or deduplication.
- Attach the Steam app ID and ingestion timestamp to each record.
- Append JSONL files partitioned by ingestion date and hour.
- Advance the source watermark only after successful ingestion.

Storage path:

```text
bronze/steam/load_date=YYYY-MM-DD/load_hr=HH/
```

Watermark:

```text
meta/steam_to_bronze.json
```

### Silver

Silver transforms raw Bronze records into a clean, typed, deduplicated dataset containing 44 columns.

- Flatten nested JSON data.
- Standardize data types and UTC timestamps.
- Validate required fields and handle missing optional fields.
- Remove duplicate reviews using the app ID and review ID.
- Retain the most recently updated version of each review.
- Convert player playtime from minutes to hours.
- Group players by experience and recent playing activity.
- Calculate review length and identify edited reviews.
- Retain purchase, refund, engagement, and Steam Deck indicators.
- Categorize potential complaints using contextual keyword matching.
- Remove Steam account identifiers from the analytical dataset.
- Overwrite only affected Parquet partitions.

Storage path:

```text
silver/reviews/review_date=YYYY-MM-DD/review_hr=HH/part-0.parquet
```

Watermark:

```text
meta/bronze_to_silver.json
```

The Silver watermark is based on Bronze ingestion timestamps and advances only after all affected partitions have been successfully written.

### Complaint Classification

Silver uses a rule-based, multi-label classifier to identify potential complaint topics in negative reviews labeled as English by Steam.

The classifier uses regular expressions, gaming terminology, abbreviations, spelling variations, contextual phrases, and exceptions to identify ten complaint categories.

| Category | Description |
|---|---|
| Cheating | Cheaters, hacks, exploits, and ineffective anti-cheat systems |
| Matchmaking | Unfair matches, ranking systems, queue restrictions, and skill differences |
| Performance | Crashes, lag, frame rate, optimization, and connectivity |
| Monetization | Microtransactions, pricing, paywalls, and pay-to-win mechanics |
| Bugs | Software defects, glitches, and broken functionality |
| Gameplay & Balance | Game mechanics, difficulty, character balance, and weapon balance |
| Community Toxicity | Harassment, griefing, disruptive teammates, and abusive behavior |
| Developer Decisions | Harmful updates, ignored feedback, and development priorities |
| Account & Access | Login failures, bans, verification, and access restrictions |
| Content & Progression | Repetitive content, excessive grinding, progression, and lack of content |
| Unclassified | Negative English reviews without a detected complaint topic |

A review can match multiple complaint categories. Unclassified reviews are eligible reviews that do not match any of the ten categories.

Positive reviews and non-English reviews remain available for satisfaction and engagement analysis but are excluded from complaint classification.

Pretrained NLP models were also explored during development. The rule-based approach was selected for its transparency, low computational requirements, and lack of additional model dependencies.

### Gold

Gold reads Silver and rebuilds the current UTC calendar date and the two preceding dates on each run.

Five dashboard-ready tables are generated:

| Table | Granularity | Purpose |
|---|---|---|
| hourly_summary | Game and hour | Analyze satisfaction trends over time |
| daily_summary | Game and date | Compare game-level satisfaction and review volume |
| playtime_summary | Game, date, and experience group | Compare satisfaction across player experience levels |
| complaint_summary | Game, date, and complaint topic | Identify frequently detected complaint themes |
| review_fact | Individual review | Support flexible filtering and detailed analysis |

The summary tables include relevant metrics such as review counts, positive recommendation percentages, average playtime, and complaint mention percentages.

The review fact table contains 39 analytical columns, excluding raw review text and Steam account identifiers.

Each table is stored as date-partitioned Parquet files and exported as a flat CSV for dashboard use.

Storage paths:

```text
gold/<table_name>/review_date=YYYY-MM-DD/part-0.parquet
gold/dashboard/<table_name>.csv
```

Gold does not use a watermark because it rebuilds a fixed three-day window.

### Orchestration

Airflow 3 runs in Docker on an Azure VM. The [Airflow repository](https://github.com/SaltyBrown/airflow-dags) contains the DAGs.

1. Airflow schedules `medallion_bronze` every two hours.
2. A successful Bronze run triggers `medallion_silver`.
3. A successful Silver run triggers `medallion_gold`.

Each layer uses a separate temporary Azure VM. Airflow removes it after the layer runs. Tasks retry twice at five-minute intervals. If the third attempt fails, Airflow emails the team. We confirmed delivery by intentionally failing a Bronze run.

The DAGs pass the Airflow variable `STORAGE_SECRET_KEY` to the temporary VM as `STORAGE_KEY`, the name the Python pipeline expects.

## Technology Stack

- Python
- pandas
- PyArrow
- Requests
- Azure Data Lake Storage Gen2
- Azure Virtual Machines
- Apache Airflow
- JSONL
- Apache Parquet
- CSV
- Power BI
- Git and GitHub

## Project Structure

```text
steam-medallion-pipeline/
├── pipeline/
│   ├── config.py
│   ├── utils.py
│   ├── bronze.py
│   ├── bronze_utils.py
│   ├── silver.py
│   ├── silver_utils.py
│   ├── gold.py
│   └── gold_utils.py
├── tests/
│   ├── test_pipeline.py
│   ├── test_pipeline_integration.py
│   ├── test_gold_layer.py
│   └── test_azure_integration.py
├── dashboard/
│   ├── Dashboard - Data Pipeline.pbix
│   └── screenshots/
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

## Setup

### Install Dependencies

Clone the repository and install the required Python dependencies.

```bash
git clone https://github.com/ParkerButterfield/steam-medallion-pipeline.git
cd steam-medallion-pipeline
python -m venv .venv
```

### Windows PowerShell

Use the virtual environment directly if PowerShell blocks activation. With Python 3.12 and `uv` installed, the following commands work from the repository root. Copy mode avoids OneDrive hardlink errors.

```powershell
uv pip install --python .\.venv\Scripts\python.exe --link-mode=copy -r requirements.txt
$env:LOCAL_LAKE_DIR = Join-Path $PWD "local_lake"
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

For subsequent Python commands in this shell, replace `python` with `.\.venv\Scripts\python.exe`. If you already installed dependencies above, continue with [Local Development](#local-development).

### Alternative setup with pip

Activate the virtual environment on Windows.

```powershell
.\.venv\Scripts\Activate.ps1
```

Or on Linux/macOS:

```bash
source .venv/bin/activate
```

Install the dependencies:

```bash
python -m pip install -r requirements.txt
```

### Local Development

The pipeline can run locally without Azure credentials.

On Windows PowerShell:

```powershell
$env:LOCAL_LAKE_DIR = Join-Path $PWD "local_lake"
```

On Linux/macOS:

```bash
export LOCAL_LAKE_DIR="$PWD/local_lake"
```

Run the pipeline layers in order:

```bash
python pipeline/bronze.py
python pipeline/silver.py
python pipeline/gold.py
```

Local data is excluded from GitHub through `.gitignore`.

### Azure Configuration

For Azure execution, copy `.env.example` to `pipeline/.env` or provide the required environment variables directly.

```text
STORAGE_ACCOUNT=
STORAGE_KEY=
LOCAL_LAKE_DIR=
```

Enable hierarchical namespace on the storage account and create four containers.

- bronze
- silver
- gold
- meta

Leave `LOCAL_LAKE_DIR` unset or blank for Azure execution.

Never commit actual storage credentials or environment files to GitHub.

## Power BI Dashboard

The dashboard reads the Gold CSV exports. To calculate the positive review share across games or dates, divide total positive reviews by total reviews. The sum of individual percentages on the overview page does not represent an overall rate.

| Page | Business question |
|------|-------------------|
| Satisfaction Overview | Which games have the highest satisfaction, and how does it change over time? |
| Complaint Themes | What are players complaining about the most? |
| Satisfaction by Player Experience | How does satisfaction differ between newer and more experienced players? |

### Open and refresh the dashboard

Open [Dashboard - Data Pipeline.pbix](dashboard/Dashboard%20-%20Data%20Pipeline.pbix) in Power BI Desktop on Windows. The saved report can be viewed without running the pipeline.

To refresh from local files, run the pipeline through Gold. In Power Query, check the source for each table and point it to the corresponding CSV in `local_lake/gold/dashboard/`. If the workbook uses a `LakePath` parameter, update it under **Manage Parameters**. Select **Close & Apply**, then **Refresh**. The CSVs cover the latest three UTC calendar dates. Airflow updates the Gold files independently of the workbook refresh.

### Screenshots

![Satisfaction Overview](dashboard/screenshots/Dashboard%20-%20Player%20Satisfaction%20Overview.png)
![Complaint Themes](dashboard/screenshots/Dashboard%20-%20Player%20Complaints.png)
![Satisfaction by Player Experience](dashboard/screenshots/Dashboard%20-%20Player%20Experience.png)

## Testing

Run the automated test suite from the repository root:

```bash
python -m unittest discover -s tests -v
```

The December 14, 2026 local run discovered 27 tests. All 21 pipeline and Gold tests and the dependency check passed. Five Azure storage checks were skipped. Those checks require Azure credentials and local mode turned off. They include a temporary write, read, and delete operation.

The four tests in `test_pipeline_integration.py` use simulated Steam responses and temporary local storage. They verify that Bronze preserves two files written in the same hour, Silver receives reviews from both windows after a missed run, updated reviews merge with existing Silver partitions, and duplicates count only once in Gold.

The suite covers these behaviors and related checks:

- API pagination and empty responses
- Watermark recovery after missed runs
- Failure handling and watermark preservation
- Silver transformations and deduplication
- Missing optional fields
- Player engagement and experience features
- Complaint classification
- Gold aggregations and fact table generation
- Rolling-window processing
- Repeated execution
- Local JSONL and Parquet integration

### Historical Data Validation

A seven-day historical backfill was performed locally to validate the pipeline and expand the complaint dictionary.

| Metric | Result |
|---|---:|
| Historical period | December 2–9, 2026 |
| Games | 10 |
| Unique reviews | 22,602 |
| Duplicate reviews | 0 |
| Silver columns | 44 |
| Negative English reviews | 2,341 |
| Reviews with detected complaint topics | 992 |
| Unclassified negative English reviews | 1,349 |
| Detected complaint mentions | 1,490 |
| Gold tables | 5 |
| Gold fact table columns | 39 |
| Tests passed during the original backfill | 17/17 |

The historical backfill was used for local development and validation. It is not included in the GitHub repository and does not change the production pipeline's default 24-hour initial lookback.

## Project Status

- [x] API selection and validation
- [x] Bronze ingestion
- [x] Silver cleaning and transformations
- [x] Silver feature engineering
- [x] Complaint classification
- [x] Gold aggregations and exports
- [x] Automated pipeline testing
- [x] Local historical data validation
- [x] Azure storage and VM deployment
- [x] Airflow scheduling and three successful end-to-end runs
- [x] Failure email delivered after the final retry
- [x] Power BI dashboard

## Limitations

- Steam reviews represent players who choose to leave reviews, not necessarily the entire player base.
- Positive recommendation percentages are used as a proxy for player satisfaction.
- The creation-time watermark does not systematically capture edits to older reviews.
- API-reported review counts may differ from retrieved counts.
- Complaint classification is limited to negative reviews identified as English by Steam.
- Keyword matching may miss implicit complaints, sarcasm, unusual terminology, or misspellings.
- A detected keyword does not always indicate an actual complaint.
- Complaint categories can overlap, so complaint percentages do not necessarily sum to 100%.
- Unclassified reviews may contain complaints that the classifier does not recognize.
- Historical development results do not establish classification accuracy on future reviews.
- Gold CSV exports contain only the latest three UTC calendar dates.
- Refresh the Power BI Desktop workbook manually to load updated Gold data.
- Complaint percentages use negative English reviews as the denominator.

## Contributors

| Team member | Contributions |
|---|---|
| Parker | Repository setup, Steam ingestion, Bronze and Silver processing, shared utilities, and integration |
| Skyler | Azure infrastructure, Airflow DAGs, VM cleanup, and failure notifications |
| Jared | Gold tables, dashboard exports, and the Power BI report |
| Lindsey | Pipeline code review and comments, four integration tests, local test verification, and project documentation |

## References

- Project Airflow DAGs – https://github.com/SaltyBrown/airflow-dags
- Steam User Reviews API: https://partner.steamgames.com/doc/webapi/IUserReviewsService
- Course reference pipeline: https://github.com/Shikhar-55/earthquake_medallion_pipeline
- Course Airflow reference: https://github.com/Shikhar-55/airflow-dags
