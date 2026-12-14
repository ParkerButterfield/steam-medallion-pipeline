# Steam Review Data Pipeline and Analytics

DATA 5330/6330 Final Project | Fall 2026 | Utah State University

## Project Overview

This project uses a medallion data pipeline to collect, process, and analyze Steam reviews for ten popular video games. The pipeline is designed to run every two hours using Apache Airflow and Microsoft Azure.

The goal is to help video game companies understand player satisfaction, compare competing games, identify common customer complaints, and determine which areas of their games could be improved.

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

```text
Steam User Reviews API
         |
         v
       Bronze
      Raw JSONL
         |
         v
       Silver
   Cleaned Parquet
         |
         v
        Gold
   Parquet and CSV
         |
         v
      Power BI
```

The pipeline supports both local file storage for development and Azure Data Lake Storage Gen2 for deployment.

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

The planned Apache Airflow orchestration consists of three DAGs:

1. Bronze runs every two hours.
2. Silver runs after successful Bronze execution.
3. Gold runs after successful Silver execution.

Each layer will execute on an ephemeral Azure virtual machine with automatic retries, resource cleanup, and failure notifications.

Azure deployment and Airflow integration are pending.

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
│   └── test_gold_layer.py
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

Activate the virtual environment on Windows:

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

The Azure storage account must contain four containers:

- bronze
- silver
- gold
- meta

Leave `LOCAL_LAKE_DIR` unset or blank for Azure execution.

Never commit actual storage credentials or environment files to GitHub.

## Power BI Dashboard

The dashboard reads the Gold CSV exports and answers the three business questions.

| Page | Business question |
|------|-------------------|
| Satisfaction Overview | Which games have the highest satisfaction, and how does it change over time? |
| Complaint Themes | What are players complaining about the most? |
| Satisfaction by Player Experience | How does satisfaction differ between newer and more experienced players? |

### Requirements

- Power BI Desktop (free, Windows only)
- The pipeline run locally through Gold, so that `local_lake/gold/dashboard/` contains the five CSV files

### Setup

1. Open `dashboard/steam_dashboard.pbix` in Power BI Desktop.
2. Go to Home → Transform data → Manage Parameters.
3. Set `LakePath` to the full path of your `local_lake\gold\dashboard` folder, with no trailing backslash. For example:
   `C:\Users\YourName\steam-medallion-pipeline\local_lake\gold\dashboard`
4. Click Close & Apply, then Home → Refresh.
5. If prompted about privacy levels, choose Ignore privacy levels.

The dashboard only shows the three most recent UTC dates, because Gold CSV exports contain only that window. It must be refreshed manually after each pipeline run until Azure and scheduled refresh are in place.

### Screenshots

![Satisfaction Overview](dashboard/screenshots/page1.png)
![Complaint Themes](dashboard/screenshots/page2.png)
![Satisfaction by Player Experience](dashboard/screenshots/page3.png)

## Testing

Run the automated test suite from the repository root:

```bash
python -m unittest discover -s tests -v
```

The current pipeline passes all 17 automated tests, covering:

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
| Automated tests passed | 17/17 |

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
- [ ] Azure infrastructure and deployment
- [ ] Airflow orchestration
- [ ] Failure notification and cloud recovery testing
- [X] Power BI dashboard
- [ ] Continuous scheduled pipeline execution
- [ ] Final documentation and demonstration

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
- Dashboard reads local CSVs, requires Windows, needs manual refresh, and shows only the three-day window.
- Complaint percentages use negative English reviews as the denominator.

## References

- Steam User Reviews API: https://partner.steamgames.com/doc/webapi/IUserReviewsService
- Course reference pipeline: https://github.com/Shikhar-55/earthquake_medallion_pipeline
- Course Airflow reference: https://github.com/Shikhar-55/airflow-dags
