# Steam Review Data Pipeline and Analytics

DATA 5330/6330 Final Project | Fall 2026 | Utah State University

## Project Overview

This project will use an automated medallion data pipeline on Azure to collect and analyze Steam reviews for popular video games every two hours.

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
| Dota 2 | 570 |
| Apex Legends | 1172470 |
| Rainbow Six Siege | 359550 |
| Marvel Rivals | 2767030 |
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
- Ingestion frequency: Every two hours

The pipeline will use a creation-time watermark and historical date-range queries to recover reviews from missed runs. Changes to older reviews will not necessarily be captured.

## Architecture

Steam API → Bronze → Silver → Gold → Power BI

### Bronze

- Collect reviews from the Steam API.
- Use a watermark to recover data from missed runs.
- Store raw JSONL files.
- Partition by load date and hour.

### Silver

- Flatten and clean the raw JSON data.
- Standardize data types and timestamps.
- Remove duplicate reviews.
- Convert playtime into hours.
- Group players by experience level.
- Categorize potential complaints using keyword matching.
- Store Parquet files partitioned by review date and hour.

### Gold

- Calculate customer satisfaction metrics.
- Compare review trends across games.
- Summarize customer complaints.
- Compare satisfaction by player experience.
- Export aggregated Parquet and CSV files for the dashboard.
- Rebuild the most recent three UTC calendar dates.

### Orchestration

Apache Airflow will schedule Bronze every two hours and trigger Silver and Gold after successful execution. Each layer will run on an ephemeral Azure VM with automatic retries, cleanup, and failure notifications.

## Technology Stack

- Python
- pandas
- Azure Data Lake Storage Gen2
- Azure Virtual Machines
- Apache Airflow
- JSONL
- Apache Parquet
- Power BI
- GitHub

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
│   ├── gold_utils.py
│   └── check_api.py
├── tests/
│   └── test_pipeline.py
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

## Setup

Clone the repository and install the required Python dependencies.

```bash
git clone https://github.com/ParkerButterfield/steam-medallion-pipeline.git
cd steam-medallion-pipeline
python -m pip install -r requirements.txt
```

Azure credentials will be stored locally in `pipeline/.env` and will not be committed to GitHub.

## Project Status

This project is currently in development. The API, pipeline transformations, Azure integration, Airflow scheduling, and dashboard will be tested before final deployment.

## Limitations

Steam reviews represent players who choose to leave reviews, not necessarily the entire player base. Keyword-based complaint categories are intended to identify potential issues rather than definitively determine their causes.

## References

- Steam User Reviews API
- Course reference pipeline: https://github.com/Shikhar-55/earthquake_medallion_pipeline
- Course Airflow reference: https://github.com/Shikhar-55/airflow-dags
