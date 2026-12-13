# Standard library: timedelta is used to compute the start of the lookback window.
from datetime import timedelta

# Third-party: pandas handles all the DataFrame reading, grouping, and aggregation.
import pandas as pd

# Project config: holds path prefixes (SILVER_PREFIX, GOLD_PREFIX, EXPORT_PREFIX)
# and GOLD_LOOKBACK_DAYS.
import config as cfg

# Project helpers:
#   dates_between - yields each calendar date between two datetimes
#   utc_now       - current time in UTC (kept in one place so it can be overridden)
#   log           - shared logger
from utils import dates_between, utc_now, log

# Map Silver complaint flags to display labels without classifying text again.
# Key = label shown on the dashboard, value = boolean column already computed in Silver.
COMPLAINTS = {
    'Cheating': 'is_cheating_complaint',
    'Matchmaking': 'is_matchmaking_complaint',
    'Performance': 'is_performance_complaint',
    'Monetization': 'is_monetization_complaint',
    'Bugs': 'is_bug_complaint',
    'Gameplay & Balance': 'is_gameplay_complaint',
    'Community Toxicity': 'is_community_complaint',
    'Developer Decisions': 'is_developer_complaint',
    'Account & Access': 'is_account_access_complaint',
    'Content & Progression': 'is_content_progression_complaint',
    'Unclassified': 'is_unclassified_complaint'
}


def read_recent(lake, start, end):
    # Read only the selected Silver date partitions and avoid recursive dataset inference.
    # For each day in the window, find every hourly partition file under that date.
    files = [p for day in dates_between(start, end)
             for p in lake.glob(f'{cfg.SILVER_PREFIX}/review_date={day}/review_hr=*/part-0.parquet')]
    # Combine all partitions into one DataFrame; return an empty one if nothing was found
    # so the caller can decide how to handle missing data.
    return pd.concat([lake.read_parquet(p) for p in files], ignore_index=True) if files else pd.DataFrame()


def satisfaction(frame, groups):
    # Shared aggregation used by the hourly, daily, and playtime tables.
    # Counts are additive; ratios can be computed from totals when a dashboard filter changes.
    result = (frame.groupby(groups, dropna=False, observed=True)
              .agg(review_count=('review_id', 'size'), positive_count=('voted_up', 'sum'),
                   average_playtime_hours=('playtime_at_review_hours', 'mean'))
              .reset_index())
    # Summing a boolean column can yield a non-integer type, so force int64.
    result['positive_count'] = result['positive_count'].astype('int64')
    # Derived metrics: negatives are whatever is not positive, then the positive share (%).
    result['negative_count'] = result['review_count'] - result['positive_count']
    result['positive_pct'] = 100 * result['positive_count'] / result['review_count']
    return result


def build_hourly(frame):
    # A UTC hour and game grain supports trends and comparison across competitors.
    # Truncate each review timestamp to the start of its hour before grouping.
    data = frame.assign(review_hour_ts=frame['created_ts'].dt.floor('h'))
    return satisfaction(data, ['review_date', 'review_hour_ts', 'game'])


def build_daily(frame):
    # One row per game and day supports benchmark KPIs and comparisons.
    return satisfaction(frame, ['review_date', 'game'])


def build_playtime(frame):
    # Segment by experience at the moment of the review, not current lifetime playtime.
    return satisfaction(frame, ['review_date', 'game', 'playtime_group'])


def build_complaints(frame):
    # Aggregate existing Silver flags over the eligible negative English reviews.
    columns = ['review_date', 'game', 'topic', 'mention_count', 'english_negative_count']
    records = []
    # Process each game/day separately.
    for (day, game), all_reviews in frame.groupby(['review_date', 'game']):
        # Only English, negative reviews are eligible for complaint analysis.
        group = all_reviews.loc[all_reviews['is_english'] & all_reviews['voted_up'].eq(False)]
        # One output row per complaint topic: how many eligible reviews flagged it,
        # alongside the total eligible reviews (the denominator).
        for topic, column in COMPLAINTS.items():
            records.append((day, game, topic, int(group[column].sum()), len(group)))
    result = pd.DataFrame(records, columns=columns)
    result['mention_count'] = result['mention_count'].astype('int64')
    result['english_negative_count'] = result['english_negative_count'].astype('int64')
    # Share of eligible reviews mentioning the topic; .where() turns a zero denominator
    # into NaN so we never divide by zero.
    result['mention_pct'] = 100 * result['mention_count'] / result['english_negative_count'].where(result['english_negative_count'] > 0)
    return result


def build_review_fact(frame):
    # Export review-level analytical features without raw text or Steam account identifiers.
    # Explicit column whitelist keeps sensitive/raw fields out of Gold.
    columns = [
        'app_id', 'game', 'review_id', 'review_date', 'review_hr', 'created_ts',
        'language', 'voted_up', 'votes_up', 'votes_funny', 'weighted_vote_score',
        'comment_count', 'author_review_count', 'playtime_at_review_hours',
        'playtime_group', 'recent_playtime_hours', 'recent_playtime_group',
        'lifetime_hours', 'review_word_count', 'is_english', 'is_edited',
        'steam_purchase', 'received_for_free', 'written_during_early_access',
        'refunded', 'primarily_steam_deck'
    ] + list(COMPLAINTS.values())
    result = frame[columns].copy()
    # Convenience columns so the dashboard can filter without recomputing them.
    result['review_hour_ts'] = result['created_ts'].dt.floor('h')
    result['is_english_negative'] = result['is_english'] & result['voted_up'].eq(False)
    return result


def write_table(lake, name, frame):
    # Rebuild per-date Parquet files and expose a flat rolling-window CSV for BI tools.
    # One Parquet file per review_date partition, overwriting any previous version.
    for day, part in frame.groupby('review_date'):
        path = f'{cfg.GOLD_PREFIX}/{name}/review_date={day}/part-0.parquet'
        lake.write_parquet(path, part.reset_index(drop=True))
    # Single CSV containing the whole window, for tools that can't read partitioned Parquet.
    lake.write(f'{cfg.EXPORT_PREFIX}/{name}.csv', frame.to_csv(index=False).encode('utf-8'))
    log.info('Exported %s rows for %s', len(frame), name)


def rebuild(lake, now=None):
    # Entry point: regenerate all Gold tables from Silver.
    # Gold has no watermark; rebuild a bounded window of three UTC calendar dates.
    # `now` can be passed in for testing or backfills; otherwise use the current UTC time.
    now = now or utc_now()
    # Window starts at midnight UTC, (lookback - 1) days before today, so it includes today.
    start = (now - timedelta(days=cfg.GOLD_LOOKBACK_DAYS - 1)).replace(hour=0, minute=0, second=0, microsecond=0)
    frame = read_recent(lake, start, now)
    # Nothing to build from: fail loudly rather than writing empty Gold tables.
    if frame.empty:
        raise RuntimeError('No Silver reviews available in the Gold lookback window')
    # Fail instead of silently mixing complaint flags from incompatible Silver schemas.
    required = ['is_english'] + list(COMPLAINTS.values())
    # Missing columns mean Silver was built with an older schema.
    if any(column not in frame.columns for column in required):
        raise RuntimeError('Silver schema is outdated; rebuild Silver first')
    # Nulls in the flags mean some partitions predate the current feature set.
    if frame[required].isna().any().any():
        raise RuntimeError('Mixed or incomplete Silver feature schema')
    # (table name, builder function) pairs; each builder turns the Silver frame into one Gold table.
    builders = [('hourly_summary', build_hourly), ('daily_summary', build_daily),
                ('playtime_summary', build_playtime), ('complaint_summary', build_complaints),
                ('review_fact', build_review_fact)]
    # Build every table first, then write, so a failure in any builder
    # doesn't leave Gold half-updated.
    tables = [(name, builder(frame)) for name, builder in builders]
    for name, table in tables:
        write_table(lake, name, table)
