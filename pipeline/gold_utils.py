from datetime import timedelta


import pandas as pd

import config as cfg
from utils import dates_between, utc_now, log

# Map Silver complaint flags to display labels without classifying text again.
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
    files = [p for day in dates_between(start, end)
             for p in lake.glob(f'{cfg.SILVER_PREFIX}/review_date={day}/review_hr=*/part-0.parquet')]
    return pd.concat([lake.read_parquet(p) for p in files], ignore_index=True) if files else pd.DataFrame()


def satisfaction(frame, groups):
    # Counts are additive; ratios can be computed from totals when a dashboard filter changes.
    result = (frame.groupby(groups, dropna=False, observed=True)
              .agg(review_count=('review_id', 'size'), positive_count=('voted_up', 'sum'),
                   average_playtime_hours=('playtime_at_review_hours', 'mean'))
              .reset_index())
    result['positive_count'] = result['positive_count'].astype('int64')
    result['negative_count'] = result['review_count'] - result['positive_count']
    result['positive_pct'] = 100 * result['positive_count'] / result['review_count']
    return result


def build_hourly(frame):
    # A UTC hour and game grain supports trends and comparison across competitors.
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
    for (day, game), all_reviews in frame.groupby(['review_date', 'game']):
        group = all_reviews.loc[all_reviews['is_english'] & all_reviews['voted_up'].eq(False)]
        for topic, column in COMPLAINTS.items():
            records.append((day, game, topic, int(group[column].sum()), len(group)))
    result = pd.DataFrame(records, columns=columns)
    result['mention_count'] = result['mention_count'].astype('int64')
    result['english_negative_count'] = result['english_negative_count'].astype('int64')
    result['mention_pct'] = 100 * result['mention_count'] / result['english_negative_count'].where(result['english_negative_count'] > 0)
    return result


def build_review_fact(frame):
    # Export review-level analytical features without raw text or Steam account identifiers.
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
    result['review_hour_ts'] = result['created_ts'].dt.floor('h')
    result['is_english_negative'] = result['is_english'] & result['voted_up'].eq(False)
    return result


def write_table(lake, name, frame):
    # Rebuild per-date Parquet files and expose a flat rolling-window CSV for BI tools.
    for day, part in frame.groupby('review_date'):
        path = f'{cfg.GOLD_PREFIX}/{name}/review_date={day}/part-0.parquet'
        lake.write_parquet(path, part.reset_index(drop=True))
    lake.write(f'{cfg.EXPORT_PREFIX}/{name}.csv', frame.to_csv(index=False).encode('utf-8'))
    log.info('Exported %s rows for %s', len(frame), name)


def rebuild(lake, now=None):
    # Gold has no watermark; rebuild a bounded window of three UTC calendar dates.
    now = now or utc_now()
    start = (now - timedelta(days=cfg.GOLD_LOOKBACK_DAYS - 1)).replace(hour=0, minute=0, second=0, microsecond=0)
    frame = read_recent(lake, start, now)
    if frame.empty:
        raise RuntimeError('No Silver reviews available in the Gold lookback window')
    # Fail instead of silently mixing complaint flags from incompatible Silver schemas.
    required = ['is_english'] + list(COMPLAINTS.values())
    if any(column not in frame.columns for column in required):
        raise RuntimeError('Silver schema is outdated; rebuild Silver first')
    if frame[required].isna().any().any():
        raise RuntimeError('Mixed or incomplete Silver feature schema')
    builders = [('hourly_summary', build_hourly), ('daily_summary', build_daily),
                ('playtime_summary', build_playtime), ('complaint_summary', build_complaints),
                ('review_fact', build_review_fact)]
    tables = [(name, builder(frame)) for name, builder in builders]
    for name, table in tables:
        write_table(lake, name, table)