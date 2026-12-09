from datetime import timedelta


import pandas as pd

import config as cfg
from utils import dates_between, utc_now, log

# These are transparent keyword matches, not inferred causes or an NLP sentiment model.
COMPLAINTS = {
    'Cheating': r'\b(cheat\w*|hackers?|aimbots?|wallhacks?)\b',
    'Matchmaking': r'\b(matchmaking|smurfs?|smurfing|ranked|match making)\b',
    'Performance': r'\b(lag\w*|fps|stutter\w*|crash\w*|disconnect\w*|latency|optimization|optimisation)\b',
    'Monetization': r'\b(microtransactions?|pay[- ]to[- ]win|p2w|loot boxes|battle pass|overpriced)\b',
    'Bugs': r'\b(bugs?|glitch\w*|broken|buggy)\b',
    'Gameplay': r'\b(balance|unbalanced|gameplay|overpowered|nerf\w*|buff\w*)\b',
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
    # Count mentions only in English negative reviews; allow a review to mention multiple topics.
    columns = ['review_date', 'game', 'topic', 'mention_count', 'english_negative_count', 'mention_pct']
    records = []
    for (day, game), all_reviews in frame.groupby(['review_date', 'game']):
        group = all_reviews.loc[(all_reviews['language'] == 'english') & (~all_reviews['voted_up'])]
        text = group['review'].fillna('').astype('string')
        any_match = pd.Series(False, index=group.index)
        for topic, pattern in COMPLAINTS.items():
            matched = text.str.contains(pattern.replace('(', '(?:'), case=False, regex=True, na=False)
            any_match |= matched
            records.append((day, game, topic, int(matched.sum()), len(group)))
        records.append((day, game, 'Unclassified', int((~any_match).sum()), len(group)))
    result = pd.DataFrame(records, columns=columns[:-1])
    result['mention_count'] = result['mention_count'].astype('int64')
    result['english_negative_count'] = result['english_negative_count'].astype('int64')
    result['mention_pct'] = 100 * result['mention_count'] / result['english_negative_count'].where(result['english_negative_count'] > 0)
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
    for name, builder in [('hourly_summary', build_hourly), ('daily_summary', build_daily),
                          ('playtime_summary', build_playtime), ('complaint_summary', build_complaints)]:
        write_table(lake, name, builder(frame))
