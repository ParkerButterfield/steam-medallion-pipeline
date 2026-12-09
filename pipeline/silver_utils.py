import json
import pandas as pd

import config as cfg
from utils import dates_between, parse_ts, utc_now, log, write_watermark


# Explicit columns keep Parquet schema stable even when optional fields are missing.
NUMERIC = {
    'votes_up': 'votes_up', 'votes_funny': 'votes_funny',
    'weighted_vote_score': 'weighted_vote_score', 'comment_count': 'comment_count',
    'author.num_reviews': 'author_review_count',
    'author.playtime_forever': 'lifetime_minutes',
    'author.playtime_at_review': 'playtime_at_review_minutes',
    'author.playtime_last_two_weeks': 'recent_playtime_minutes',
}
BOOLEAN = ['voted_up', 'steam_purchase', 'received_for_free', 'written_during_early_access',
           'refunded', 'primarily_steam_deck']


def read_new_rows(lake, previous, cutoff):
    # Scan only Bronze load-date partitions that might contain new rows.
    if previous is None:
        files = lake.glob(f'{cfg.BRONZE_PREFIX}/load_date=*/load_hr=*/*.jsonl')
    else:
        files = [p for day in dates_between(previous, cutoff)
                 for p in lake.glob(f'{cfg.BRONZE_PREFIX}/load_date={day}/load_hr=*/*.jsonl')]
    rows = []
    for path in files:
        for line in lake.read(path).decode('utf-8').splitlines():
            row = json.loads(line)
            loaded = parse_ts(row['load_ts'])
            if (previous is None or loaded > previous) and loaded <= cutoff:
                rows.append(row)
    log.info('Read %s new Bronze rows', len(rows))
    return rows


def clean_reviews(rows):
    # Flatten each raw review and select stable, typed fields without retaining reviewer IDs.
    raw = pd.json_normalize([row['raw_review'] for row in rows])
    out = pd.DataFrame(index=raw.index)
    out['app_id'] = pd.Series([row['app_id'] for row in rows], dtype='int64')
    out['game'] = out['app_id'].map(cfg.GAMES).astype('string')
    out['review_id'] = raw['recommendationid'].astype('string')
    out['load_ts'] = pd.to_datetime([row['load_ts'] for row in rows], utc=True)
    for source, target in [('timestamp_created', 'created_ts'), ('timestamp_updated', 'updated_ts'),
                           ('author.last_played', 'last_played_ts')]:
        values = pd.to_numeric(raw.get(source, pd.Series(index=raw.index, dtype='float64')), errors='coerce')
        out[target] = pd.to_datetime(values.where(values > 0), unit='s', utc=True)
    out['updated_ts'] = out['updated_ts'].fillna(out['created_ts'])
    for field in ('language', 'review'):
        out[field] = raw.get(field, pd.Series(index=raw.index, dtype='string')).astype('string')
    for source, target in NUMERIC.items():
        values = pd.to_numeric(raw.get(source, pd.Series(index=raw.index, dtype='float64')), errors='coerce')
        out[target] = values.where(values >= 0).astype('Float64')
    for field in BOOLEAN:
        out[field] = raw.get(field, pd.Series(index=raw.index, dtype='boolean')).astype('boolean')
    # Invalid required fields should fail rather than quietly discard records and commit the watermark.
    required = ['review_id', 'created_ts', 'voted_up', 'game']
    if out[required].isna().any().any():
        raise ValueError('Missing or invalid required review fields')
    out['playtime_at_review_hours'] = (out['playtime_at_review_minutes'] / 60).astype('Float64')
    out['playtime_group'] = pd.cut(out['playtime_at_review_hours'].astype('float64'),
                                   bins=[0, 10, 50, 100, 500, float('inf')], right=False,
                                   labels=['0–<10h', '10–<50h', '50–<100h', '100–<500h', '500h+'])
    out['playtime_group'] = out['playtime_group'].astype('string').fillna('Unknown')
    out['review_date'] = out['created_ts'].dt.strftime('%Y-%m-%d')
    out['review_hr'] = out['created_ts'].dt.strftime('%H')
    return out


def dedupe(frame):
    # Latest source edit wins; ingestion time breaks ties for newer engagement snapshots.
    return (frame.sort_values(['updated_ts', 'load_ts'], kind='stable')
            .drop_duplicates(['app_id', 'review_id'], keep='last').reset_index(drop=True))


def merge_partitions(lake, frame):
    # Merge only touched review-hour partitions, keeping other partitions unchanged.
    for (day, hour), incoming in frame.groupby(['review_date', 'review_hr']):
        path = f'{cfg.SILVER_PREFIX}/review_date={day}/review_hr={hour}/part-0.parquet'
        if lake.exists(path):
            incoming = pd.concat([lake.read_parquet(path), incoming], ignore_index=True)
        merged = dedupe(incoming)
        lake.write_parquet(path, merged)
        log.info('Wrote %s clean rows to %s', len(merged), path)


def process(lake, previous, cutoff=None):
    # Commit only after every affected Parquet partition has been successfully written.
    cutoff = cutoff or utc_now()
    rows = read_new_rows(lake, previous, cutoff)
    if rows:
        merge_partitions(lake, clean_reviews(rows))
        # Use the latest actually processed load timestamp rather than wall time.
        write_watermark(lake, cfg.SILVER_WATERMARK, max(parse_ts(r['load_ts']) for r in rows))
    return len(rows)
