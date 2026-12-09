import json
import pandas as pd
import config as cfg
from utils import dates_between, parse_ts, utc_now, log, write_watermark

# Keep column names and types consistent across ingestion runs.
NUMERIC = {
    'votes_up': 'votes_up',
    'votes_funny': 'votes_funny',
    'weighted_vote_score': 'weighted_vote_score',
    'comment_count': 'comment_count',
    'author.num_reviews': 'author_review_count',
    'author.playtime_forever': 'lifetime_minutes',
    'author.playtime_at_review': 'playtime_at_review_minutes',
    'author.playtime_last_two_weeks': 'recent_playtime_minutes'
}

BOOLEAN = [
    'voted_up',
    'steam_purchase',
    'received_for_free',
    'written_during_early_access',
    'refunded',
    'primarily_steam_deck'
]

COMPLAINTS = {
    'is_cheating_complaint':
        r'\b(?:cheat\w*|hackers?|aimbots?|wallhacks?)\b',

    'is_matchmaking_complaint':
        r'\b(?:matchmaking|smurfs?|smurfing|ranked|match making)\b',

    'is_performance_complaint':
        r'\b(?:lag\w*|fps|stutter\w*|crash\w*|disconnect\w*|latency|optimization|optimisation)\b',

    'is_monetization_complaint':
        r'\b(?:microtransactions?|pay[- ]to[- ]win|p2w|loot boxes|battle pass|overpriced)\b',

    'is_bug_complaint':
        r'\b(?:bugs?|glitch\w*|broken|buggy)\b',

    'is_gameplay_complaint':
        r'\b(?:balance|unbalanced|gameplay|overpowered|nerf\w*|buff\w*)\b'
}


def read_new_rows(lake, previous, cutoff):
    # Read Bronze partitions containing records newer than the watermark.
    if previous is None:
        files = lake.glob(
            f'{cfg.BRONZE_PREFIX}/load_date=*/load_hr=*/*.jsonl'
        )
    else:
        files = [
            p for day in dates_between(previous, cutoff)
            for p in lake.glob(
                f'{cfg.BRONZE_PREFIX}/load_date={day}/load_hr=*/*.jsonl'
            )
        ]

    rows = []

    for path in files:
        for line in lake.read(path).decode('utf-8').splitlines():
            row = json.loads(line)
            loaded = parse_ts(row['load_ts'])

            if (previous is None or loaded > previous) and loaded <= cutoff:
                rows.append(row)

    log.info('Read %s new Bronze rows', len(rows))
    return rows


def add_review_features(frame):
    # Create review and player features for more flexible business analysis.
    frame['review_word_count'] = (
        frame['review'].str.split().str.len().astype('Int64')
    )

    frame['is_english'] = (
        frame['language'].eq('english').fillna(False)
    )

    frame['is_edited'] = (
        frame['updated_ts'] > frame['created_ts']
    )

    frame['recent_playtime_hours'] = (
        frame['recent_playtime_minutes'] / 60
    ).astype('Float64')

    frame['lifetime_hours'] = (
        frame['lifetime_minutes'] / 60
    ).astype('Float64')

    hours = frame['recent_playtime_hours']

    groups = pd.cut(
        hours.astype('float64'),
        bins=[0, 5, 20, 50, float('inf')],
        right=False,
        labels=['>0–<5h', '5–<20h', '20–<50h', '50h+']
    ).astype('string')

    frame['recent_playtime_group'] = (
        groups.mask(hours.eq(0).fillna(False), '0h')
        .fillna('Unknown')
    )

    return frame


def add_complaint_features(frame):
    # Identify complaint topics at the review level for dashboard filtering.
    eligible = (
        frame['is_english'] & frame['voted_up'].eq(False)
    ).fillna(False)

    text = frame['review'].fillna('').astype('string')
    any_match = pd.Series(False, index=frame.index)

    for column, pattern in COMPLAINTS.items():
        matched = text.str.contains(
            pattern,
            case=False,
            regex=True,
            na=False
        )

        frame[column] = eligible & matched
        any_match |= frame[column]

    frame['is_unclassified_complaint'] = eligible & (~any_match)

    return frame


def clean_reviews(rows):
    # Flatten nested reviews and convert fields into consistent data types.
    raw = pd.json_normalize([row['raw_review'] for row in rows])
    out = pd.DataFrame(index=raw.index)

    out['app_id'] = pd.Series(
        [row['app_id'] for row in rows],
        dtype='int64'
    )

    out['game'] = out['app_id'].map(cfg.GAMES).astype('string')
    out['review_id'] = raw['recommendationid'].astype('string')

    out['load_ts'] = pd.to_datetime(
        [row['load_ts'] for row in rows],
        utc=True
    )

    for source, target in [
        ('timestamp_created', 'created_ts'),
        ('timestamp_updated', 'updated_ts'),
        ('author.last_played', 'last_played_ts')
    ]:
        values = pd.to_numeric(
            raw.get(source, pd.Series(index=raw.index, dtype='float64')),
            errors='coerce'
        )

        out[target] = pd.to_datetime(
            values.where(values > 0),
            unit='s',
            utc=True
        )

    out['updated_ts'] = out['updated_ts'].fillna(out['created_ts'])

    for field in ('language', 'review'):
        out[field] = raw.get(
            field,
            pd.Series(index=raw.index, dtype='string')
        ).astype('string')

    for source, target in NUMERIC.items():
        values = pd.to_numeric(
            raw.get(source, pd.Series(index=raw.index, dtype='float64')),
            errors='coerce'
        )

        out[target] = values.where(values >= 0).astype('Float64')

    for field in BOOLEAN:
        out[field] = raw.get(
            field,
            pd.Series(index=raw.index, dtype='boolean')
        ).astype('boolean')

    # Fail on missing required fields instead of silently losing reviews.
    required = ['review_id', 'created_ts', 'voted_up', 'game']

    if out[required].isna().any().any():
        raise ValueError('Missing or invalid required review fields')

    out['playtime_at_review_hours'] = (
        out['playtime_at_review_minutes'] / 60
    ).astype('Float64')

    out['playtime_group'] = pd.cut(
        out['playtime_at_review_hours'].astype('float64'),
        bins=[0, 10, 50, 100, 500, float('inf')],
        right=False,
        labels=['0–<10h', '10–<50h', '50–<100h', '100–<500h', '500h+']
    )

    out['playtime_group'] = (
        out['playtime_group'].astype('string').fillna('Unknown')
    )

    out['review_date'] = out['created_ts'].dt.strftime('%Y-%m-%d')
    out['review_hr'] = out['created_ts'].dt.strftime('%H')

    out = add_review_features(out)
    out = add_complaint_features(out)

    return out


def dedupe(frame):
    # Keep the most recently updated version of each unique review.
    return (
        frame.sort_values(['updated_ts', 'load_ts'], kind='stable')
        .drop_duplicates(['app_id', 'review_id'], keep='last')
        .reset_index(drop=True)
    )


def merge_partitions(lake, frame):
    # Merge new records into affected partitions without rebuilding other hours.
    for (day, hour), incoming in frame.groupby(['review_date', 'review_hr']):
        path = (
            f'{cfg.SILVER_PREFIX}/review_date={day}/'
            f'review_hr={hour}/part-0.parquet'
        )

        if lake.exists(path):
            incoming = pd.concat(
                [lake.read_parquet(path), incoming],
                ignore_index=True
            )

        merged = dedupe(incoming)
        lake.write_parquet(path, merged)

        log.info('Wrote %s clean rows to %s', len(merged), path)


def process(lake, previous, cutoff=None):
    # Advance the Silver watermark only after all partitions are saved.
    cutoff = cutoff or utc_now()
    rows = read_new_rows(lake, previous, cutoff)

    if rows:
        merge_partitions(lake, clean_reviews(rows))

        write_watermark(
            lake,
            cfg.SILVER_WATERMARK,
            max(parse_ts(r['load_ts']) for r in rows)
        )

    return len(rows)