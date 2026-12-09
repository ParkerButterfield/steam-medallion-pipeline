import json
import time
from datetime import timedelta
from uuid import uuid4

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import config as cfg
from utils import utc_now, read_watermark, write_watermark, log


def source_window(lake, now=None):
    # Use the previous watermark to recover data from missed runs.
    now = now or utc_now()
    end = (now - timedelta(minutes=cfg.SOURCE_LAG_MINUTES)).replace(microsecond=0)
    previous = read_watermark(lake, cfg.SOURCE_WATERMARK)

    if previous is not None and end <= previous:
        return None

    if previous is not None:
        start = previous - timedelta(minutes=cfg.OVERLAP_MINUTES)
    else:
        start = end - timedelta(hours=cfg.INITIAL_LOOKBACK_HOURS)

    return start, end


def make_session():
    # Automatically retry temporary API errors.
    session = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods={'GET'},
        respect_retry_after_header=True
    )
    session.mount('https://', HTTPAdapter(max_retries=retries))
    return session


def fetch_reviews(session, app_id, start, end):
    # Retrieve and validate each page of reviews in the requested window.
    cursor = '*'
    seen = {cursor}
    expected_total = None
    review_ids = set()

    for _ in range(cfg.MAX_PAGES):
        options = {
            'appid': app_id,
            'filter': 1,
            'languages': ['all'],
            'review_type': 0,
            'purchase_type': 1,
            'num_per_page': cfg.PAGE_SIZE,
            'filter_offtopic_activity': False,
            'date_range_start': int(start.timestamp()),
            'date_range_end': int(end.timestamp()),
            'cursor': cursor
        }

        response = session.get(
            cfg.API_URL,
            params={'input_json': json.dumps(options)},
            timeout=45
        )
        response.raise_for_status()
        body = response.json()

        if not isinstance(body, dict):
            raise ValueError('Unexpected Steam response type')

        body = body.get('response', body)

        if not isinstance(body, dict) or body.get('success') in (0, False):
            raise ValueError('Steam returned an unsuccessful response')

        if cursor == '*':
            expected_total = body.get('total_matching')

        reviews = body.get('reviews')

        # Steam sometimes omits the reviews field on empty pages.
        if reviews is None and (
            body.get('total_matching') == 0
            or body.get('query_summary', {}).get('num_reviews') == 0
        ):
            reviews = []

        if not isinstance(reviews, list):
            raise ValueError(f'Unexpected Steam response keys: {list(body)}')

        if not reviews:
            # Validate completeness without assuming Steam's count is exact.
            if expected_total is not None:
                if int(expected_total) > 0 and not review_ids:
                    raise RuntimeError(
                        f'No reviews retrieved for app {app_id} '
                        f'despite {expected_total} matching reviews'
                    )

                if len(review_ids) != int(expected_total):
                    log.warning(
                        'Review count mismatch for app %s: '
                        'expected %s, retrieved %s unique reviews',
                        app_id, expected_total, len(review_ids)
                    )
            return

        for review in reviews:
            if not isinstance(review, dict) or not review.get('recommendationid'):
                raise ValueError('Review missing ID')

            stamp = int(review['timestamp_created'])

            if not int(start.timestamp()) <= stamp <= int(end.timestamp()):
                raise ValueError('Steam returned a review outside the requested range')

            # Track unique IDs for validation without deduplicating raw data.
            review_ids.add(str(review['recommendationid']))
            yield review

        next_cursor = body.get('cursor')

        if not next_cursor or next_cursor in seen:
            raise RuntimeError(
                f'Pagination stalled for app {app_id}; '
                'refusing to advance watermark'
            )

        seen.add(next_cursor)
        cursor = next_cursor
        time.sleep(cfg.REQUEST_PAUSE)

    raise RuntimeError(
        f'Page safety limit reached for app {app_id}; '
        'reduce initial lookback or split the range'
    )


def ingest(lake, session, start, end):
    # Collect raw reviews from all games before writing to Bronze.
    loaded = utc_now()
    rows = []

    for app_id, game in cfg.GAMES.items():
        count = 0

        for review in fetch_reviews(session, app_id, start, end):
            rows.append({
                'app_id': app_id,
                'load_ts': loaded.isoformat(),
                'raw_review': review
            })
            count += 1

        log.info('%s: %s reviews', game, count)

    # Create a unique JSONL file to preserve previous ingestion runs.
    if rows:
        filename = f'reviews_{loaded:%H%M%S_%f}_{uuid4().hex[:8]}.jsonl'
        path = (
            f'{cfg.BRONZE_PREFIX}/'
            f'load_date={loaded:%Y-%m-%d}/'
            f'load_hr={loaded:%H}/{filename}'
        )

        payload = ''.join(
            json.dumps(row, ensure_ascii=False) + '\n'
            for row in rows
        ).encode('utf-8')

        lake.write(path, payload)
        log.info('Wrote %s raw rows to %s', len(rows), path)

    else:
        log.info('No reviews in this window; no empty file needed')

    # Advance the watermark only after successful ingestion and storage.
    write_watermark(lake, cfg.SOURCE_WATERMARK, end)
    log.info('Source watermark moved to %s', end.isoformat())

    return len(rows)