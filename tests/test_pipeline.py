import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, main
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pipeline'))
import pandas as pd
import config as cfg
from utils import Lake, read_watermark, write_watermark
from bronze_utils import source_window, fetch_reviews, ingest
from silver_utils import clean_reviews, dedupe, process

T = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)


def review(id, text='lag and hackers', positive=False, hours=120):
    return {'recommendationid': str(id), 'timestamp_created': int(T.timestamp()),
            'timestamp_updated': int(T.timestamp()), 'language': 'english', 'review': text,
            'voted_up': positive, 'author': {'playtime_at_review': hours * 60, 'steamid': '123'}}


def row(id, load=T, **kwargs):
    return {'app_id': 730, 'load_ts': load.isoformat(), 'raw_review': review(id, **kwargs)}


class Response:
    def __init__(self, body): self.body = body
    def raise_for_status(self): pass
    def json(self): return self.body


class Session:
    def __init__(self, responses): self.responses = iter(responses); self.calls = []
    def get(self, url, params, timeout):
        self.calls.append(json.loads(params['input_json']))
        return Response(next(self.responses))


class PipelineTests(TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.config = patch.object(cfg, 'LOCAL_LAKE_DIR', self.temp.name)
        self.config.start(); self.addCleanup(self.config.stop)
        self.lake = Lake()

    def test_watermark_missed_run(self):
        write_watermark(self.lake, cfg.SOURCE_WATERMARK, T)
        start, end = source_window(self.lake, T + timedelta(hours=4, minutes=15))
        self.assertEqual(start, T - timedelta(minutes=30))
        self.assertEqual(end, T + timedelta(hours=4))

    def test_pagination_and_empty_page(self):
        session = Session([{'reviews': [review(1)], 'cursor': 'next', 'total_matching': 1}, {'query_summary': {'num_reviews': 0}, 'total_matching': 1}])
        with patch.object(cfg, 'REQUEST_PAUSE', 0):
            self.assertEqual(len(list(fetch_reviews(session, 730, T, T))), 1)
        self.assertEqual(session.calls[1]['cursor'], 'next')
        self.assertEqual(session.calls[0]['date_range_end'], int(T.timestamp()))

    def test_failure_does_not_commit(self):
        write_watermark(self.lake, cfg.SOURCE_WATERMARK, T)
        with patch.object(cfg, 'GAMES', {730: 'CS2'}), patch('bronze_utils.fetch_reviews', side_effect=RuntimeError('test')):
            with self.assertRaises(RuntimeError):
                ingest(self.lake, None, T, T + timedelta(hours=2))
        self.assertEqual(read_watermark(self.lake, cfg.SOURCE_WATERMARK), T)

    def test_transformations(self):
        rows = [row(1), row(1, load=T + timedelta(minutes=1)), row(2, positive=True, hours=5), row(3, text='fine')]
        rows[2]['raw_review']['author']['playtime_last_two_weeks'] = 180
        rows[2]['raw_review']['author']['playtime_forever'] = 600
        frame = dedupe(clean_reviews(rows))
        self.assertEqual(len(frame), 3)
        self.assertEqual(len(frame.columns), 44)
        self.assertNotIn('author.steamid', frame.columns)
        self.assertEqual(frame.duplicated(['app_id', 'review_id']).sum(), 0)
        first, second, third = [frame.loc[frame.review_id == str(i)].iloc[0] for i in (1, 2, 3)]
        self.assertEqual(second.playtime_at_review_hours, 5)
        self.assertEqual(second.recent_playtime_hours, 3)
        self.assertEqual(second.lifetime_hours, 10)
        self.assertEqual(second.recent_playtime_group, '>0–<5h')
        self.assertEqual(first.review_word_count, 3)
        self.assertTrue(first.is_english)
        self.assertFalse(first.is_edited)
        self.assertTrue(first.is_cheating_complaint)
        self.assertTrue(first.is_performance_complaint)
        self.assertFalse(first.is_unclassified_complaint)
        self.assertFalse(second.is_cheating_complaint)
        self.assertFalse(second.is_performance_complaint)
        self.assertFalse(second.is_unclassified_complaint)
        self.assertTrue(third.is_unclassified_complaint)

    def test_enhanced_complaints(self):
        rows = [row(1, text='No working anticheat'), row(2, text='unable to start'),
                row(3, text='overpriced DLC and toxic teammates'),
                row(4, text='developers never listen to the community'),
                row(5, text='anti-cheat makes the game crash'),
                row(6, text='bugs with guns'), row(7, text='toxic teammates', positive=True),
                row(8, text='toxic teammates')]
        rows[5]['app_id'] = 553850
        rows[7]['raw_review']['language'] = 'spanish'
        with patch.object(cfg, 'GAMES', {**cfg.GAMES, 553850: 'Helldivers 2'}):
            f = clean_reviews(rows).set_index('review_id')
        self.assertTrue(f.loc['1', 'is_cheating_complaint'])
        self.assertTrue(f.loc['2', 'is_performance_complaint'])
        self.assertTrue(f.loc['3', 'is_monetization_complaint'])
        self.assertTrue(f.loc['3', 'is_community_complaint'])
        self.assertTrue(f.loc['4', 'is_developer_complaint'])
        self.assertTrue(f.loc['5', 'is_performance_complaint'])
        self.assertFalse(f.loc['5', 'is_cheating_complaint'])
        self.assertFalse(f.loc['6', 'is_bug_complaint'])
        self.assertFalse(f.loc['7', 'is_community_complaint'])
        self.assertFalse(f.loc['8', 'is_community_complaint'])

    def test_account_and_content_complaints(self):
        rows = [
            row(1, text="Can't log in after the update"),
            row(2, text='I got an unfair ban'),
            row(3, text='Repetitive missions and excessive grinding'),
            row(4, text='Lack of content and overpriced DLC'),
            row(5, text='Clunky controls and poor combat'),
            row(6, text='No new content', positive=True),
            row(7, text='Login errors'),
            row(8, text='Terrible game'),
        ]
        rows[6]['raw_review']['language'] = 'spanish'
        f = clean_reviews(rows).set_index('review_id')
        self.assertTrue(f.loc['1', 'is_account_access_complaint'])
        self.assertTrue(f.loc['2', 'is_account_access_complaint'])
        self.assertTrue(f.loc['3', 'is_content_progression_complaint'])
        self.assertFalse(f.loc['3', 'is_gameplay_complaint'])
        self.assertTrue(f.loc['4', 'is_content_progression_complaint'])
        self.assertTrue(f.loc['4', 'is_monetization_complaint'])
        self.assertTrue(f.loc['5', 'is_gameplay_complaint'])
        self.assertFalse(f.loc['6', 'is_content_progression_complaint'])
        self.assertFalse(f.loc['7', 'is_account_access_complaint'])
        self.assertFalse(f.loc['6', 'is_unclassified_complaint'])
        self.assertFalse(f.loc['7', 'is_unclassified_complaint'])
        self.assertTrue(f.loc['8', 'is_unclassified_complaint'])
        self.assertEqual(len(f.columns), 43)  # review_id is now the index

    def test_missing_optional_fields(self):
        r = row(1); r['raw_review'].pop('author')
        frame = clean_reviews([r])
        self.assertEqual(frame.playtime_group.iloc[0], 'Unknown')
        self.assertTrue(pd.isna(frame.playtime_at_review_hours.iloc[0]))
        self.assertEqual(frame.recent_playtime_group.iloc[0], 'Unknown')
        self.assertTrue(pd.isna(frame.recent_playtime_hours.iloc[0]))
        self.assertTrue(pd.isna(frame.lifetime_hours.iloc[0]))

    def test_newest_review_version_wins(self):
        original = row(1, text='Original review')
        edited = row(1, load=T + timedelta(minutes=5), text='Updated review', positive=True)
        edited['raw_review']['timestamp_updated'] = int((T + timedelta(minutes=4)).timestamp())
        older_snapshot = row(1, load=T + timedelta(minutes=10), text='Original review')
        frame = dedupe(clean_reviews([original, edited, older_snapshot]))
        self.assertEqual(len(frame), 1)
        self.assertEqual(frame.review.iloc[0], 'Updated review')
        self.assertTrue(frame.voted_up.iloc[0])
        self.assertTrue(frame.is_edited.iloc[0])

    def test_silver_failure_does_not_commit(self):
        write_watermark(self.lake, cfg.SILVER_WATERMARK, T)
        with patch.object(cfg, 'GAMES', {730: 'Counter-Strike 2'}), patch('bronze_utils.fetch_reviews', return_value=[review(1)]), patch('bronze_utils.utc_now', return_value=T + timedelta(hours=1)):
            ingest(self.lake, None, T, T)
        with patch.object(self.lake, 'write_parquet', side_effect=RuntimeError('Simulated storage failure')):
            with self.assertRaises(RuntimeError):
                process(self.lake, T, T + timedelta(hours=2))
        self.assertEqual(read_watermark(self.lake, cfg.SILVER_WATERMARK), T)


    def test_local_chain_with_mock_api_and_real_parquet(self):
        try:
            import pyarrow
        except ImportError:
            self.skipTest('pyarrow not installed')
        with patch.object(cfg, 'GAMES', {730: 'Counter-Strike 2'}), patch('bronze_utils.fetch_reviews', return_value=[review(1)]), patch('bronze_utils.utc_now', return_value=T + timedelta(hours=1)):
            ingest(self.lake, None, T, T)
        process(self.lake, None, T + timedelta(hours=2))
        previous = read_watermark(self.lake, cfg.SILVER_WATERMARK)
        self.assertEqual(process(self.lake, previous, T + timedelta(hours=3)), 0)
        self.assertEqual(previous, T + timedelta(hours=1))
        files = self.lake.glob(f'{cfg.SILVER_PREFIX}/review_date=*/review_hr=*/*.parquet')
        self.assertEqual(len(files), 1)
        frame = self.lake.read_parquet(files[0])
        self.assertEqual(len(frame), 1)
        self.assertEqual(len(frame.columns), 44)
        self.assertEqual(frame.review_id.iloc[0], '1')
        self.assertTrue(frame.is_cheating_complaint.iloc[0])

if __name__ == '__main__':
    main()