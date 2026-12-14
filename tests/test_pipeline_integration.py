#Exercise real pipeline files with simulated Steam responses and temporary storage
import io
import json
from datetime import timedelta
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import pandas as pd

from test_pipeline import T, review
import config as cfg
from bronze_utils import ingest, source_window
from silver_utils import process
from gold_utils import rebuild
from utils import Lake, read_watermark, write_watermark


class PipelineIntegrationTests(TestCase):
    def setUp(self):
        # Give each test its own empty lake so it cannot change Azure data.
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        for name, value in [('LOCAL_LAKE_DIR', folder.name), ('GAMES', {730: 'CS2'})]:
            setting = patch.object(cfg, name, value)
            setting.start()
            self.addCleanup(setting.stop)
        self.lake = Lake()

    def load(self, when, reviews):
        # Simulate Steam returning only reviews inside the requested window.
        def fetch(session, app_id, start, end):
            return [r for r in reviews
                    if start.timestamp() <= r['timestamp_created'] <= end.timestamp()]

        start, end = source_window(self.lake, when)
        with patch('bronze_utils.fetch_reviews', side_effect=fetch), \
                patch('bronze_utils.utc_now', return_value=when):
            ingest(self.lake, None, start, end)

    def run_silver(self, when):
        # Use the saved watermark just as the Silver entry point does.
        previous = read_watermark(self.lake, cfg.SILVER_WATERMARK)
        process(self.lake, previous, when + timedelta(minutes=1))

    def silver_rows(self):
        files = self.lake.glob(f'{cfg.SILVER_PREFIX}/review_date=*/review_hr=*/*.parquet')
        self.assertTrue(files)
        return pd.concat([self.lake.read_parquet(path) for path in files])

    def test_bronze_appends_in_same_hour(self):
        self.load(T + timedelta(minutes=20), [review(1)])
        pattern = f'{cfg.BRONZE_PREFIX}/load_date={T:%Y-%m-%d}/load_hr={T:%H}/*.jsonl'
        first, = self.lake.glob(pattern)
        original = self.lake.read(first)
        self.load(T + timedelta(minutes=30), [review(2)])
        files = self.lake.glob(pattern)
        self.assertEqual(len(files), 2)
        self.assertEqual(self.lake.read(first), original)
        ids = [json.loads(self.lake.read(path))['raw_review']['recommendationid']
               for path in files]
        self.assertCountEqual(ids, ['1', '2'])

    def test_missed_run_recovers_both_windows(self):
        # Last success at 10 AM, missed noon, next request covers through 2 PM.
        write_watermark(self.lake, cfg.SOURCE_WATERMARK, T)
        reviews = [review(1), review(2)]
        for item, hours in zip(reviews, [1, 3]):
            timestamp = int((T + timedelta(hours=hours)).timestamp())
            item.update(timestamp_created=timestamp, timestamp_updated=timestamp)
        now = T + timedelta(hours=4, minutes=15)
        self.load(now, reviews)
        self.run_silver(now)
        self.assertCountEqual(self.silver_rows().review_id, ['1', '2'])
        self.assertEqual(read_watermark(self.lake, cfg.SOURCE_WATERMARK),
                         T + timedelta(hours=4))

    def test_silver_merges_existing_partition(self):
        first = T + timedelta(minutes=20)
        self.load(first, [review(1), review(2)])
        self.run_silver(first)
        edited = review(1, text='Updated review', positive=True)
        edited['timestamp_updated'] = int((T + timedelta(minutes=8)).timestamp())
        second = T + timedelta(minutes=30)
        self.load(second, [edited, review(3)])
        self.run_silver(second)
        rows = self.silver_rows().set_index('review_id')
        self.assertCountEqual(rows.index, ['1', '2', '3'])
        self.assertEqual(rows.loc['1', 'review'], 'Updated review')

    def test_bronze_to_gold(self):
        # The duplicate should stay in Bronze but only count once in Gold.
        now = T + timedelta(hours=1)
        self.load(now, [review(1), review(1), review(2, positive=True)])
        self.run_silver(now)
        rebuild(self.lake, now)
        csv = self.lake.read(f'{cfg.EXPORT_PREFIX}/daily_summary.csv')
        daily = pd.read_csv(io.BytesIO(csv))
        self.assertEqual(daily.review_count.sum(), 2)
        self.assertEqual(daily.positive_count.sum(), 1)
        self.assertEqual(daily.negative_count.sum(), 1)
        path = f'{cfg.GOLD_PREFIX}/daily_summary/review_date={T:%Y-%m-%d}/part-0.parquet'
        self.assertEqual(self.lake.read_parquet(path).review_count.sum(), 2)
