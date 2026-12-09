import io
from datetime import timedelta
from tempfile import TemporaryDirectory
from unittest import TestCase, main
from unittest.mock import patch

import pandas as pd

from test_pipeline import T, row
import config as cfg
from utils import Lake
from silver_utils import clean_reviews, merge_partitions
from gold_utils import (build_hourly, build_daily, build_playtime,
                        build_complaints, build_review_fact, rebuild)


class GoldTests(TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        config = patch.object(cfg, 'LOCAL_LAKE_DIR', self.temp.name)
        config.start()
        self.addCleanup(config.stop)
        self.lake = Lake()
        rows = [row(1, text='lag and hackers'), row(2, text='not worth it'),
                row(3, text='great game', positive=True, hours=5), row(4, text='bugs')]
        rows[3]['raw_review']['language'] = 'spanish'
        self.frame = clean_reviews(rows)

    def test_satisfaction_aggregations(self):
        for builder in [build_hourly, build_daily, build_playtime]:
            result = builder(self.frame)
            self.assertEqual(result.review_count.sum(), 4)
            self.assertEqual(result.positive_count.sum(), 1)
            self.assertEqual(result.negative_count.sum(), 3)
            self.assertAlmostEqual(100 * result.positive_count.sum() / result.review_count.sum(), 25)

    def test_complaint_classification(self):
        result = build_complaints(self.frame).set_index('topic')
        self.assertEqual(len(result), 11)
        self.assertEqual(result.loc['Cheating', 'mention_count'], 1)
        self.assertEqual(result.loc['Performance', 'mention_count'], 1)
        self.assertEqual(result.loc['Unclassified', 'mention_count'], 1)
        self.assertEqual(result.loc['Bugs', 'mention_count'], 0)
        self.assertEqual(result.loc['Cheating', 'english_negative_count'], 2)
        self.assertAlmostEqual(result.loc['Cheating', 'mention_pct'], 50)
        extra = clean_reviews([row(5, text='toxic teammates and developers never listen to the community')])
        topics = build_complaints(extra).set_index('topic')
        self.assertEqual(topics.loc['Community Toxicity', 'mention_count'], 1)
        self.assertEqual(topics.loc['Developer Decisions', 'mention_count'], 1)
        self.assertEqual(topics.loc['Unclassified', 'mention_count'], 0)

    def test_new_topic_aggregations(self):
        frame = clean_reviews([
            row(1, text='Login errors and repetitive missions'),
            row(2, text='Overpriced DLC and no new content'),
            row(3, text='Login errors', positive=True),
        ])
        topics = build_complaints(frame).set_index('topic')
        self.assertEqual(len(topics), 11)
        self.assertEqual(topics.loc['Account & Access', 'mention_count'], 1)
        self.assertEqual(topics.loc['Content & Progression', 'mention_count'], 2)
        self.assertEqual(topics.loc['Content & Progression', 'mention_pct'], 100)
        self.assertEqual(topics.loc['Account & Access', 'mention_pct'], 50)
        self.assertEqual(topics.loc['Monetization', 'mention_count'], 1)
        self.assertEqual(topics.loc['Unclassified', 'mention_count'], 0)
        self.assertIn('Gameplay & Balance', topics.index)
        self.assertEqual(build_review_fact(frame)['is_account_access_complaint'].sum(), 1)

    def test_review_fact(self):
        result = build_review_fact(self.frame)
        self.assertEqual(len(result), 4)
        self.assertEqual(len(result.columns), 39)
        self.assertEqual(result.duplicated(['app_id', 'review_id']).sum(), 0)
        self.assertEqual(result['voted_up'].sum(), 1)
        self.assertEqual(result['is_english_negative'].sum(), 2)
        self.assertEqual(result['is_cheating_complaint'].sum(), 1)
        self.assertEqual(result['is_performance_complaint'].sum(), 1)
        self.assertNotIn('review', result.columns)
        self.assertNotIn('author.steamid', result.columns)
        self.assertIn('review_hour_ts', result.columns)
        self.assertIn('recent_playtime_group', result.columns)
        self.assertIn('is_community_complaint', result.columns)
        self.assertIn('is_developer_complaint', result.columns)
        self.assertIn('is_account_access_complaint', result.columns)
        self.assertIn('is_content_progression_complaint', result.columns)

    def test_rolling_window_and_repeated_execution(self):
        merge_partitions(self.lake, self.frame)
        old = row(5)
        old_timestamp = int((T - timedelta(days=3)).timestamp())
        old['raw_review']['timestamp_created'] = old_timestamp
        old['raw_review']['timestamp_updated'] = old_timestamp
        merge_partitions(self.lake, clean_reviews([old]))
        rebuild(self.lake, T)
        tables = ['hourly_summary', 'daily_summary', 'playtime_summary', 'complaint_summary', 'review_fact']
        exports = {}
        for name in tables:
            path = f'{cfg.EXPORT_PREFIX}/{name}.csv'
            self.assertTrue(self.lake.exists(path))
            exports[name] = self.lake.read(path)
            files = self.lake.glob(f'{cfg.GOLD_PREFIX}/{name}/review_date=*/*.parquet')
            self.assertEqual(len(files), 1)
        daily = pd.read_csv(io.BytesIO(exports['daily_summary']))
        fact = pd.read_csv(io.BytesIO(exports['review_fact']))
        self.assertEqual(daily.review_count.sum(), 4)
        self.assertEqual(len(fact), 4)
        rebuild(self.lake, T)
        for name in tables:
            self.assertEqual(self.lake.read(f'{cfg.EXPORT_PREFIX}/{name}.csv'), exports[name])

    def test_empty_window_fails(self):
        with self.assertRaises(RuntimeError):
            rebuild(self.lake, T)

    def test_outdated_silver_schema_fails(self):
        outdated = self.frame.drop(columns=['is_content_progression_complaint'])
        merge_partitions(self.lake, outdated)
        with self.assertRaises(RuntimeError):
            rebuild(self.lake, T)


if __name__ == '__main__':
    main()