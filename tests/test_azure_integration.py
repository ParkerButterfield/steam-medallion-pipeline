import base64
import importlib
import sys
import uuid
from pathlib import Path
from unittest import TestCase, main, skipUnless

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pipeline'))
import config as cfg
from utils import Lake

CONTAINERS = ['bronze', 'silver', 'gold', 'meta']
AZURE_READY = bool(cfg.STORAGE_ACCOUNT and cfg.STORAGE_KEY and not cfg.LOCAL_LAKE_DIR)
SKIP_REASON = 'Set STORAGE_ACCOUNT and STORAGE_KEY (and leave LOCAL_LAKE_DIR blank) to run Azure checks'


class TestDependencies(TestCase):
    def test_required_packages_import(self):
        for name in ['requests', 'pandas', 'pyarrow', 'adlfs', 'dotenv', 'azure.storage.blob']:
            with self.subTest(package=name):
                importlib.import_module(name)


@skipUnless(AZURE_READY, SKIP_REASON)
class TestAzureStorage(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lake = Lake()

    def test_credentials_look_valid(self):
        self.assertRegex(cfg.STORAGE_ACCOUNT, r'^[a-z0-9]{3,24}$')
        self.assertEqual(len(base64.b64decode(cfg.STORAGE_KEY)), 64)

    def test_lake_uses_azure_not_local_folder(self):
        self.assertIsNotNone(self.lake.fs)

    def test_hierarchical_namespace_enabled(self):
        from azure.storage.blob import BlobServiceClient
        client = BlobServiceClient(f'https://{cfg.STORAGE_ACCOUNT}.blob.core.windows.net',
                                   credential=cfg.STORAGE_KEY)
        self.assertTrue(client.get_account_information().get('is_hns_enabled'))

    def test_all_four_containers_exist(self):
        found = {p.rstrip('/').split('/')[-1] for p in self.lake.fs.ls('')}
        for name in CONTAINERS:
            with self.subTest(container=name):
                self.assertIn(name, found)

    def test_write_read_delete_round_trip(self):
        folder = f'meta/_integration_test_{uuid.uuid4().hex}'
        path = f'{folder}/check.txt'
        payload = b'azure integration check'
        try:
            self.lake.write(path, payload)
            self.assertTrue(self.lake.exists(path))
            self.assertEqual(self.lake.read(path), payload)
        finally:
            if self.lake.fs.exists(folder):
                self.lake.fs.rm(folder, recursive=True)
        self.lake.fs.invalidate_cache()
        self.assertFalse(self.lake.fs.exists(folder))


if __name__ == '__main__':
    main()
