import base64
import importlib
import sys
import uuid
from pathlib import Path
from unittest import TestCase, main, skipUnless

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pipeline'))
import config as cfg
from utils import Lake

# List of the 4 containers the lake should have. AZURE_READY is true only if the account name and key are set and local-folder mode is off. SKIP_REASON is the message shown when the Azure tests get skipped
CONTAINERS = ['bronze', 'silver', 'gold', 'meta']
AZURE_READY = bool(cfg.STORAGE_ACCOUNT and cfg.STORAGE_KEY and not cfg.LOCAL_LAKE_DIR)
SKIP_REASON = 'Set STORAGE_ACCOUNT and STORAGE_KEY (and leave LOCAL_LAKE_DIR blank) to run Azure checks'

# Group of tests that don't need Azure at all. Tries to import every package the pipeline uses. Fails if any one is missing
class TestDependencies(TestCase):
    def test_required_packages_import(self):
        for name in ['requests', 'pandas', 'pyarrow', 'adlfs', 'dotenv', 'azure.storage.blob']:
            with self.subTest(package=name):
                importlib.import_module(name)

# Group of Azure tests. The whole group is skipped unless real Azure settings exist, so someone without the key doesn't get failures. Connects to the lake once, before the Azure tests run, so every test shares that one connection.
@skipUnless(AZURE_READY, SKIP_REASON)
class TestAzureStorage(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lake = Lake()

    # Account name is 3 to 24 lowercase letters or numbers. The key decodes to 64 bytes, which is a real Azure key's length
    def test_credentials_look_valid(self):
        self.assertRegex(cfg.STORAGE_ACCOUNT, r'^[a-z0-9]{3,24}$')
        self.assertEqual(len(base64.b64decode(cfg.STORAGE_KEY)), 64)
        
    # Lake is really connected to Azure, not the local test folder
    def test_lake_uses_azure_not_local_folder(self):
        self.assertIsNotNone(self.lake.fs)

    # Asks Azure whether hierarchical namespace (ADLS Gen2 folders) is turned on
    def test_hierarchical_namespace_enabled(self):
        from azure.storage.blob import BlobServiceClient
        client = BlobServiceClient(f'https://{cfg.STORAGE_ACCOUNT}.blob.core.windows.net',
                                   credential=cfg.STORAGE_KEY)
        self.assertTrue(client.get_account_information().get('is_hns_enabled'))

    # Lists the containers and checks that bronze, silver, gold and meta are each there
    def test_all_four_containers_exist(self):
        found = {p.rstrip('/').split('/')[-1] for p in self.lake.fs.ls('')}
        for name in CONTAINERS:
            with self.subTest(container=name):
                self.assertIn(name, found)

    # Writes a small file into a brand-new folder in meta, checks it exists and reads back the same, then deletes the whole folder and checks it's gone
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
