import io
import json
import logging
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

import pandas as pd
import config as cfg

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logging.getLogger('azure').setLevel(logging.WARNING)
log = logging.getLogger('steam_pipeline')


def utc_now():
    # Use UTC throughout so different VM time zones do not affect partitions.
    return datetime.now(timezone.utc)


def parse_ts(value):
    # Require timezone-aware watermarks to avoid interpreting local time as UTC.
    stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('Watermark must contain a timezone')
    return stamp.astimezone(timezone.utc)


def dates_between(start, end):
    # Enumerate only the date partitions that a layer needs to inspect.
    current = start.date()
    while current <= end.date():
        yield current.isoformat()
        current += timedelta(days=1)


class Lake:
    # The same storage methods support a local development folder and ADLS Gen2.
    def __init__(self):
        if cfg.LOCAL_LAKE_DIR:
            self.root = Path(cfg.LOCAL_LAKE_DIR).expanduser().resolve()
            self.root.mkdir(parents=True, exist_ok=True)
            self.fs = None
        else:
            if not cfg.STORAGE_ACCOUNT or not cfg.STORAGE_KEY:
                raise RuntimeError('Set STORAGE_ACCOUNT and STORAGE_KEY, or explicit LOCAL_LAKE_DIR for local testing')
            from adlfs import AzureBlobFileSystem
            self.fs = AzureBlobFileSystem(account_name=cfg.STORAGE_ACCOUNT, account_key=cfg.STORAGE_KEY)
            self.root = None

    def exists(self, path):
        # Let missing partitions be handled separately from actual read errors.
        return self.fs.exists(path) if self.fs is not None else (self.root / path).exists()

    def glob(self, pattern):
        # Return container-relative names so callers work with either backend.
        if self.fs is not None:
            return sorted(self.fs.glob(pattern))
        return sorted(p.relative_to(self.root).as_posix() for p in self.root.glob(pattern) if p.is_file())

    def read(self, path):
        # Read a single object rather than asking PyArrow to infer partition schemas.
        if self.fs is not None:
            with self.fs.open(path, 'rb') as f:
                return f.read()
        return (self.root / path).read_bytes()

    def write(self, path, data):
        # Write complete objects; locally replace atomically to avoid partial files.
        if self.fs is not None:
            with self.fs.open(path, 'wb') as f:
                f.write(data)
        else:
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            temp = target.with_name(target.name + '.tmp')
            temp.write_bytes(data)
            temp.replace(target)

    def read_parquet(self, path):
        # Read exactly one Parquet file, preserving its stored types.
        return pd.read_parquet(io.BytesIO(self.read(path)), engine='pyarrow')

    def write_parquet(self, path, frame):
        # Serialize before writing, so serialization failures cannot advance a watermark.
        buf = io.BytesIO()
        frame.to_parquet(buf, engine='pyarrow', index=False)
        self.write(path, buf.getvalue())


def read_watermark(lake, path):
    # A missing watermark is normal on the first run only.
    if not lake.exists(path):
        return None
    return parse_ts(json.loads(lake.read(path))['timestamp'])


def write_watermark(lake, path, value):
    # Call only after all required data objects have been successfully written.
    lake.write(path, json.dumps({'timestamp': value.isoformat()}).encode('utf-8'))


def run(main, layer):
    # A nonzero exit lets Airflow retry and send its final failure notification.
    try:
        main()
        log.info('%s finished successfully', layer)
    except Exception:
        log.exception('%s failed', layer)
        sys.exit(1)
