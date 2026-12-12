import io
import json
import logging
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

import pandas as pd
import config as cfg

#use a consistent logging format across all 3 pipeline layers to 
# make execution and troubleshooting easier
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

#suppress routine Azure SDK messages so important pipline info
# and warnings are easier to identify
logging.getLogger('azure').setLevel(logging.WARNING)
log = logging.getLogger('steam_pipeline')


def utc_now():
    # return the current time to keep timestamps, watermarks, and partition names consistent
    return datetime.now(timezone.utc)


def parse_ts(value):
    # Require timezone-aware watermarks to avoid interpreting local time as UTC
    # so the watermarks can be compared accurately
    stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    
    #reject timestamps without a timezone to prevent incorrect 
    # watermark comparisons
    if stamp.tzinfo is None:
        raise ValueError('Watermark must contain a timezone')
    return stamp.astimezone(timezone.utc)


def dates_between(start, end):
    # generate the dates within the requested time range so the pipeline can
    # inspect relevant partitions instead of the entire lake.
    current = start.date()
    while current <= end.date():
        yield current.isoformat()
        current += timedelta(days=1)


class Lake:
    # provide a shared storage interface for both local development and Azure Delta Lake
    # wihtout changing the pipeline logic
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
        # check whether a file or storage path exists before reading it
        # so missing partitions or watermarks can be handled
        return self.fs.exists(path) if self.fs is not None else (self.root / path).exists()

    def glob(self, pattern):
        # find files matching a storage path pattern and return sorted, relative paths so partition discovery works with either backend
        if self.fs is not None:
            return sorted(self.fs.glob(pattern))
        return sorted(p.relative_to(self.root).as_posix() for p in self.root.glob(pattern) if p.is_file())

    def read(self, path):
        # read an individual file as bytes using either Azure or local storage. Reading files individually also avoids
        # partition schema inference issues.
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
            
            #write to a temp file before replacing the destination to prevent incomplete files
            # from being read during local
            temp = target.with_name(target.name + '.tmp')
            temp.write_bytes(data)
            temp.replace(target)

    def read_parquet(self, path):
        # load an individual parquet file into a dataframe while preserving its
        # stored data types and avoiding partition schema conflicts.
        return pd.read_parquet(io.BytesIO(self.read(path)), engine='pyarrow')

    def write_parquet(self, path, frame):
        # convert the dataframe to parquet in memory before writing so serialization
        # errors occur before the destination modified
        buf = io.BytesIO()
        frame.to_parquet(buf, engine='pyarrow', index=False)
        self.write(path, buf.getvalue())


def read_watermark(lake, path):
    # retreive the last successful processing timestampe so the next run can continue
    # from where the previous run stopped
    if not lake.exists(path):
        return None
    return parse_ts(json.loads(lake.read(path))['timestamp'])


def write_watermark(lake, path, value):
    # save the latest successfully processed timestamp as a JSON file. Only call this after
    # successful data writes so failed runs don't cause records to be skipped during recovery.
    lake.write(path, json.dumps({'timestamp': value.isoformat()}).encode('utf-8'))


def run(main, layer):
    # provide consistent execution, logging, and error handling all layer entry points
    try:
        main()
        log.info('%s finished successfully', layer)
    except Exception:
        log.exception('%s failed', layer)
        sys.exit(1)
