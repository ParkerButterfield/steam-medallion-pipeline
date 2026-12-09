import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).with_name('.env'))

# GENERIC
STORAGE_ACCOUNT = os.getenv('STORAGE_ACCOUNT', '')
STORAGE_KEY = os.getenv('STORAGE_KEY', '')
# Local mode is explicit; missing Azure credentials should fail rather than silently write locally.
LOCAL_LAKE_DIR = os.getenv('LOCAL_LAKE_DIR', '')

# BRONZE
API_URL = 'https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/'
GAMES = {
    730: 'Counter-Strike 2',
    578080: 'PUBG: Battlegrounds',
    1172470: 'Apex Legends',
    359550: 'Rainbow Six Siege',
    2767030: 'Marvel Rivals',
    2357570: 'Overwatch',
    3240220: 'Grand Theft Auto V Enhanced',
    252490: 'Rust',
    553850: 'Helldivers 2',
    4356430: 'NBA 2K27',
}
INITIAL_LOOKBACK_HOURS = 24
SOURCE_LAG_MINUTES = 15
OVERLAP_MINUTES = 30
PAGE_SIZE = 100
MAX_PAGES = 500  # fail safely instead of silently truncating a backfill
REQUEST_PAUSE = 0.5
BRONZE_PREFIX = 'bronze/steam'
SOURCE_WATERMARK = 'meta/steam_to_bronze.json'

# SILVER
SILVER_PREFIX = 'silver/reviews'
SILVER_WATERMARK = 'meta/bronze_to_silver.json'

# GOLD
GOLD_LOOKBACK_DAYS = 3  # current UTC date and the two preceding dates
GOLD_PREFIX = 'gold'
EXPORT_PREFIX = 'gold/dashboard'
