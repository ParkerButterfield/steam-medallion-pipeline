import config as cfg
from silver_utils import process
from utils import Lake, read_watermark, run


def main():
    # Recover the Silver watermark and process all unprocessed Bronze rows.
    lake = Lake()
    process(lake, read_watermark(lake, cfg.SILVER_WATERMARK))


if __name__ == '__main__':
    run(main, 'silver')
