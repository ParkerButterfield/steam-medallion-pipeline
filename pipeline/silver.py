import config as cfg
from silver_utils import process
from utils import Lake, read_watermark, run


def main():
    # connect to the data lake and retrieve the Silver watermark
    # so only unprocessed Bronze records are cleaned and transformed
    lake = Lake()
    process(lake, read_watermark(lake, cfg.SILVER_WATERMARK))

#use the shared pipelien runner for consistent logging and error
#handling when the silver script is executed directly
if __name__ == '__main__':
    run(main, 'silver')
