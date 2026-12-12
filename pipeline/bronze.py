from bronze_utils import source_window, make_session, ingest
from utils import Lake, run, log


def main():
    # Coordinate the Bronze ingestion process by connecting to Azure,
    # determine the source window, and collect raw steam reviews
    lake = Lake()
    window = source_window(lake)

    # skip ingestion if no new time window is available to avoid unncessary api requests.
    if window is None:
        log.info('No new source window yet')
        return
    log.info('Fetching %s to %s', *window)

    # use a reusable HTTP session with retry handling to retrieve
    # reviews, write them to Bronze, and update watermark

    with make_session() as session:
        ingest(lake, session, *window)

# use shared pipeline runner for consistent logging and error handling
# when the Bronze script is executed directly
if __name__ == '__main__':
    run(main, 'bronze')
