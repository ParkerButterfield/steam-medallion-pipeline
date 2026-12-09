from bronze_utils import source_window, make_session, ingest
from utils import Lake, run, log


def main():
    # Connect, establish a bounded source window, then ingest and commit it.
    lake = Lake()
    window = source_window(lake)
    if window is None:
        log.info('No new source window yet')
        return
    log.info('Fetching %s to %s', *window)
    with make_session() as session:
        ingest(lake, session, *window)


if __name__ == '__main__':
    run(main, 'bronze')
