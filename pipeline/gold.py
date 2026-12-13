# Import the function that rebuilds the gold (dashboard) tables
# from the Silver layer.
from gold_utils import rebuild

# Import the shared helpers:
#   Lake - handle for accessing the data lake (Bronze/Silver/Gold layers)
#   run  - wrapper that executes a job function and runs it under a given job name
from utils import Lake, run


def main():
    """Define the gold-layer job that produces the dashboard tables."""
    # Build dashboard tables exclusively from Silver.
    # A Lake instance is created and passed to rebuild(), which reads from
    # Silver and writes the refreshed dashboard tables to Gold.
    rebuild(Lake())


# Only run the job when this file is executed directly (e.g. `python gold.py`),
# not when it is imported as a module by another script.
if __name__ == '__main__':
    # Execute main() through the run() wrapper, tagging the job as 'gold'.
    run(main, 'gold')
