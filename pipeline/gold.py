from gold_utils import rebuild
from utils import Lake, run


def main():
    # Build dashboard tables exclusively from Silver.
    rebuild(Lake())


if __name__ == '__main__':
    run(main, 'gold')
