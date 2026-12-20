#!/usr/bin/env python3
"""Check local prompt rejection with a temporary proxy and simulated upstream."""

import argparse
from demo import run

if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    run(only_limit=True)
