"""Manual schema bootstrap entrypoint.

Usage, from the repository root (needs the Lakebase settings the app uses):
    python app/scripts/bootstrap_schema.py
    python app/scripts/bootstrap_schema.py --help
"""

import argparse
import logging
import os
import sys

# The script lives in app/scripts; the `backend` and `src` packages live in app/.
_APP_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _APP_DIR not in sys.path:
    sys.path.insert(0, _APP_DIR)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(
        description="Create or upgrade the app schema in Lakebase (idempotent). Connects to the database."
    )
    parser.parse_args(argv)

    from backend.schema import ensure_schema

    ensure_schema()
    print("Schema bootstrap completed.")


if __name__ == "__main__":
    main()
