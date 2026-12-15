"""CLI entrypoint for generating or verifying the contract data dictionary."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from contract.trip_contract import (
    DEFAULT_DICTIONARY_PATH,
    check_data_dictionary,
    write_data_dictionary,
)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for generating or verifying the Markdown data dictionary."""
    parser = argparse.ArgumentParser(
        prog="python -m contract",
        description="Generate or verify docs/governance/DATA_DICTIONARY.md from the trip contract.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Exit with status 1 if the data dictionary file is missing or differs from the contract.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_DICTIONARY_PATH,
        help="Target Markdown path (defaults to docs/governance/DATA_DICTIONARY.md).",
    )
    args = parser.parse_args(argv)

    if args.check:
        if not check_data_dictionary(args.output):
            print(
                f"Data dictionary check failed: {args.output} is missing or out of sync. "
                "Run `python -m contract` to regenerate.",
                file=sys.stderr,
            )
            return 1
        return 0

    write_data_dictionary(args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
