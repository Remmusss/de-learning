from __future__ import annotations

import importlib
import logging
import sys

JOBS = {
    "cdc_to_bronze": "pipelines.ingestion.cdc_to_bronze",
    "stream_to_bronze": "pipelines.ingestion.stream_to_bronze",
    "fx_rates": "pipelines.ingestion.fx_rates",
    "silver_cdc": "pipelines.transforms.silver_cdc",
    "silver_clickstream": "pipelines.transforms.silver_clickstream",
    "compact": "pipelines.maintenance.compact",
}


def main(argv: list[str] | None = None) -> None:
    args = sys.argv[1:] if argv is None else argv
    if not args or args[0] not in JOBS:
        raise SystemExit(f"usage: run.py <{'|'.join(JOBS)}> [job args]")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    importlib.import_module(JOBS[args[0]]).main(args[1:])


if __name__ == "__main__":
    main()
