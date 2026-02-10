#!/usr/bin/env python3
"""Deploy the Modal transcription application.

Usage:
    python scripts/deploy_modal.py
    python scripts/deploy_modal.py --dry-run

Deploys the Modal application so it can be invoked by the Dagster pipeline.
Requires Modal CLI authentication (`modal token new`).
"""

import argparse
import logging
import subprocess
import sys

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Deploy the Modal transcription application.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate without deploying",
    )
    args = parser.parse_args()

    if args.dry_run:
        logger.info("Dry run: validating Modal application...")
        cmd = ["modal", "run", "src.modal_compute.transcribe"]
    else:
        logger.info("Deploying Modal transcription application...")
        cmd = ["modal", "deploy", "src.modal_compute.transcribe"]

    try:
        subprocess.run(cmd, check=True)
        logger.info("Modal deployment completed successfully")
    except FileNotFoundError:
        logger.error(
            "Modal CLI not found. Install it with: pip install modal"
        )
        sys.exit(1)
    except subprocess.CalledProcessError as e:
        logger.error("Modal deployment failed with code %d", e.returncode)
        sys.exit(e.returncode)


if __name__ == "__main__":
    main()
