#!/usr/bin/env python3
"""Launch the Dagster webserver for the podcast transcription pipeline.

Usage:
    python scripts/run_pipeline.py
    python scripts/run_pipeline.py --help

This script starts the Dagster development server, making the pipeline
UI available at http://localhost:3000 by default.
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
        description="Start the Dagster webserver for the podcast pipeline.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--port",
        type=int,
        default=3000,
        help="Port for the Dagster webserver (default: 3000)",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Host to bind the webserver to (default: 127.0.0.1)",
    )
    args = parser.parse_args()

    logger.info("Starting Dagster webserver on %s:%d", args.host, args.port)
    logger.info("Pipeline UI will be available at http://%s:%d", args.host, args.port)

    try:
        subprocess.run(
            [
                sys.executable,
                "-m",
                "dagster",
                "dev",
                "-m",
                "src.orchestration.definitions",
                "--host",
                args.host,
                "--port",
                str(args.port),
            ],
            check=True,
        )
    except KeyboardInterrupt:
        logger.info("Shutting down Dagster webserver")
    except subprocess.CalledProcessError as e:
        logger.error("Dagster webserver exited with code %d", e.returncode)
        sys.exit(e.returncode)


if __name__ == "__main__":
    main()
