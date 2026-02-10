"""Shared constants for the podcast pipeline."""

# Sensor polling interval: check RSS feeds every 10 minutes
DEFAULT_POLLING_INTERVAL: int = 10 * 60

# Cloudflare R2 bucket for staging audio, transcriptions, and summaries
R2_BUCKET_NAME: str = "dagster-modal-demo"

# Default data prefix within the R2 bucket
DATA_PATH: str = "data"
