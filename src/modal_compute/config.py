"""Configuration for the Modal transcription application.

Defines Whisper model specifications and directory paths used
within the Modal compute environment.
"""

import dataclasses
import logging
import pathlib


@dataclasses.dataclass
class ModelSpec:
    """Specification for a Whisper model variant.

    Args:
        name: Whisper model identifier (e.g. "base.en").
        params: Human-readable parameter count (e.g. "74M").
        relative_speed: Speed ranking (higher is faster).
    """

    name: str
    params: str
    relative_speed: int


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Create a configured logger instance.

    Args:
        name: Logger name (typically __name__).
        level: Logging level. Defaults to INFO.

    Returns:
        Configured Logger instance.
    """
    logger = logging.getLogger(name)
    handler = logging.StreamHandler()
    handler.setFormatter(
        logging.Formatter("%(levelname)s: %(asctime)s: %(name)s  %(message)s")
    )
    logger.addHandler(handler)
    logger.setLevel(level)
    return logger


# Directory paths within the Modal container
CACHE_DIR = "/cache"
RAW_AUDIO_DIR = pathlib.Path(CACHE_DIR, "raw_audio")
PODCAST_METADATA_DIR = pathlib.Path(CACHE_DIR, "podcast_metadata")
TRANSCRIPTIONS_DIR = pathlib.Path(CACHE_DIR, "transcriptions")
SEARCH_DIR = pathlib.Path(CACHE_DIR, "search")
MODEL_DIR = pathlib.Path(CACHE_DIR, "model")

# Supported Whisper model variants
SUPPORTED_WHISPER_MODELS = {
    "tiny.en": ModelSpec(name="tiny.en", params="39M", relative_speed=32),
    "base.en": ModelSpec(name="base.en", params="74M", relative_speed=16),
    "small.en": ModelSpec(name="small.en", params="244M", relative_speed=6),
    "medium.en": ModelSpec(name="medium.en", params="769M", relative_speed=2),
    "large": ModelSpec(name="large", params="1550M", relative_speed=1),
}

DEFAULT_MODEL = SUPPORTED_WHISPER_MODELS["base.en"]
