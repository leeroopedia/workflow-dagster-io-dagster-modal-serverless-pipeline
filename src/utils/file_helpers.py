"""File and S3/R2 utility functions.

Provides helpers for downloading audio, checking object existence in
S3-compatible storage, sanitizing filenames, and computing human-readable
file sizes.
"""

import re
import urllib.request
from typing import Optional

from botocore.exceptions import ClientError

from src.orchestration.constants import DATA_PATH

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/89.0.4389.82 Safari/537.36"
)


def download_transcript_if_exists(entry: dict) -> Optional[str]:
    """Download a full-text transcript if one is attached to the RSS entry.

    Args:
        entry: An entry dict from feedparser.

    Returns:
        Transcript text if available, otherwise None.
    """
    if transcript := entry.get("podcast_transcript"):
        if transcript_url := transcript.get("url"):
            with urllib.request.urlopen(transcript_url) as response:
                return response.read().decode("utf-8")
    return None


def download_bytes(url: str) -> bytes:
    """Download raw bytes from a URL.

    Args:
        url: The URL to download from.

    Returns:
        The downloaded content as bytes.
    """
    request = urllib.request.Request(
        url,
        headers={"User-Agent": BROWSER_USER_AGENT},
    )
    with urllib.request.urlopen(request) as response:
        return response.read()


def sanitize(text: str, lower: bool = True) -> str:
    """Convert text into a safe filename-compatible string.

    Args:
        text: Raw text to sanitize.
        lower: Whether to lowercase the result.

    Returns:
        Sanitized string safe for use as a filename or partition key.
    """
    text = re.sub(r"[^a-zA-Z\d]", "_", text)
    text = re.sub(r"_+", "_", text)
    if lower:
        text = text.lower()
    return text


def file_size(len_bytes: int, suffix: str = "B") -> str:
    """Format a byte count as a human-readable string.

    Args:
        len_bytes: Number of bytes.
        suffix: Unit suffix (default "B").

    Returns:
        Human-readable size string (e.g. "12.3MiB").
    """
    for unit in ["", "Ki", "Mi", "Gi", "Ti", "Pi", "Ei", "Zi"]:
        if abs(len_bytes) < 1024.0:
            return f"{len_bytes:3.1f}{unit}{suffix}"
        len_bytes /= 1024.0
    return f"{len_bytes:.1f}Yi{suffix}"


def get_entry_audio_url(entry: dict) -> str:
    """Extract the audio file URL from an RSS feed entry.

    Args:
        entry: An entry from feedparser with a `links` attribute.

    Returns:
        URL of the first audio/mpeg link.

    Raises:
        ValueError: If no audio link is found.
    """
    audio_hrefs = [
        link.get("href")
        for link in entry.links
        if link.get("type") == "audio/mpeg"
    ]
    if audio_hrefs:
        return audio_hrefs[0]
    raise ValueError(f"No audio/mpeg link found in entry: {entry.get('id', 'unknown')}")


def object_exists(s3: object, bucket: str, key: str) -> bool:
    """Check whether an object exists in an S3/R2 bucket.

    Args:
        s3: A boto3 S3 client instance.
        bucket: The bucket name.
        key: The object key.

    Returns:
        True if the object exists, False otherwise.
    """
    try:
        s3.head_object(Bucket=bucket, Key=key)  # type: ignore[attr-defined]
        return True
    except ClientError:
        return False


def get_destination(partition_key: str) -> str:
    """Build the R2 object key for a podcast episode's MP3 file.

    Args:
        partition_key: The partition key identifying the episode.

    Returns:
        Object key string (e.g. "data/episode_name.mp3").
    """
    return f"{DATA_PATH}/{partition_key}.mp3"
