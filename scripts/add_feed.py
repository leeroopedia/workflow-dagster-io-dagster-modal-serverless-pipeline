#!/usr/bin/env python3
"""Validate and test an RSS feed URL before adding it to the pipeline.

Usage:
    python scripts/add_feed.py "https://changelog.com/practicalai/feed"
    python scripts/add_feed.py --help

Parses the feed, displays recent episodes, and verifies that audio
links are present -- useful for testing new feeds before configuration.
"""

import argparse
import logging

import feedparser

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Validate an RSS feed URL and preview its episodes.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("url", help="RSS feed URL to validate")
    parser.add_argument(
        "--max-entries",
        type=int,
        default=5,
        help="Maximum entries to display (default: 5)",
    )
    args = parser.parse_args()

    logger.info("Parsing RSS feed: %s", args.url)
    feed = feedparser.parse(args.url)

    if feed.bozo:
        logger.warning("Feed parsing encountered errors: %s", feed.bozo_exception)

    print(f"\nFeed Title: {feed.feed.get('title', 'Unknown')}")
    print(f"Total Entries: {len(feed.entries)}")
    print(f"ETag: {getattr(feed, 'etag', 'N/A')}")
    print("-" * 60)

    for i, entry in enumerate(feed.entries[: args.max_entries]):
        audio_links = [
            link.get("href")
            for link in getattr(entry, "links", [])
            if link.get("type") == "audio/mpeg"
        ]
        status = "AUDIO FOUND" if audio_links else "NO AUDIO"
        print(f"\n[{i + 1}] {entry.get('title', 'Untitled')}")
        print(f"    ID: {entry.get('id', 'N/A')}")
        print(f"    Published: {entry.get('published', 'N/A')}")
        print(f"    Audio: {status}")
        if audio_links:
            print(f"    URL: {audio_links[0]}")

    audio_count = sum(
        1
        for e in feed.entries
        if any(
            link.get("type") == "audio/mpeg"
            for link in getattr(e, "links", [])
        )
    )
    print(f"\n{audio_count}/{len(feed.entries)} entries have audio links")


if __name__ == "__main__":
    main()
