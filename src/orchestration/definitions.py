"""Top-level Dagster definitions that wire feeds, resources, and pipelines together.

This module is the entry point for `dg dev`. It reads feed configurations,
creates a pipeline per feed via the factory, and merges them into a single
Definitions object with shared resources.
"""

import dagster as dg

from src.orchestration.pipeline_factory import RSSFeedDefinition, rss_pipeline_factory
from src.orchestration.resources import build_resources


# Default feeds to monitor
DEFAULT_FEEDS = [
    RSSFeedDefinition(
        name="practical_ai",
        url="https://changelog.com/practicalai/feed",
    ),
    RSSFeedDefinition(
        name="comedy_bang_bang",
        url="https://feeds.simplecast.com/byb4nhvN",
    ),
    RSSFeedDefinition(
        name="talk_tuah",
        url="https://feeds.simplecast.com/lHFdU_33",
    ),
]


def build_definitions(
    feeds: list[RSSFeedDefinition] | None = None,
) -> dg.Definitions:
    """Build the complete Dagster Definitions from feed configs.

    Args:
        feeds: List of RSS feed definitions. Defaults to DEFAULT_FEEDS.

    Returns:
        Merged Definitions object containing all pipelines and shared resources.
    """
    if feeds is None:
        feeds = DEFAULT_FEEDS

    pipeline_defs = [rss_pipeline_factory(feed) for feed in feeds]
    resource_defs = dg.Definitions(resources=build_resources())

    return dg.Definitions.merge(resource_defs, *pipeline_defs)


defs = build_definitions()
