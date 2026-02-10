"""Factory for creating per-feed podcast processing pipelines.

Each RSS feed gets its own set of assets (audio, transcript, summary, email),
a job tying them together, and a sensor that monitors the feed for new episodes.
The factory pattern keeps pipeline logic DRY while producing distinct lineages
per feed in the Dagster asset graph.
"""

import json
import os
from dataclasses import dataclass

import dagster as dg
import feedparser
import yagmail
from dagster_aws.s3 import S3Resource
from dagster_modal import ModalClient
from dagster_openai import OpenAIResource

from src.orchestration.constants import DEFAULT_POLLING_INTERVAL, R2_BUCKET_NAME
from src.utils.file_helpers import (
    download_bytes,
    file_size,
    get_destination,
    get_entry_audio_url,
    object_exists,
    sanitize,
)
from src.utils.summarize import summarize


@dataclass
class RSSFeedDefinition:
    """Definition of a single RSS feed to monitor.

    Args:
        name: Unique identifier for the feed (used in asset/sensor names).
        url: RSS feed URL to poll.
        max_backfill_size: Maximum number of episodes to process on first run.
    """

    name: str
    url: str
    max_backfill_size: int = 1


def rss_pipeline_factory(feed_definition: RSSFeedDefinition) -> dg.Definitions:
    """Create a complete Dagster pipeline for a single podcast feed.

    Produces four assets (audio download, transcription, summary, email),
    one job, and one sensor, all scoped to the given feed.

    Args:
        feed_definition: Configuration for the target RSS feed.

    Returns:
        A Definitions object containing all pipeline components for this feed.
    """
    rss_entry_partition = dg.DynamicPartitionsDefinition(
        name=f"{feed_definition.name}_entry"
    )

    class AudioRunConfig(dg.Config):
        audio_file_url: str

    audio_asset_name = f"{feed_definition.name}_audio"

    # ── Asset 1: Download podcast audio to R2 ──────────────────────────

    @dg.asset(
        name=audio_asset_name,
        partitions_def=rss_entry_partition,
        compute_kind="python",
    )
    def _podcast_audio(
        context: dg.AssetExecutionContext,
        config: AudioRunConfig,
        s3: S3Resource,
    ) -> dg.MaterializeResult:
        """Download podcast audio from the RSS feed and upload to R2."""
        context.log.info("Downloading audio file %s", config.audio_file_url)
        audio_key = get_destination(context.partition_key)
        metadata: dict[str, str] = {}

        if object_exists(s3.get_client(), bucket=R2_BUCKET_NAME, key=audio_key):
            context.log.info("Audio file already exists, skipping download")
            metadata["status"] = "cached"
            metadata["key"] = audio_key
        else:
            audio_bytes = download_bytes(config.audio_file_url)
            s3.get_client().put_object(
                Body=audio_bytes, Bucket=R2_BUCKET_NAME, Key=audio_key
            )
            metadata["status"] = "uploaded"
            metadata["size"] = file_size(len(audio_bytes))

        return dg.MaterializeResult(metadata=metadata)

    # ── Asset 2: Transcribe audio via Modal + Whisper ──────────────────

    @dg.asset(
        name=f"{feed_definition.name}_transcript",
        partitions_def=rss_entry_partition,
        deps=[_podcast_audio],
        compute_kind="modal",
    )
    def _podcast_transcription(
        context: dg.AssetExecutionContext,
        modal: ModalClient,
        s3: S3Resource,
    ) -> dg.MaterializeResult:
        """Transcribe podcast audio using OpenAI Whisper on Modal."""
        context.log.info("Starting transcription for %s", context.partition_key)
        audio_key = get_destination(context.partition_key)
        transcription_key = audio_key.replace(".mp3", ".json")

        if object_exists(
            s3.get_client(), bucket=R2_BUCKET_NAME, key=transcription_key
        ):
            return dg.MaterializeResult(metadata={"status": "cached"})

        # Forward R2 credentials to the Modal environment
        included_env_vars = [
            "CLOUDFLARE_R2_API",
            "CLOUDFLARE_R2_ACCESS_KEY_ID",
            "CLOUDFLARE_R2_SECRET_ACCESS_KEY",
        ]
        env = {k: v for k, v in os.environ.items() if k in included_env_vars}

        return modal.run(
            func_ref="modal_compute.transcribe",
            context=context,
            env=env,
            extras={"audio_file_path": audio_key},
        ).get_materialize_result()

    # ── Asset 3: Summarize transcription via OpenAI ────────────────────

    @dg.asset(
        name=f"{feed_definition.name}_summary",
        partitions_def=rss_entry_partition,
        deps=[_podcast_transcription],
        compute_kind="openai",
    )
    def _podcast_summary(
        context: dg.AssetExecutionContext,
        s3: S3Resource,
        openai: OpenAIResource,
    ) -> dg.MaterializeResult:
        """Generate a concise summary of the podcast transcription."""
        audio_key = get_destination(context.partition_key)
        transcription_key = audio_key.replace(".mp3", ".json")
        summary_key = audio_key.replace(".mp3", "-summary.txt")

        if object_exists(s3.get_client(), bucket=R2_BUCKET_NAME, key=summary_key):
            return dg.MaterializeResult(
                metadata={"summary": "cached", "summary_key": summary_key}
            )

        response = s3.get_client().get_object(
            Bucket=R2_BUCKET_NAME, Key=transcription_key
        )
        data = json.loads(response.get("Body").read())

        with openai.get_client(context) as client:
            summary_text = summarize(client, data.get("text"))

        s3.get_client().put_object(
            Body=summary_text.encode("utf-8"),
            Bucket=R2_BUCKET_NAME,
            Key=summary_key,
        )
        return dg.MaterializeResult(
            metadata={"summary": summary_text, "summary_key": summary_key}
        )

    # ── Asset 4: Email the summary ─────────────────────────────────────

    @dg.asset(
        name=f"{feed_definition.name}_email",
        partitions_def=rss_entry_partition,
        deps=[_podcast_summary],
        compute_kind="python",
    )
    def _podcast_email(
        context: dg.AssetExecutionContext,
        s3: S3Resource,
    ) -> dg.MaterializeResult:
        """Send the podcast summary via email using Gmail SMTP."""
        audio_key = get_destination(context.partition_key)
        summary_key = audio_key.replace(".mp3", "-summary.txt")

        context.log.info("Reading summary from %s", summary_key)
        response = s3.get_client().get_object(
            Bucket=R2_BUCKET_NAME, Key=summary_key
        )
        summary_text = response.get("Body").read().decode("utf-8")

        yag = yagmail.SMTP(
            os.environ.get("GMAIL_USER"),
            os.environ.get("GMAIL_APP_PASSWORD"),
        )
        recipient = os.environ.get("SUMMARY_RECIPIENT_EMAIL")

        yag.send(
            to=recipient,
            subject=f"Podcast Summary: {context.partition_key}",
            contents=f"""
                <h1>Podcast Summary</h1>
                <h2>{context.partition_key}</h2>
                <div>{summary_text}</div>
            """,
        )

        return dg.MaterializeResult(
            metadata={
                "summary": summary_text,
                "summary_key": summary_key,
                "recipient": recipient,
            }
        )

    # ── Job & Sensor ───────────────────────────────────────────────────

    job_name = f"{feed_definition.name}_job"
    _job = dg.define_asset_job(
        name=job_name,
        selection=dg.AssetSelection.assets(
            _podcast_audio,
            _podcast_transcription,
            _podcast_summary,
            _podcast_email,
        ),
        partitions_def=rss_entry_partition,
    )

    @dg.sensor(
        name=f"rss_sensor_{feed_definition.name}",
        minimum_interval_seconds=DEFAULT_POLLING_INTERVAL,
        default_status=dg.DefaultSensorStatus.RUNNING,
        job=_job,
    )
    def _sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult:
        """Poll the RSS feed and trigger runs for new episodes."""
        etag = context.cursor
        context.log.info("Querying feed with cursor etag: %s", etag)
        feed = feedparser.parse(feed_definition.url, etag=etag)

        num_entries = len(feed.entries)
        context.log.info("Total entries found: %s", num_entries)

        if num_entries > feed_definition.max_backfill_size:
            context.log.info(
                "Truncating entries to %s", feed_definition.max_backfill_size
            )
            entries = feed.entries[: feed_definition.max_backfill_size]
        else:
            entries = feed.entries

        partition_key_audio_files = [
            (sanitize(entry.id), get_entry_audio_url(entry)) for entry in entries
        ]

        return dg.SensorResult(
            run_requests=[
                dg.RunRequest(
                    partition_key=partition_key,
                    run_config=dg.RunConfig(
                        ops={
                            audio_asset_name: AudioRunConfig(
                                audio_file_url=audio_file_url
                            )
                        }
                    ),
                )
                for (partition_key, audio_file_url) in partition_key_audio_files
            ],
            dynamic_partitions_requests=[
                rss_entry_partition.build_add_request(
                    [key for (key, _) in partition_key_audio_files]
                )
            ],
            cursor=feed.etag,
        )

    return dg.Definitions(
        assets=[
            _podcast_audio,
            _podcast_transcription,
            _podcast_summary,
            _podcast_email,
        ],
        jobs=[_job],
        sensors=[_sensor],
    )
