"""Modal application for transcribing podcast audio with OpenAI Whisper.

This module defines Modal functions that:
1. Split audio into segments based on silence detection
2. Transcribe each segment in parallel using Whisper
3. Combine results and write a JSON transcription file

The entry point (`main`) integrates with Dagster Pipes to receive
parameters and report materialization metadata back to Dagster.

Usage:
    modal run modal_compute.transcribe
"""

import json
import os
import pathlib
import re
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import modal

from . import config

logger = config.get_logger(__name__)


class Segment(TypedDict):
    """A transcription segment with text and time boundaries."""

    text: str
    start: float
    end: float


# ── Modal App Image ────────────────────────────────────────────────────

app_image = (
    modal.Image.debian_slim(python_version="3.10")
    .apt_install("git", "ffmpeg")
    .pip_install(
        "git+https://github.com/openai/whisper.git",
        "dacite",
        "jiwer",
        "ffmpeg-python",
        "gql[all]~=3.0.0a5",
        "python-multipart~=0.0.9",
        "pandas",
        "loguru==0.6.0",
        "torchaudio==2.1.0",
        "python-dotenv",
    )
    .pip_install("ffmpeg-python")
)

app = modal.App("whisper-pod-transcriber", image=app_image)

# ── R2 Cloud Bucket Mount ──────────────────────────────────────────────

cloud_bucket_mount = modal.CloudBucketMount(
    "dagster-modal-demo",
    bucket_endpoint_url=os.environ.get("CLOUDFLARE_R2_API"),
    secret=modal.Secret.from_dict(
        {
            "AWS_ACCESS_KEY_ID": os.environ.get(
                "CLOUDFLARE_R2_ACCESS_KEY_ID", ""
            ),
            "AWS_SECRET_ACCESS_KEY": os.environ.get(
                "CLOUDFLARE_R2_SECRET_ACCESS_KEY", ""
            ),
            "AWS_REGION": "auto",
        }
    ),
)


# ── Audio Splitting ────────────────────────────────────────────────────


def split_silences(
    path: str,
    min_segment_length: float = 30.0,
    min_silence_length: float = 1.0,
) -> Iterator[tuple[float, float]]:
    """Split an audio file into contiguous chunks at silence boundaries.

    Uses ffmpeg's silencedetect filter to find natural break points.

    Args:
        path: Path to the audio file.
        min_segment_length: Minimum segment duration in seconds.
        min_silence_length: Minimum silence duration to detect.

    Yields:
        Tuples of (start_seconds, end_seconds) for each segment.
    """
    import ffmpeg

    silence_end_re = re.compile(
        r" silence_end: (?P<end>[0-9]+(\.?[0-9]*))"
        r" \| silence_duration: (?P<dur>[0-9]+(\.?[0-9]*))"
    )

    metadata = ffmpeg.probe(path)
    duration = float(metadata["format"]["duration"])

    reader = (
        ffmpeg.input(str(path))
        .filter("silencedetect", n="-10dB", d=min_silence_length)
        .output("pipe:", format="null")
        .run_async(pipe_stderr=True)
    )

    cur_start = 0.0
    num_segments = 0

    while True:
        line = reader.stderr.readline().decode("utf-8")
        if not line:
            break
        match = silence_end_re.search(line)
        if match:
            silence_end = float(match.group("end"))
            silence_dur = float(match.group("dur"))
            split_at = silence_end - (silence_dur / 2)

            if (split_at - cur_start) < min_segment_length:
                continue

            yield cur_start, split_at
            cur_start = split_at
            num_segments += 1

    if duration > cur_start:
        yield cur_start, duration
        num_segments += 1

    logger.info(f"Split {path} into {num_segments} segments")


# ── Transcription Functions ────────────────────────────────────────────


@app.function(
    image=app_image,
    cpu=2,
    timeout=400,
    volumes={"/mount": cloud_bucket_mount},
)
def transcribe_segment(
    start: float,
    end: float,
    audio_filepath: pathlib.Path,
    model: config.ModelSpec,
) -> dict:
    """Transcribe a single audio segment using Whisper.

    Args:
        start: Segment start time in seconds.
        end: Segment end time in seconds.
        audio_filepath: Path to the full audio file.
        model: Whisper model specification to use.

    Returns:
        Whisper transcription result dict with text and segments.
    """
    import tempfile
    import time

    import ffmpeg
    import torch
    import whisper  # type: ignore

    t0 = time.time()
    with tempfile.NamedTemporaryFile(suffix=".mp3") as f:
        (
            ffmpeg.input(str(audio_filepath))
            .filter("atrim", start=start, end=end)
            .output(f.name)
            .overwrite_output()
            .run(quiet=True)
        )

        use_gpu = torch.cuda.is_available()
        device = "cuda" if use_gpu else "cpu"
        whisper_model = whisper.load_model(
            model.name, device=device, download_root=config.MODEL_DIR
        )
        result = whisper_model.transcribe(f.name, language="en", fp16=use_gpu)

    elapsed = time.time() - t0
    logger.info(
        f"Transcribed segment {start:.2f} to {end:.2f} "
        f"({end - start:.2f}s duration) in {elapsed:.2f} seconds."
    )

    # Adjust segment offsets to absolute time
    for segment in result["segments"]:
        segment["start"] += start
        segment["end"] += start

    return result


@app.function(
    image=app_image,
    timeout=900,
    volumes={"/mount": cloud_bucket_mount},
)
def transcribe_episode(
    audio_file: pathlib.Path,
    result_path: pathlib.Path,
    model: config.ModelSpec,
    force: bool = False,
) -> None:
    """Transcribe a full podcast episode by splitting and parallelizing.

    Splits the audio into segments at silence boundaries, transcribes
    each segment in parallel via Modal's starmap, then combines results.

    Args:
        audio_file: Path to the audio file on the mounted R2 bucket.
        result_path: Path to write the JSON transcription output.
        model: Whisper model specification.
        force: If True, re-transcribe even if output already exists.
    """
    if not audio_file.exists():
        raise FileNotFoundError(f"Audio file not found: {audio_file}")

    if os.path.exists(result_path) and not force:
        logger.info("Transcript already exists, skipping...")
        return

    segment_gen = split_silences(str(audio_file))

    output_text = ""
    output_segments: list[dict] = []
    for result in transcribe_segment.starmap(
        segment_gen, kwargs=dict(audio_filepath=audio_file, model=model)
    ):
        output_text += result["text"]
        output_segments += result["segments"]

    transcription = {
        "text": output_text,
        "segments": output_segments,
        "language": "en",
    }

    logger.info(f"Writing transcription to {result_path}")
    with open(result_path, "w") as f:
        json.dump(transcription, f, indent=4)


# ── Dagster Pipes Entry Point ──────────────────────────────────────────


@app.local_entrypoint()
def main() -> None:
    """Entry point invoked by Dagster via the ModalClient.

    Receives the audio file path through Dagster Pipes extras,
    runs transcription on Modal, and reports materialization metadata
    back to Dagster.
    """
    from dagster_pipes import open_dagster_pipes

    model = config.DEFAULT_MODEL

    with open_dagster_pipes() as context:
        audio_path = context.extras.get("audio_file_path")
        if not audio_path:
            raise ValueError("Missing `audio_file_path` in Dagster Pipes extras")

        audio_path = "/mount/" + audio_path
        transcription_path = audio_path.replace(".mp3", ".json")

        transcribe_episode.remote(
            audio_file=Path(audio_path),
            result_path=Path(transcription_path),
            model=model,
        )

        context.report_asset_materialization(
            metadata={
                "audio_file": audio_path,
                "transcription_file": transcription_path,
            }
        )
