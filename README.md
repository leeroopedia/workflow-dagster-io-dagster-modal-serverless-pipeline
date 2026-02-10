# Serverless Podcast Transcription Pipeline

> Automatically detect new podcast episodes, transcribe them on serverless GPUs, and receive AI-generated summaries via email.

## Overview

### What is this?

A production-ready pipeline that monitors podcast RSS feeds, transcribes new episodes using OpenAI's Whisper speech-to-text model running on Modal's serverless infrastructure, then generates concise summaries with GPT-4 and delivers them by email. The entire workflow is orchestrated by Dagster, giving you full visibility into every step.

### Why use this?

Manually listening to podcasts or reading transcripts is time-consuming. This pipeline automates the entire workflow: detection, transcription, summarization, and notification. By running Whisper on Modal's serverless GPUs, you avoid provisioning or managing any GPU infrastructure -- compute scales to zero when idle and spins up on demand.

### When to use this?

Use this pipeline when you want to:
- Stay on top of multiple podcast feeds without listening to every episode
- Build a searchable archive of podcast transcriptions
- Get AI summaries of long-form audio content delivered to your inbox
- Process any audio workload that needs GPU compute but shouldn't require permanent infrastructure

**Example use cases:**
- Media monitoring teams tracking industry podcasts
- Researchers building corpora from audio sources
- Content teams repurposing podcast material into written form
- Anyone wanting automated podcast-to-text with summaries

---

## Quick Start

### Prerequisites

- Python 3.10+
- A [Modal](https://modal.com) account (free tier available)
- An [OpenAI API key](https://platform.openai.com/api-keys)
- A [Cloudflare R2](https://www.cloudflare.com/products/r2/) bucket (S3-compatible storage)
- Gmail account with an [App Password](https://myaccount.google.com/apppasswords) (for email notifications)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-dagster-io-dagster-modal-serverless-pipeline.git
cd workflow-dagster-io-dagster-modal-serverless-pipeline
pip install -r requirements.txt
```

### Configure Environment

```bash
cp config/.env.example .env
# Edit .env with your actual credentials
```

Required environment variables:

| Variable | Description |
|----------|-------------|
| `CLOUDFLARE_R2_API` | R2 endpoint URL (`https://<account-id>.r2.cloudflarestorage.com`) |
| `CLOUDFLARE_R2_ACCESS_KEY_ID` | R2 access key |
| `CLOUDFLARE_R2_SECRET_ACCESS_KEY` | R2 secret key |
| `OPENAI_API_KEY` | OpenAI API key |
| `GMAIL_USER` | Gmail address for sending summaries |
| `GMAIL_APP_PASSWORD` | Gmail app password |
| `SUMMARY_RECIPIENT_EMAIL` | Email address to receive summaries |

### Authenticate with Modal

```bash
modal token new
```

### Run the Pipeline

```bash
python scripts/run_pipeline.py
```

The Dagster UI will be available at `http://localhost:3000`. The RSS sensors will automatically start polling for new episodes.

---

## Project Structure

```
workflow-dagster-io-dagster-modal-serverless-pipeline/
├── README.md
├── requirements.txt
├── setup.py
├── config/
│   ├── .env.example              # Environment variable template
│   └── pipeline_config.yaml      # Feed and processing configuration
├── src/
│   ├── orchestration/            # Dagster pipeline definitions
│   │   ├── constants.py          # Shared constants (polling interval, bucket name)
│   │   ├── resources.py          # Resource configs (R2, Modal, OpenAI)
│   │   ├── pipeline_factory.py   # Factory creating per-feed asset pipelines
│   │   └── definitions.py        # Top-level Dagster entry point
│   ├── modal_compute/            # Modal serverless application
│   │   ├── config.py             # Whisper model specs and paths
│   │   └── transcribe.py         # Audio splitting + Whisper transcription
│   └── utils/                    # Shared utilities
│       ├── file_helpers.py       # S3/R2 operations, downloads, sanitization
│       └── summarize.py          # OpenAI-powered text summarization
├── scripts/
│   ├── run_pipeline.py           # Start the Dagster webserver
│   ├── deploy_modal.py           # Deploy the Modal application
│   └── add_feed.py               # Validate and preview an RSS feed
├── tests/
│   └── test_utils.py             # Unit tests for utility functions
└── .gitignore
```

**Why this structure?** The pipeline has two distinct runtime environments: the Dagster orchestrator (`orchestration/`) and the Modal compute worker (`modal_compute/`). Separating them reflects the actual deployment boundary -- the orchestration code runs on your server while the Modal code runs on Modal's infrastructure. Shared utilities live in `utils/` to avoid duplication.

---

## Configuration

### RSS Feeds

Feeds are defined in `src/orchestration/definitions.py`. To add a new feed:

1. Validate it first:
   ```bash
   python scripts/add_feed.py "https://example.com/feed.xml"
   ```

2. Add it to the `DEFAULT_FEEDS` list:
   ```python
   RSSFeedDefinition(
       name="my_podcast",
       url="https://example.com/feed.xml",
       max_backfill_size=3,  # Process up to 3 past episodes on first run
   )
   ```

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `polling_interval_seconds` | How often sensors check for new episodes | `600` (10 min) |
| `max_backfill_size` | Max past episodes to process on first sensor run | `1` |
| `R2_BUCKET_NAME` | Cloudflare R2 bucket for staging files | `dagster-modal-demo` |
| Whisper `model_name` | Whisper model variant (`tiny.en`, `base.en`, `small.en`, `medium.en`, `large`) | `base.en` |
| Summarization `model` | OpenAI model for summary generation | `gpt-4-turbo` |

### Whisper Model Options

| Model | Parameters | Relative Speed | Quality |
|-------|-----------|---------------|---------|
| `tiny.en` | 39M | 32x | Low |
| `base.en` | 74M | 16x | Good |
| `small.en` | 244M | 6x | Better |
| `medium.en` | 769M | 2x | High |
| `large` | 1550M | 1x | Highest |

---

## Detailed Usage

### How the Pipeline Works

```
RSS Feed → Sensor detects new episode (etag-based)
    ↓
Audio Download → Stages MP3 to Cloudflare R2
    ↓
GPU Transcription → Modal runs Whisper (parallel segment processing)
    ↓
Summary + Email → GPT-4 summarizes transcript, emails result
```

**Step 1: RSS Feed Monitoring**
A Dagster sensor polls each configured RSS feed every 10 minutes. It tracks the feed's `etag` header to efficiently detect new content without re-processing old episodes. Each new episode triggers an independent pipeline run.

**Step 2: Audio Download**
The audio file URL is extracted from the RSS entry and downloaded to Cloudflare R2 object storage. R2 acts as the shared filesystem between Dagster and Modal -- both environments can access it.

**Step 3: GPU Transcription**
Dagster invokes the Modal application via Dagster Pipes (`ModalClient`). The Modal function:
1. Splits the audio into segments at silence boundaries using ffmpeg
2. Transcribes each segment in parallel using OpenAI Whisper
3. Combines segment transcriptions into a single JSON output
4. Reports materialization metadata back to Dagster through the Pipes protocol

**Step 4: Summary and Notification**
The transcription text is sent to OpenAI's GPT-4 for summarization. Long transcripts are chunked into token-bounded pieces and summarized independently. The summary is stored in R2 and emailed to the configured recipient.

### Factory Pattern

The pipeline uses a factory pattern (`rss_pipeline_factory`) that creates a complete set of assets, a job, and a sensor for each RSS feed. This keeps the code DRY while producing distinct lineages per feed in the Dagster asset graph.

### Scripts

```bash
# Start the Dagster webserver
python scripts/run_pipeline.py --port 3000

# Deploy the Modal application
python scripts/deploy_modal.py

# Validate a new RSS feed before adding it
python scripts/add_feed.py "https://example.com/podcast/feed"
```

---

## Development

### Running Tests

```bash
pytest tests/
```

### Code Style

This project follows standard Python conventions:
- Type hints on all function signatures
- Docstrings following Google style
- Formatted with `ruff`

---

## Architecture

```
┌─────────────────────────────────────┐
│           Dagster (Orchestrator)     │
│                                     │
│  Sensor → Audio DL → Summary → Email│
│              │                      │
│              │ Dagster Pipes         │
│              ▼                      │
│  ┌─────────────────────────┐        │
│  │   Modal (Serverless)    │        │
│  │                         │        │
│  │  Whisper Transcription  │        │
│  │  (parallel segments)    │        │
│  └─────────────────────────┘        │
│              │                      │
│              ▼                      │
│     Cloudflare R2 (Storage)         │
│     ├── data/<episode>.mp3          │
│     ├── data/<episode>.json         │
│     └── data/<episode>-summary.txt  │
└─────────────────────────────────────┘
```

---

## References

- [Dagster Modal Pipeline Example](https://docs.dagster.io/examples/full-pipelines/modal) - Original tutorial
- [Dagster Documentation](https://docs.dagster.io) - Orchestration framework
- [Modal Documentation](https://modal.com/docs) - Serverless compute platform
- [OpenAI Whisper](https://github.com/openai/whisper) - Speech-to-text model
- [Dagster Pipes](https://docs.dagster.io/guides/build/external-pipelines) - Cross-environment execution
- [Video Walkthrough](https://www.youtube.com/watch?v=z_4KBYsyjks&t=50s) - YouTube demo of this pipeline

---

## License

MIT
