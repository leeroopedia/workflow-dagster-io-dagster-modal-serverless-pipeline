"""Modal serverless compute functions for audio transcription.

This package runs on Modal's infrastructure with access to GPUs.
It receives audio file paths from Dagster Pipes and produces
JSON transcription files using OpenAI's Whisper model.
"""
