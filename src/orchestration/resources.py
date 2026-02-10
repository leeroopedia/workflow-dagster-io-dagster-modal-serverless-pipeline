"""Dagster resource definitions for external services.

Configures connections to Cloudflare R2 (S3-compatible), Modal compute,
and OpenAI API. Resources are shared across all pipeline instances.
"""

from pathlib import Path

import dagster as dg
from dagster_aws.s3 import S3Resource
from dagster_modal import ModalClient
from dagster_openai import OpenAIResource


def build_resources() -> dict[str, object]:
    """Build the shared resource definitions for the pipeline.

    Returns:
        Dictionary mapping resource keys to configured resource instances.
    """
    return {
        "s3": S3Resource(
            endpoint_url=dg.EnvVar("CLOUDFLARE_R2_API"),
            aws_access_key_id=dg.EnvVar("CLOUDFLARE_R2_ACCESS_KEY_ID"),
            aws_secret_access_key=dg.EnvVar("CLOUDFLARE_R2_SECRET_ACCESS_KEY"),
            region_name="auto",
        ),
        "modal": ModalClient(
            project_directory=Path(__file__).parent.parent / "modal_compute"
        ),
        "openai": OpenAIResource(api_key=dg.EnvVar("OPENAI_API_KEY")),
    }
