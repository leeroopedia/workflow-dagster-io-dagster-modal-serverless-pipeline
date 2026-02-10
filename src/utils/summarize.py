"""Text summarization using OpenAI's chat completion API.

Splits long transcription text into token-bounded chunks and
summarizes each chunk. Based on the OpenAI cookbook approach:
https://cookbook.openai.com/examples/summarizing_long_documents
"""

import logging
from typing import Optional

import tiktoken
from openai import Client

logger = logging.getLogger(__name__)


def get_chat_completion(
    client: Client,
    messages: list[dict[str, str]],
    model: str = "gpt-4-turbo",
) -> str:
    """Call the OpenAI chat completion API.

    Args:
        client: An authenticated OpenAI client.
        messages: Chat message history.
        model: Model identifier.

    Returns:
        The assistant's response text.
    """
    response = client.chat.completions.create(
        model=model,
        messages=messages,
        temperature=0,
    )
    return response.choices[0].message.content


def tokenize(text: str) -> list[int]:
    """Tokenize text using the GPT-4 tokenizer.

    Args:
        text: Input text to tokenize.

    Returns:
        List of token IDs.
    """
    encoding = tiktoken.encoding_for_model("gpt-4-turbo")
    return encoding.encode(text)


def chunk_on_delimiter(
    input_string: str, max_tokens: int, delimiter: str
) -> list[str]:
    """Split text into token-bounded chunks at delimiter boundaries.

    Args:
        input_string: Text to split.
        max_tokens: Maximum tokens per chunk.
        delimiter: Delimiter to split on (e.g. ".").

    Returns:
        List of text chunks, each within the token budget.
    """
    chunks = input_string.split(delimiter)
    combined_chunks, _, dropped_chunk_count = combine_chunks_with_no_minimum(
        chunks, max_tokens, chunk_delimiter=delimiter, add_ellipsis_for_overflow=True
    )
    if dropped_chunk_count > 0:
        logger.info(f"{dropped_chunk_count} chunks were dropped due to overflow")
    combined_chunks = [f"{chunk}{delimiter}" for chunk in combined_chunks]
    return combined_chunks


def combine_chunks_with_no_minimum(
    chunks: list[str],
    max_tokens: int,
    chunk_delimiter: str = "\n\n",
    header: Optional[str] = None,
    add_ellipsis_for_overflow: bool = False,
) -> tuple[list[str], list[list[int]], int]:
    """Combine small text chunks into larger ones up to a token limit.

    Args:
        chunks: List of text fragments to combine.
        max_tokens: Maximum tokens per combined chunk.
        chunk_delimiter: Delimiter to join chunks with.
        header: Optional header prepended to each combined chunk.
        add_ellipsis_for_overflow: Add "..." for oversized chunks.

    Returns:
        Tuple of (combined_chunks, chunk_indices, dropped_count).
    """
    dropped_chunk_count = 0
    output: list[str] = []
    output_indices: list[list[int]] = []
    candidate: list[str] = [] if header is None else [header]
    candidate_indices: list[int] = []

    for chunk_i, chunk in enumerate(chunks):
        chunk_with_header = [chunk] if header is None else [header, chunk]
        if len(tokenize(chunk_delimiter.join(chunk_with_header))) > max_tokens:
            if (
                add_ellipsis_for_overflow
                and len(tokenize(chunk_delimiter.join(candidate + ["..."])))
                <= max_tokens
            ):
                candidate.append("...")
                dropped_chunk_count += 1
            continue

        extended_token_count = len(
            tokenize(chunk_delimiter.join(candidate + [chunk]))
        )
        if extended_token_count > max_tokens:
            output.append(chunk_delimiter.join(candidate))
            output_indices.append(candidate_indices)
            candidate = chunk_with_header
            candidate_indices = [chunk_i]
        else:
            candidate.append(chunk)
            candidate_indices.append(chunk_i)

    if (header is not None and len(candidate) > 1) or (
        header is None and len(candidate) > 0
    ):
        output.append(chunk_delimiter.join(candidate))
        output_indices.append(candidate_indices)

    return output, output_indices, dropped_chunk_count


def summarize(
    client: Client,
    text: str,
    detail: float = 0,
    model: str = "gpt-4-turbo",
    additional_instructions: Optional[str] = None,
    minimum_chunk_size: int = 500,
    chunk_delimiter: str = ".",
    summarize_recursively: bool = False,
    verbose: bool = False,
) -> str:
    """Summarize text by splitting into chunks and summarizing each.

    Args:
        client: Authenticated OpenAI client.
        text: The text to summarize.
        detail: Level of detail (0 = high-level, 1 = detailed).
        model: OpenAI model to use.
        additional_instructions: Extra instructions for the summarizer.
        minimum_chunk_size: Minimum tokens per chunk.
        chunk_delimiter: Delimiter for splitting text.
        summarize_recursively: Use prior summaries as context.
        verbose: Log chunking details.

    Returns:
        The compiled summary text.
    """
    assert 0 <= detail <= 1, "detail must be between 0 and 1"

    max_chunks = len(chunk_on_delimiter(text, minimum_chunk_size, chunk_delimiter))
    min_chunks = 1
    num_chunks = int(min_chunks + detail * (max_chunks - min_chunks))

    document_length = len(tokenize(text))
    chunk_size = max(minimum_chunk_size, document_length // num_chunks)
    text_chunks = chunk_on_delimiter(text, chunk_size, chunk_delimiter)

    if verbose:
        logger.info(f"Splitting into {len(text_chunks)} chunks to summarize.")

    system_message_content = "Rewrite this text in summarized form."
    if additional_instructions is not None:
        system_message_content += f"\n\n{additional_instructions}"

    accumulated_summaries: list[str] = []
    for chunk in text_chunks:
        if summarize_recursively and accumulated_summaries:
            prior = "\n\n".join(accumulated_summaries)
            user_content = (
                f"Previous summaries:\n\n{prior}\n\n"
                f"Text to summarize next:\n\n{chunk}"
            )
        else:
            user_content = chunk

        messages = [
            {"role": "system", "content": system_message_content},
            {"role": "user", "content": user_content},
        ]

        response = get_chat_completion(client, messages, model=model)
        accumulated_summaries.append(response)

    return "\n\n".join(accumulated_summaries)
