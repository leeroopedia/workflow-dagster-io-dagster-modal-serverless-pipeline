"""Tests for utility functions."""

from src.utils.file_helpers import file_size, get_destination, sanitize


def test_sanitize_basic():
    assert sanitize("Hello World!") == "hello_world_"


def test_sanitize_special_characters():
    assert sanitize("episode-123_v2.mp3") == "episode_123_v2_mp3"


def test_sanitize_preserves_case():
    assert sanitize("Hello", lower=False) == "Hello"


def test_sanitize_collapses_underscores():
    assert sanitize("a---b___c") == "a_b_c"


def test_file_size_bytes():
    assert file_size(500) == "500.0B"


def test_file_size_kilobytes():
    assert file_size(1024) == "1.0KiB"


def test_file_size_megabytes():
    result = file_size(1024 * 1024 * 12)
    assert "MiB" in result


def test_get_destination():
    assert get_destination("my_episode") == "data/my_episode.mp3"
