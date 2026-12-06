"""Validate that the mock library contains real MPEG audio and Unicode ID3 tags."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest
from mutagen.mp3 import MP3

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "gen_mock_music.py"
SPEC = importlib.util.spec_from_file_location("gen_mock_music", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
mock_music = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mock_music)

EXPECTED_TRACKS = {
    ("晴天", "周杰倫", "葉惠美"),
    ("紅豆", "王菲", "唱遊"),
    ("Lemon", "米津玄師", "Lemon"),
    ("夜に駆ける", "YOASOBI", "THE BOOK"),
    ("Love Story", "Taylor Swift", "Fearless"),
}


def test_generated_music_has_audio_and_unicode_tags(tmp_path: Path) -> None:
    output = tmp_path / "nested" / "music"
    paths = mock_music.generate_music(output)

    assert len(paths) == 5
    assert set(output.glob("*.mp3")) == set(paths)
    metadata = set()
    for number, path in enumerate(paths, start=1):
        track = MP3(path)
        # MP3 encoding adds a small number of padding/delay samples.
        assert track.info.length == pytest.approx(1.0, abs=0.10)
        assert track.info.sample_rate == 44_100
        assert track.info.channels == 1
        assert track.info.bitrate == 128_000
        assert not track.info.sketchy
        assert track.tags is not None
        assert len(track.tags) == 5
        assert str(track.tags["TRCK"]) == f"{number}/5"
        assert str(track.tags["TDRC"]).isdigit()
        metadata.add(tuple(str(track.tags[key]) for key in ("TIT2", "TPE1", "TALB")))
    assert metadata == EXPECTED_TRACKS


def test_generation_can_be_repeated_without_removing_other_files(tmp_path: Path) -> None:
    unrelated = tmp_path / "keep.txt"
    unrelated.write_text("keep", encoding="utf-8")
    first = mock_music.generate_music(tmp_path)
    # A repeat should restore a damaged fixture without creating duplicates.
    first[0].write_bytes(b"damaged")
    second = mock_music.generate_music(tmp_path)

    assert first == second
    assert len(list(tmp_path.glob("*.mp3"))) == 5
    assert MP3(second[0]).info.length > 0
    assert unrelated.read_text(encoding="utf-8") == "keep"


@pytest.mark.parametrize("custom_output", [False, True])
def test_generator_cli(tmp_path: Path, custom_output: bool) -> None:
    command = [sys.executable, str(SCRIPT)]
    output = tmp_path / "mock_music"
    if custom_output:
        output = tmp_path / "custom music"
        command.extend(["--output", str(output)])
    result = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True, check=True)

    assert "Generated 5" in result.stdout
    assert len(list(output.glob("*.mp3"))) == 5
    assert all(MP3(path).info.length > 0 for path in output.glob("*.mp3"))
