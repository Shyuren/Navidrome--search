#!/usr/bin/env python3
"""Generate tagged, one-second silent MP3 fixtures without ffmpeg.

Install the project's dev extras first, then run::

    python scripts/gen_mock_music.py --output ./mock_music
"""

from __future__ import annotations

import argparse
from pathlib import Path

import lameenc
from mutagen.id3 import ID3, TALB, TDRC, TIT2, TPE1, TRCK

SAMPLE_RATE = 44_100
DURATION_SECONDS = 1
# Filenames stay portable; the ID3 tags exercise Unicode metadata scanning.
TRACKS = (
    ("01-qing-tian.mp3", "晴天", "周杰倫", "葉惠美", "2003"),
    ("02-hong-dou.mp3", "紅豆", "王菲", "唱遊", "1998"),
    ("03-lemon.mp3", "Lemon", "米津玄師", "Lemon", "2018"),
    ("04-yoru-ni-kakeru.mp3", "夜に駆ける", "YOASOBI", "THE BOOK", "2021"),
    ("05-love-story.mp3", "Love Story", "Taylor Swift", "Fearless", "2008"),
)


def silent_mp3() -> bytes:
    """Encode one second of signed 16-bit mono PCM silence as MPEG audio."""
    encoder = lameenc.Encoder()
    encoder.set_bit_rate(128)
    encoder.set_in_sample_rate(SAMPLE_RATE)
    encoder.set_channels(1)
    encoder.set_quality(2)
    encoder.silence()
    pcm = bytes(SAMPLE_RATE * DURATION_SECONDS * 2)
    return bytes(encoder.encode(pcm)) + bytes(encoder.flush())


def generate_music(output: Path) -> list[Path]:
    """Create five deterministic fixtures, replacing only their known filenames."""
    output.mkdir(parents=True, exist_ok=True)
    audio = silent_mp3()
    paths = []
    for number, (filename, title, artist, album, year) in enumerate(TRACKS, start=1):
        path = output / filename
        path.write_bytes(audio)
        tags = ID3()
        tags.add(TIT2(encoding=3, text=title))
        tags.add(TPE1(encoding=3, text=artist))
        tags.add(TALB(encoding=3, text=album))
        tags.add(TDRC(encoding=3, text=year))
        tags.add(TRCK(encoding=3, text=f"{number}/{len(TRACKS)}"))
        tags.save(path, v2_version=4)
        paths.append(path)
    return paths


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("mock_music"),
        help="destination directory (default: ./mock_music)",
    )
    args = parser.parse_args()
    paths = generate_music(args.output)
    print(f"Generated {len(paths)} one-second silent MP3s in {args.output.resolve()}")


if __name__ == "__main__":
    main()
