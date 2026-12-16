#!/usr/bin/env python3
"""Generate public/og-image.png (1200x630) from the dashboard brand mark.

Requires: rsvg-convert (librsvg) on PATH, Pillow, and NotoSans-Regular.ttf
next to this script. Usage: python3 scripts/gen-og-image.py
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

# gen-icons.py has a hyphen in its name, so it is loaded by path, not imported.
_spec = importlib.util.spec_from_file_location(
    "_gen_icons", Path(__file__).resolve().parent / "gen-icons.py"
)
_gen_icons = importlib.util.module_from_spec(_spec)
assert _spec is not None and _spec.loader is not None
_spec.loader.exec_module(_gen_icons)
TEAL_BODY_TOP = _gen_icons.TEAL_BODY_TOP
TEAL_BODY_BOTTOM = _gen_icons.TEAL_BODY_BOTTOM
TILE_TOP = _gen_icons.TILE_TOP
TILE_BOTTOM = _gen_icons.TILE_BOTTOM
glyph = _gen_icons.glyph
rasterize = _gen_icons.rasterize
svg_doc = _gen_icons.svg_doc

ROOT = Path(__file__).resolve().parent.parent
PUBLIC = ROOT / "public"

W, H = 1200, 630
TEXT = "#e6e6e6"
TEAL = "#5beed9"
MUTED = "#8a97b5"

TILE_PX = 340
TITLE_PX = 96
TAGLINE_PX = 40
FEATURES_PX = 28

TITLE = "par-rt-db"
TAGLINE = "Realtime document database"
FEATURES = "Typed schemas · Live queries · Push updates"


def font(path: Path, size: int) -> ImageFont.FreeTypeFont:
    return ImageFont.truetype(str(path), size)


def hexrgb(s: str) -> tuple[int, int, int]:
    return tuple(int(s[i : i + 2], 16) for i in (1, 3, 5))


def main() -> None:
    font_path = Path(__file__).resolve().parent / "NotoSans-Regular.ttf"
    title_f = font(font_path, TITLE_PX)
    tagline_f = font(font_path, TAGLINE_PX)
    features_f = font(font_path, FEATURES_PX)

    img = Image.new("RGB", (W, H), TILE_BOTTOM)
    draw = ImageDraw.Draw(img)

    # Brand background: the tile gradient stretched full-bleed.
    top, bottom = hexrgb(TILE_TOP), hexrgb(TILE_BOTTOM)
    grad = Image.new("RGB", (1, H))
    for y in range(H):
        t = y / (H - 1)
        grad.putpixel((0, y), tuple(round(a + (b - a) * t) for a, b in zip(top, bottom)))
    img.paste(grad.resize((W, H)), (0, 0))

    # A second, dimmer cylinder glyph echoes the mark on the right edge.
    echo_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64">'
        "<defs>"
        '<linearGradient id="teal" x1="0" y1="0" x2="0" y2="1">'
        f'<stop offset="0" stop-color="{TEAL_BODY_TOP}"/>'
        f'<stop offset="1" stop-color="{TEAL_BODY_BOTTOM}"/></linearGradient>'
        "</defs>"
        + glyph(2.2)
        + "</svg>"
    )
    echo_path = Path("/tmp/rtdb-og-echo.png")
    rasterize(echo_svg, 512, echo_path)
    echo = Image.open(echo_path).convert("RGBA")
    alpha = echo.split()[3]
    alpha.putdata(bytes(min(255, 22 * b // 255) for b in alpha.tobytes()))
    echo.putalpha(alpha)
    img.paste(echo, (W - 340, -60), echo)

    # The brand tile, vertically centered on the left.
    tile_path = Path("/tmp/rtdb-og-tile.png")
    rasterize(svg_doc(rounded=True, glyph_scale=1.0), TILE_PX, tile_path)
    tile = Image.open(tile_path).convert("RGBA")
    img.paste(tile, (130, (H - TILE_PX) // 2), tile)

    # Wordmark and tagline, left-aligned next to the tile.
    x = 130 + TILE_PX + 70
    draw.text((x, 255), TITLE, font=title_f, fill=TEXT, anchor="lm")
    draw.text((x, 340), TAGLINE, font=tagline_f, fill=TEAL, anchor="lm")
    draw.text((x, 400), FEATURES, font=features_f, fill=MUTED, anchor="lm")

    img.save(PUBLIC / "og-image.png", optimize=True)
    echo_path.unlink(missing_ok=True)
    tile_path.unlink(missing_ok=True)
    print(f"wrote {PUBLIC / 'og-image.png'}")


if __name__ == "__main__":
    main()
