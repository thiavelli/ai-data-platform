"""Render the captured pipeline run as a terminal-style PNG for the README."""
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

SRC = Path("/tmp/demo_run.txt")
OUT = Path(__file__).resolve().parent / "demo.png"

# macOS terminal palette (dark)
BG = (30, 30, 38)
HEADER = (45, 45, 56)
PROMPT = (88, 198, 130)   # green $
CMD = (220, 220, 230)     # white command
OK = (130, 200, 255)      # blue output
HINT = (150, 150, 165)    # gray notes
DOT_RED, DOT_YEL, DOT_GRN = (255, 95, 86), (255, 189, 46), (39, 201, 63)

PAD, LINE_H, FONT_SZ = 24, 26, 16


def _font(size: int, bold: bool = False):
    candidates = [
        "/System/Library/Fonts/Menlo.ttc",
        "/System/Library/Fonts/SFNSMono.ttf",
        "/Library/Fonts/Courier New.ttf",
    ]
    for c in candidates:
        if Path(c).exists():
            return ImageFont.truetype(c, size)
    return ImageFont.load_default()


def main() -> None:
    lines = SRC.read_text().rstrip().splitlines()
    font = _font(FONT_SZ)
    width = 920
    height = PAD * 2 + 40 + LINE_H * len(lines)

    img = Image.new("RGB", (width, height), BG)
    d = ImageDraw.Draw(img)

    # title bar + traffic lights
    d.rectangle([0, 0, width, 40], fill=HEADER)
    for i, color in enumerate((DOT_RED, DOT_YEL, DOT_GRN)):
        d.ellipse([16 + i * 22, 14, 28 + i * 22, 26], fill=color)
    d.text((width // 2 - 90, 12), "ai-data-platform — bash", font=font, fill=HINT)

    y = 40 + PAD
    for ln in lines:
        if ln.startswith("$ "):
            d.text((PAD, y), "$", font=font, fill=PROMPT)
            d.text((PAD + 16, y), ln[2:], font=font, fill=CMD)
        elif ln.startswith("[") or "LLM key" in ln:
            d.text((PAD, y), ln, font=font, fill=HINT)
        else:
            d.text((PAD, y), ln, font=font, fill=OK)
        y += LINE_H

    img.save(OUT)
    print(f"wrote {OUT} ({width}x{height})")


if __name__ == "__main__":
    main()
