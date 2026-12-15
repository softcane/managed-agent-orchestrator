#!/usr/bin/env python3
"""Render the README's task-flow GIF and static PNG. Requires Python 3 and Pillow."""

import argparse
import math
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

WIDTH, HEIGHT, SCALE = 1200, 410, 2
ROOT = Path(__file__).resolve().parents[1]
BACKGROUND, FACE, LINE = '#0c182b', '#142942', '#4b6986'
INK, MUTED = '#f3f8ff', '#adc2d8'
BLUE, VIOLET, GOLD, GREEN = '#72c7ff', '#bbadff', '#ffca76', '#62e3bc'
NODES = [
    (135, BLUE, 'Your app', 'HTTP'),
    (445, VIOLET, 'Orchestrator', 'Temporal'),
    (755, GOLD, 'Agent', 'Kubernetes Sandbox'),
    (1065, GREEN, 'Git', 'Task branch'),
]
CAPTIONS = [
    'Submit a goal',
    'Start the agent',
    'Push the commit',
    'Fetch the saved result',
]


def choose_font(explicit, bold=False):
    if explicit:
        return Path(explicit)
    names = [
        '/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf' if bold else '/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf',
        '/System/Library/Fonts/Supplemental/Arial Bold.ttf' if bold else '/System/Library/Fonts/Supplemental/Arial.ttf',
        'C:/Windows/Fonts/arialbd.ttf' if bold else 'C:/Windows/Fonts/arial.ttf',
    ]
    for name in names:
        if Path(name).is_file():
            return Path(name)
    raise SystemExit('Supply --font and --bold-font with readable TrueType font files.')


class Renderer:
    def __init__(self, regular, bold):
        self.fonts = {
            'title': ImageFont.truetype(str(bold), 32 * SCALE),
            'node': ImageFont.truetype(str(bold), 28 * SCALE),
            'detail': ImageFont.truetype(str(regular), 21 * SCALE),
            'step': ImageFont.truetype(str(bold), 18 * SCALE),
        }

    def line(self, points, color, width=3):
        path = [(round(x * SCALE), round(y * SCALE)) for x, y in points]
        self.draw.line(path, color, width * SCALE, joint='curve')

    def box(self, rect, radius, fill, edge=None, width=2):
        self.draw.rounded_rectangle(tuple(round(v * SCALE) for v in rect),
                                    radius * SCALE, fill, edge, width * SCALE)

    def disc(self, x, y, radius, fill, edge=None, width=2):
        self.draw.ellipse(tuple(round(v * SCALE) for v in
                                (x-radius, y-radius, x+radius, y+radius)),
                          fill, edge, width * SCALE)

    def label(self, x, y, text, style, color, width, anchor='mm'):
        font = self.fonts[style]
        if font.getlength(text) > width * SCALE:
            raise ValueError(f'Label exceeds available width: {text}')
        self.draw.text((x * SCALE, y * SCALE), text, color, font, anchor=anchor)

    def icon(self, index, x, color, complete):
        y = 188
        if index == 0:
            self.box((x-33, y-26, x+33, y+26), 6, None, color, 4)
            self.line([(x-32, y-10), (x+32, y-10)], color)
            for dx in (-22, -13, -4):
                self.disc(x+dx, y-18, 2, color)
            self.line([(x-18, y), (x-10, y+7), (x-18, y+14)], color, 4)
            self.line([(x-2, y+14), (x+14, y+14)], color, 4)
        elif index == 1:
            for dx, dy in ((0, -27), (-27, 21), (27, 21)):
                self.line([(x, y), (x+dx, y+dy)], color, 4)
                self.disc(x+dx, y+dy, 7, FACE, color, 4)
            self.disc(x, y, 11, color)
        elif index == 2:
            self.line([(x, y-32), (x, y-20)], color, 4)
            self.disc(x, y-32, 4, color)
            self.box((x-31, y-19, x+31, y+24), 11, None, color, 4)
            for dx in (-12, 12):
                self.box((x+dx-3, y-5, x+dx+3, y+9), 3, color)
            for dx in (-39, 39):
                self.line([(x+dx, y-4), (x+dx, y+9)], color, 4)
        else:
            self.line([(x-20, y-23), (x-20, y+23)], color, 4)
            self.line([(x-20, y+16), (x+20, y-5), (x+20, y-23)], color, 4)
            for dx, dy in ((-20, -23), (-20, 23), (20, -23)):
                self.disc(x+dx, y+dy, 8, FACE, color, 4)
        if complete:
            self.disc(x+54, y-54, 15, GREEN)
            self.line([(x+47, y-54), (x+52, y-49), (x+61, y-59)], BACKGROUND, 3)

    def render(self, stage=None, progress=0):
        image = Image.new('RGB', (WIDTH*SCALE, HEIGHT*SCALE), BACKGROUND)
        self.draw = ImageDraw.Draw(image)
        overview = stage is None
        for x in range(15, WIDTH, 24):
            for y in range(107, 335, 24):
                self.disc(x, y, 1, '#203954')
        accent = GREEN if overview else NODES[stage][1]
        if overview:
            self.label(47, 55, 'From goal to commit', 'title', INK, 700, 'lm')
        else:
            self.box((44, 35, 96, 75), 12, FACE, accent)
            self.label(70, 55, f'{stage+1:02}', 'step', accent, 45)
            self.label(115, 55, CAPTIONS[stage], 'title', INK, 700, 'lm')
        for i in range(4):
            x = 891 + i * 69
            self.box((x, 51, x+57, 59), 4, NODES[i][1] if overview or i <= stage else FACE)

        for i, (x, color, name, detail) in enumerate(NODES):
            active = overview or (stage == 3 and i in (0, 1)) or (stage != 3 and i in (stage, stage+1))
            self.box((x-68, 120, x+68, 256), 32, FACE, color if active else LINE, 3)
            self.icon(i, x, color if active else MUTED, stage == 3 and i == 3)
            self.label(x, 294, name, 'node', INK, 245)
            self.label(x, 329, detail, 'detail', MUTED, 260)
        # Git returns the revision through the agent and the orchestrator.
        for i in range(3):
            start, end = NODES[i][0]+85, NODES[i+1][0]-85
            for y, a, b, delta, forward in [(174, start, end, -1, True), (202, end, start, 1, False)]:
                active = (forward and i == stage) or (not forward and stage == 3)
                color = accent if active else LINE
                self.line([(a, y), (b, y)], color, 3 if active else 2)
                self.line([(b+delta*10, y-7), (b, y), (b+delta*10, y+7)], color, 3)
                if active:
                    t = progress if forward else 3*progress - (2-i)
                    if 0 <= t <= 1:
                        x = a+(b-a)*t
                        self.disc(x, y, 11, BACKGROUND, color)
                        self.disc(x, y, 6, color)
        return image.resize((WIDTH, HEIGHT), Image.Resampling.LANCZOS)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, default=ROOT / 'docs/assets')
    parser.add_argument('--font', type=Path)
    parser.add_argument('--bold-font', type=Path)
    args = parser.parse_args()
    renderer = Renderer(choose_font(args.font), choose_font(args.bold_font, True))
    args.output_dir.mkdir(parents=True, exist_ok=True)
    overview = renderer.render()
    overview.save(args.output_dir / 'task-flow.png', optimize=True)
    palette = overview.quantize(colors=192)
    frames, durations = [], []

    def append(image, duration):
        frames.append(image.quantize(palette=palette, dither=Image.Dither.NONE))
        durations.append(duration)

    append(overview, 1500)
    for stage in range(len(CAPTIONS)):
        ticks = 36 if stage == 3 else 16
        for tick in range(ticks):
            progress = (1 - math.cos(math.pi * tick / (ticks-1))) / 2
            append(renderer.render(stage, progress), 600 if tick == ticks-1 else 80)
    frames[0].save(args.output_dir / 'task-flow.gif', save_all=True, append_images=frames[1:],
                   duration=durations, loop=0, disposal=1, optimize=True)
    print(f'Wrote {len(frames)} frames, {sum(durations)/1000:.1f}s, {WIDTH}×{HEIGHT}.')


if __name__ == '__main__':
    main()
