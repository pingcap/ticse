#!/usr/bin/env python3
"""Render the Table Group M1 architecture in the Lanshu dark-sketch grammar.

The output is intentionally dependency-light: Pillow produces the PNG/GIF and
the Excalidraw JSON is emitted from the same geometry. The palette, highlighted
title, dark frame, and moving flow points follow the Lanshu architecture-diagram
skill contract.
"""

from __future__ import annotations

import argparse
import html
import json
import math
import random
import textwrap
from pathlib import Path

from PIL import Image, ImageDraw, ImageFilter, ImageFont


W = 1210
H = 1580
SCALE = 1
FPS = 20
FRAMES = 41
UPDATED = 1782475200000

COLORS = {
    "bg": "#0b121a",
    "ink": "#edf5f4",
    "muted": "#93a6aa",
    "frame": "#5c6265",
    "grid": "#1e2b35",
    "client": "#67e8f9",
    "client_fill": "#0d2630",
    "proxy": "#f6a65b",
    "proxy_fill": "#2a1c1a",
    "cluster": "#5ee3ad",
    "cluster_fill": "#0c2421",
    "replica": "#bda2ff",
    "replica_fill": "#1b244c",
    "control": "#f4ca65",
    "control_fill": "#211d14",
    "result_fill": "#0e211d",
}


def rgb(value: str) -> tuple[int, int, int, int]:
    value = value.lstrip("#")
    return tuple(int(value[i : i + 2], 16) for i in (0, 2, 4)) + (255,)


def sc(value: float) -> int:
    return round(value * SCALE)


def box(x: float, y: float, w: float, h: float) -> tuple[int, int, int, int]:
    return sc(x), sc(y), sc(x + w), sc(y + h)


def font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    candidates = [
        "/System/Library/Fonts/Supplemental/Arial Unicode.ttf",
        "/System/Library/Fonts/Helvetica.ttc",
    ]
    if bold:
        candidates.insert(0, "/System/Library/Fonts/Supplemental/Arial Bold.ttf")
    for candidate in candidates:
        try:
            return ImageFont.truetype(candidate, sc(size))
        except OSError:
            continue
    return ImageFont.load_default()


def measure(draw: ImageDraw.ImageDraw, value: str, fnt: ImageFont.ImageFont) -> tuple[int, int]:
    bounds = draw.multiline_textbbox((0, 0), value, font=fnt, spacing=sc(3))
    return bounds[2] - bounds[0], bounds[3] - bounds[1]


def fit_lines(draw: ImageDraw.ImageDraw, value: str, width: float, size: int, minimum: int = 9) -> tuple[str, ImageFont.ImageFont]:
    for current in range(size, minimum - 1, -1):
        fnt = font(current)
        lines: list[str] = []
        for raw in str(value).splitlines():
            lines.extend(textwrap.wrap(raw, width=max(1, int(width / max(current * 0.55, 1))), break_long_words=False) or [""])
        rendered = "\n".join(lines)
        tw, _ = measure(draw, rendered, fnt)
        if tw <= sc(width):
            return rendered, fnt
    return str(value), font(minimum)


class Excalidraw:
    def __init__(self) -> None:
        self.elements: list[dict] = []
        self.count = 0
        self.rng = random.Random(20260804)

    def base(self, kind: str, x: float, y: float, w: float, h: float, stroke: str, fill: str, width: int, style: str, roundness: dict | None) -> dict:
        self.count += 1
        return {
            "id": f"tg-m1-{self.count:04d}",
            "type": kind,
            "x": x,
            "y": y,
            "width": w,
            "height": h,
            "angle": 0,
            "strokeColor": stroke,
            "backgroundColor": fill,
            "fillStyle": "solid",
            "strokeWidth": width,
            "strokeStyle": style,
            "roughness": 1,
            "opacity": 100,
            "groupIds": [],
            "frameId": None,
            "index": f"a{self.count:04d}",
            "roundness": roundness,
            "seed": self.rng.randint(1, 2147483646),
            "version": 1,
            "versionNonce": self.rng.randint(1, 2147483646),
            "isDeleted": False,
            "boundElements": None,
            "updated": UPDATED,
            "link": None,
            "locked": False,
        }

    def rect(self, x: float, y: float, w: float, h: float, stroke: str, fill: str, width: int = 2, style: str = "solid") -> None:
        self.elements.append(self.base("rectangle", x, y, w, h, stroke, fill, width, style, {"type": 3}))

    def line(self, points: list[tuple[float, float]], stroke: str, width: int = 2, style: str = "solid", arrow: bool = False) -> None:
        min_x = min(point[0] for point in points)
        min_y = min(point[1] for point in points)
        max_x = max(point[0] for point in points)
        max_y = max(point[1] for point in points)
        element = self.base("arrow" if arrow else "line", min_x, min_y, max_x - min_x, max_y - min_y, stroke, "transparent", width, style, {"type": 2})
        element["points"] = [[round(x - min_x, 2), round(y - min_y, 2)] for x, y in points]
        element["startBinding"] = None
        element["endBinding"] = None
        self.elements.append(element)

    def text(self, value: str, x: float, y: float, w: float, h: float, size: int, color: str, align: str = "center") -> None:
        element = self.base("text", x, y, w, h, color, "transparent", 1, "solid", None)
        element.update(
            {
                "text": value,
                "fontSize": size,
                "fontFamily": 5,
                "textAlign": align,
                "verticalAlign": "top",
                "baseline": round(size * 1.25),
                "containerId": None,
                "originalText": value,
                "lineHeight": 1.25,
            }
        )
        self.elements.append(element)

    def write(self, path: Path) -> None:
        path.write_text(
            json.dumps(
                {
                    "type": "excalidraw",
                    "version": 2,
                    "source": "https://excalidraw.com",
                    "elements": self.elements,
                    "appState": {"viewBackgroundColor": COLORS["bg"], "gridSize": 20, "currentItemFontFamily": 5},
                    "files": {},
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )


def svg_attrs(**values: object) -> str:
    return " ".join(f'{key}="{html.escape(str(value), quote=True)}"' for key, value in values.items())


def svg_rect(elements: list[str], x: float, y: float, w: float, h: float, stroke: str, fill: str, width: int = 2, radius: int = 8, dashed: bool = False) -> None:
    attrs = {"x": x, "y": y, "width": w, "height": h, "rx": radius, "fill": fill, "stroke": stroke, "stroke-width": width}
    if dashed:
        attrs["stroke-dasharray"] = "8 7"
    elements.append(f"<rect {svg_attrs(**attrs)}/>")


def svg_text(elements: list[str], value: str, x: float, y: float, size: int, color: str, weight: int = 400, anchor: str = "middle") -> None:
    for index, line in enumerate(value.splitlines()):
        elements.append(f'<text {svg_attrs(x=x, y=y + index * (size + 4), fill=color, **{"font-size": size, "font-weight": weight, "text-anchor": anchor})}>{html.escape(line)}</text>')


def svg_line(elements: list[str], points: list[tuple[float, float]], color: str, width: int = 2, dashed: bool = False, arrow: bool = False) -> None:
    points_value = " ".join(f"{x},{y}" for x, y in points)
    dash = ' stroke-dasharray="8 7"' if dashed else ""
    marker = ' marker-end="url(#arrow)"' if arrow else ""
    elements.append(f'<polyline points="{points_value}" fill="none" stroke="{color}" stroke-width="{width}"{dash}{marker}/>' )


def draw_text(draw: ImageDraw.ImageDraw, excal: Excalidraw, elements: list[str], value: str, x: float, y: float, w: float, h: float, size: int, color: str, weight: int = 400, align: str = "center") -> None:
    rendered, fnt = fit_lines(draw, value, w, size)
    tw, th = measure(draw, rendered, fnt)
    if align == "left":
        tx = sc(x)
    elif align == "right":
        tx = sc(x + w) - tw
    else:
        tx = sc(x) + (sc(w) - tw) // 2
    ty = sc(y) + max(0, (sc(h) - th) // 2)
    draw.multiline_text((tx, ty), rendered, font=fnt, fill=rgb(color), spacing=sc(3), align=align)
    excal.text(rendered, x, y, w, h, size, color, align)
    svg_text(elements, rendered, x + (0 if align == "left" else w / 2 if align == "center" else w), y + size, size, color, weight, {"left": "start", "center": "middle", "right": "end"}[align])


def draw_box(draw: ImageDraw.ImageDraw, excal: Excalidraw, elements: list[str], x: float, y: float, w: float, h: float, stroke: str, fill: str, width: int = 2, radius: int = 8, dashed: bool = False) -> None:
    draw.rounded_rectangle(box(x, y, w, h), radius=sc(radius), outline=rgb(stroke), fill=rgb(fill), width=max(1, sc(width)))
    excal.rect(x, y, w, h, stroke, fill, width, "dashed" if dashed else "solid")
    svg_rect(elements, x, y, w, h, stroke, fill, width, radius, dashed)


def draw_path(draw: ImageDraw.ImageDraw, excal: Excalidraw, elements: list[str], points: list[tuple[float, float]], color: str, width: int = 2, dashed: bool = False, arrow: bool = False) -> None:
    scaled = [(sc(x), sc(y)) for x, y in points]
    if dashed:
        for start, end in zip(scaled, scaled[1:]):
            draw.line((start, end), fill=rgb(color), width=max(1, sc(width)))
    else:
        draw.line(scaled, fill=rgb(color), width=max(1, sc(width)), joint="curve")
    if arrow and len(scaled) >= 2:
        a, b = scaled[-2], scaled[-1]
        angle = math.atan2(b[1] - a[1], b[0] - a[0])
        length = sc(10)
        wing = sc(4)
        left = (b[0] - length * math.cos(angle) + wing * math.sin(angle), b[1] - length * math.sin(angle) - wing * math.cos(angle))
        right = (b[0] - length * math.cos(angle) - wing * math.sin(angle), b[1] - length * math.sin(angle) + wing * math.cos(angle))
        draw.polygon([b, left, right], fill=rgb(color))
    excal.line(points, color, width, "dashed" if dashed else "solid", arrow)
    svg_line(elements, points, color, width, dashed, arrow)


def draw_label(draw: ImageDraw.ImageDraw, excal: Excalidraw, elements: list[str], value: str, x: float, y: float, w: float, color: str) -> None:
    draw_box(draw, excal, elements, x, y, w, 25, COLORS["bg"], COLORS["bg"], 0, 0)
    draw_text(draw, excal, elements, value, x + 8, y, w - 16, 25, 13, color, 700, "left")


def draw_legend(draw: ImageDraw.ImageDraw, excal: Excalidraw, elements: list[str]) -> None:
    y = 1522
    items = [("request / routing path", COLORS["client"]), ("replica / local execution", COLORS["cluster"]), ("control metadata", COLORS["control"])]
    x = 400
    for label, color in items:
        draw_path(draw, excal, elements, [(x, y), (x + 32, y)], color, 2, label == "control metadata")
        draw_text(draw, excal, elements, label, x + 40, y - 13, 140, 25, 11, COLORS["muted"], align="left")
        x += 230


def render(scale: int, spec: dict, frame_index: int | None = None) -> tuple[Image.Image, Excalidraw, list[str], list[tuple[tuple[float, float], tuple[float, float], str]]]:
    global SCALE
    SCALE = scale
    image = Image.new("RGBA", (sc(W), sc(H)), rgb(COLORS["bg"]))
    draw = ImageDraw.Draw(image)
    excal = Excalidraw()
    svg: list[str] = []
    paths: list[tuple[tuple[float, float], tuple[float, float], str]] = []

    for gx in range(40, W, 40):
        draw.line((sc(gx), sc(150), sc(gx), sc(1490)), fill=rgb(COLORS["grid"]), width=max(1, sc(1)))
        svg.append(f'<line x1="{gx}" y1="150" x2="{gx}" y2="1490" stroke="{COLORS["grid"]}" stroke-width="1"/>')
    for gy in range(160, 1490, 40):
        draw.line((sc(32), sc(gy), sc(1178), sc(gy)), fill=rgb(COLORS["grid"]), width=max(1, sc(1)))
        svg.append(f'<line x1="32" y1="{gy}" x2="1178" y2="{gy}" stroke="{COLORS["grid"]}" stroke-width="1"/>')

    draw_path(draw, excal, svg, [(40, 44), (40, 90)], COLORS["replica"], 8)
    draw_text(draw, excal, svg, "SQL in CSE +", 62, 30, 350, 54, 34, COLORS["ink"], 700, "left")
    draw_box(draw, excal, svg, 430, 28, 275, 58, COLORS["cluster"], COLORS["cluster"], 2, 8)
    draw_text(draw, excal, svg, "Table Group", 448, 34, 239, 43, 30, COLORS["bg"], 700)
    draw_text(draw, excal, svg, spec["subtitle"], 64, 93, 750, 26, 14, COLORS["muted"], align="left")
    draw_text(draw, excal, svg, spec["signature"], 1000, 44, 135, 32, 20, COLORS["cluster"], 700, "right")
    draw_box(draw, excal, svg, 32, 150, 1146, 1340, COLORS["frame"], "#101923", 2, 22)

    draw_box(draw, excal, svg, 82, 210, 1046, 170, COLORS["client"], COLORS["client_fill"], 2, 12)
    draw_label(draw, excal, svg, "01 / MYSQL CLIENTS", 98, 196, 225, COLORS["client"])
    client_x = [110, 420, 730]
    for x, item in zip(client_x, spec["clients"]):
        draw_box(draw, excal, svg, x, 254, 260, 94, COLORS["client"], "#102e3a", 2, 8)
        draw_text(draw, excal, svg, item["title"], x + 16, 267, 228, 27, 18, COLORS["ink"], 700, "left")
        draw_text(draw, excal, svg, item["body"], x + 16, 300, 228, 32, 12, COLORS["muted"], align="left")

    draw_box(draw, excal, svg, 82, 470, 1046, 205, COLORS["proxy"], COLORS["proxy_fill"], 2, 12)
    draw_label(draw, excal, svg, "02 / TIPROXY POOL", 98, 456, 210, COLORS["proxy"])
    proxy_x = [110, 420, 730]
    for x, item in zip(proxy_x, spec["proxies"]):
        draw_box(draw, excal, svg, x, 530, 260, 105, COLORS["proxy"], "#33211e", 2, 8)
        draw_text(draw, excal, svg, item["title"], x + 16, 543, 228, 27, 18, "#ffd2aa", 700, "left")
        draw_text(draw, excal, svg, item["body"], x + 16, 577, 228, 36, 12, COLORS["muted"], align="left")

    for x in [240, 550, 860]:
        draw_path(draw, excal, svg, [(x, 348), (x, 530)], COLORS["client"], 2, arrow=True)
        paths.append(((x, 348), (x, 530), COLORS["client"]))

    cluster = spec["cse_cluster"]
    draw_box(draw, excal, svg, 82, 770, 1046, 520, COLORS["cluster"], COLORS["cluster_fill"], 2, 14)
    draw_label(draw, excal, svg, cluster["title"], 98, 754, 370, COLORS["cluster"])
    draw_text(draw, excal, svg, cluster["body"], 110, 790, 990, 25, 12, COLORS["muted"], align="left")

    instance_x = [110, 420, 730]
    for x, instance in zip(instance_x, cluster["instances"]):
        draw_box(draw, excal, svg, x, 825, 260, 80, COLORS["cluster"], "#103e35", 2, 8)
        draw_text(draw, excal, svg, instance["title"], x + 14, 837, 232, 23, 16, COLORS["ink"], 700, "left")
        draw_text(draw, excal, svg, instance["body"], x + 14, 867, 232, 27, 10, COLORS["muted"], align="left")

    tablegroup_x = [110, 630]
    leader_paths: list[tuple[tuple[float, float], tuple[float, float], str]] = []
    for tablegroup_x_value, tablegroup in zip(tablegroup_x, cluster["tablegroups"]):
        draw_box(draw, excal, svg, tablegroup_x_value, 950, 490, 305, COLORS["cluster"], "#102a26", 2, 9, dashed=True)
        draw_text(draw, excal, svg, tablegroup["title"], tablegroup_x_value + 18, 967, 454, 25, 16, COLORS["ink"], 700, "left")
        draw_text(draw, excal, svg, tablegroup["body"], tablegroup_x_value + 18, 998, 454, 22, 10, COLORS["muted"], align="left")
        replica_x = [tablegroup_x_value + 18, tablegroup_x_value + 176, tablegroup_x_value + 334]
        for replica_x_value, replica in zip(replica_x, tablegroup["replicas"]):
            leader = replica["role"] == "leader"
            stroke = COLORS["cluster"] if leader else COLORS["replica"]
            fill = "#103e35" if leader else COLORS["replica_fill"]
            draw_box(draw, excal, svg, replica_x_value, 1035, 140, 175, stroke, fill, 2, 7)
            draw_text(draw, excal, svg, replica["title"], replica_x_value + 10, 1047, 120, 24, 13, COLORS["ink"], 700)
            draw_text(draw, excal, svg, replica["role"], replica_x_value + 10, 1080, 120, 22, 10, COLORS["cluster"] if leader else COLORS["replica"], 700)
            draw_text(draw, excal, svg, replica["detail"], replica_x_value + 10, 1116, 120, 55, 9, COLORS["muted"])
        draw_path(draw, excal, svg, [(tablegroup_x_value + 88, 1035), (tablegroup_x_value + 88, 1020), (tablegroup_x_value + 246, 1020), (tablegroup_x_value + 246, 1035)], COLORS["replica"], 2, arrow=True)
        draw_path(draw, excal, svg, [(tablegroup_x_value + 88, 1035), (tablegroup_x_value + 88, 1014), (tablegroup_x_value + 404, 1014), (tablegroup_x_value + 404, 1035)], COLORS["replica"], 2, arrow=True)
        leader_paths.append(((tablegroup_x_value + 88, 1020), (tablegroup_x_value + 246, 1020), COLORS["replica"]))
        leader_paths.append(((tablegroup_x_value + 88, 1014), (tablegroup_x_value + 404, 1014), COLORS["replica"]))

    draw_path(draw, excal, svg, [(240, 635), (240, 825)], COLORS["client"], 2, arrow=True)
    draw_path(draw, excal, svg, [(550, 635), (550, 825)], COLORS["client"], 2, arrow=True)
    draw_path(draw, excal, svg, [(860, 635), (860, 825)], COLORS["client"], 2, arrow=True)
    paths.extend([
        ((240, 635), (240, 825), COLORS["client"]),
        ((550, 635), (550, 825), COLORS["client"]),
        ((860, 635), (860, 825), COLORS["client"]),
    ])
    draw_path(draw, excal, svg, [(240, 905), (240, 925), (860, 925)], COLORS["cluster"], 2)
    draw_path(draw, excal, svg, [(350, 925), (350, 950)], COLORS["cluster"], 2, arrow=True)
    draw_path(draw, excal, svg, [(870, 925), (870, 950)], COLORS["cluster"], 2, arrow=True)
    paths.extend([
        ((240, 905), (350, 950), COLORS["cluster"]),
        ((550, 905), (350, 950), COLORS["cluster"]),
        ((860, 905), (870, 950), COLORS["cluster"]),
    ])

    draw_box(draw, excal, svg, 110, 695, 250, 58, COLORS["control"], COLORS["control_fill"], 2, 7, dashed=True)
    draw_text(draw, excal, svg, spec["control"]["title"], 124, 703, 222, 20, 13, COLORS["control"], 700, "left")
    draw_text(draw, excal, svg, spec["control"]["body"], 124, 726, 222, 20, 10, COLORS["muted"], align="left")
    draw_path(draw, excal, svg, [(360, 724), (420, 724), (420, 635)], COLORS["control"], 2, dashed=True)
    draw_path(draw, excal, svg, [(360, 724), (510, 724), (510, 835)], COLORS["control"], 2, dashed=True)
    draw_path(draw, excal, svg, [(360, 724), (760, 724), (760, 835)], COLORS["control"], 2, dashed=True)

    draw_box(draw, excal, svg, 82, 1340, 1046, 150, COLORS["cluster"], COLORS["result_fill"], 2, 12)
    draw_text(draw, excal, svg, "LOCAL CACHE + STRICT ONE-PARTICIPANT 1PC", 110, 1362, 990, 30, 20, COLORS["cluster"], 700)
    draw_text(draw, excal, svg, spec["control"]["result"], 135, 1403, 940, 60, 13, COLORS["ink"])
    draw_path(draw, excal, svg, [(350, 1255), (350, 1340)], COLORS["cluster"], 2)
    draw_path(draw, excal, svg, [(870, 1255), (870, 1340)], COLORS["cluster"], 2)
    draw_legend(draw, excal, svg)

    if frame_index is not None:
        overlay = Image.new("RGBA", image.size, (0, 0, 0, 0))
        overlay_draw = ImageDraw.Draw(overlay)
        for start, end, color in paths + leader_paths:
            progress = ((frame_index / FRAMES) + (start[0] % 7) / 7) % 1.0
            x = start[0] + (end[0] - start[0]) * progress
            y = start[1] + (end[1] - start[1]) * progress
            radius = sc(11)
            glow = Image.new("RGBA", image.size, (0, 0, 0, 0))
            glow_draw = ImageDraw.Draw(glow)
            glow_draw.ellipse((sc(x) - radius, sc(y) - radius, sc(x) + radius, sc(y) + radius), fill=rgb(color)[:3] + (115,))
            glow = glow.filter(ImageFilter.GaussianBlur(sc(8)))
            overlay = Image.alpha_composite(overlay, glow)
            overlay_draw = ImageDraw.Draw(overlay)
            overlay_draw.ellipse((sc(x) - sc(4), sc(y) - sc(4), sc(x) + sc(4), sc(y) + sc(4)), fill=rgb(color))
        image = Image.alpha_composite(image, overlay)

    return image, excal, svg, paths + leader_paths


def write_svg(path: Path, spec: dict) -> None:
    _, _, elements, _ = render(1, spec)
    body = "\n  ".join(elements)
    svg = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" role="img" aria-labelledby="title description">
  <title id="title">SQL in CSE + Table Group architecture</title>
  <desc id="description">A vertical SQL path from MySQL clients through multiple TiProxy nodes into one CSE cluster with N instances. Each Table Group has exactly three Raft replicas. SQL execution, local transactions and cache stay in CSE; PD supplies control metadata.</desc>
  <defs><marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 Z" fill="currentColor"/></marker></defs>
  <style>text {{ font-family: -apple-system, BlinkMacSystemFont, 'SF Pro Text', 'PingFang SC', sans-serif; letter-spacing: 0; }}</style>
  <rect width="{W}" height="{H}" fill="{COLORS['bg']}"/>
  {body}
</svg>
'''
    path.write_text(svg, encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--spec", type=Path, required=True)
    parser.add_argument("--outdir", type=Path, required=True)
    parser.add_argument("--basename", default="table-group-m1-architecture")
    args = parser.parse_args()
    spec = json.loads(args.spec.read_text(encoding="utf-8"))
    args.outdir.mkdir(parents=True, exist_ok=True)

    static, excal, _, _ = render(2, spec)
    static.save(args.outdir / f"{args.basename}@2x.png", format="PNG", optimize=True)
    excal.write(args.outdir / f"{args.basename}.excalidraw")
    write_svg(args.outdir / f"{args.basename}.svg", spec)

    frames = [render(1, spec, index)[0].convert("P", palette=Image.Palette.ADAPTIVE, colors=256) for index in range(spec.get("canvas", {}).get("frames", FRAMES))]
    frames[0].save(args.outdir / f"{args.basename}.gif", save_all=True, append_images=frames[1:], duration=round(1000 / spec.get("canvas", {}).get("fps", FPS)), loop=0, optimize=True, disposal=2)
    print(json.dumps({"png": str(args.outdir / f"{args.basename}@2x.png"), "gif": str(args.outdir / f"{args.basename}.gif"), "svg": str(args.outdir / f"{args.basename}.svg"), "excalidraw": str(args.outdir / f"{args.basename}.excalidraw"), "frames": len(frames)}, indent=2))


if __name__ == "__main__":
    main()
