#!/usr/bin/env python3
"""Build a PowerPoint deck from the EMIS plotting output (figures under plot_dir), as described by a YAML file.

    python make_slides.py slides.yaml [--output deck.pptx] [--plot-settings plot_settings.yaml]

--plot-settings (run_plotting.sh passes the settings the plotting ran with): its cases label the per_run slides
(unless the slides YAML lists 'runs') and its plot_dir, if set, is where the figures are read from.

The YAML lists the deck's sections and slides; each slide shows one or more figures (PNG files relative to plot_dir).
Template: EMISAgentSimulation.jl/plotting/slides/slides.yaml (copy it next to your plot_settings.yaml and edit).
Modeled on ReEDS postprocessing/compare_cases.py + reeds/report_utils.py (title + picture slides on the ReEDS template).

Slide keys (in sections[].slides[]):
  title        slide title; may contain {label} / {year}
  figure       one figure path, or figures: [paths] (up to 4, laid out in a grid); paths may contain {label} / {year}
  glob         a glob pattern instead of figure(s): one slide per matching file (title = slide title or the file name)
  per_run      true: one slide per run label ({label} = the label, as the plotting writes it into file names)
  years        list of sim years for {year}: numbers and/or first, mid, last, all (from the ordc/year_N folders)
  notes        text shown under the figure(s)
Missing figures are reported and their slides skipped (strict: true in the YAML makes that an error)."""
import argparse
import glob as globmod
import os
import re
import sys
from datetime import date

import yaml
from PIL import Image
from pptx import Presentation
from pptx.util import Inches, Pt

SLIDE_W, SLIDE_H = 13.333, 7.5          # 16:9 inches


def die(msg):
    sys.exit(f"make_slides.py: {msg}")


def load(path):
    with open(path) as fh:
        y = yaml.safe_load(fh) or {}
    allowed = {"plot_dir", "output", "title", "subtitle", "template", "layouts", "runs", "plot_settings", "strict",
               "sections"}
    unknown = set(y) - allowed
    if unknown:
        die(f"{path}: unknown key(s) {', '.join(sorted(unknown))}; allowed: {', '.join(sorted(allowed))}")
    for k in ("plot_dir", "sections"):
        if not y.get(k):
            die(f"{path}: '{k}' is required")
    return y


def rel(base, p):
    return p if p is None else os.path.abspath(os.path.join(base, os.path.expanduser(str(p))))


def run_labels(cfg, base):
    """Run labels: the YAML 'runs' list, else the plotted runs of the plot settings' cases CSV."""
    if cfg.get("runs"):
        return [str(r) for r in cfg["runs"]]
    ps = rel(base, cfg.get("plot_settings"))
    if not ps:
        return []
    with open(ps) as fh:
        s = yaml.safe_load(fh) or {}
    cases = rel(os.path.dirname(ps), s.get("cases", "plot_cases.csv"))
    import csv
    with open(cases) as fh:
        rows = list(csv.DictReader(line for line in fh if not line.lstrip().startswith("#")))
    return [r.get("label") or r["run"] for r in rows if (r.get("plot") or "true").strip().lower() not in ("false", "no", "0")]


def available_years(plot_dir):
    d = os.path.join(plot_dir, "ordc")
    ys = sorted(int(m.group(1)) for f in (os.listdir(d) if os.path.isdir(d) else [])
                if (m := re.fullmatch(r"year_(\d+)", f)))
    return ys


def resolve_years(spec, avail):
    if spec is None:
        return [None]
    spec = spec if isinstance(spec, list) else [spec]
    out = []
    for s in spec:
        s = str(s).strip().lower()
        if s == "all":
            out += avail
        elif s in ("first", "mid", "last"):
            if avail:              # no ordc/year_N folders: the slide is skipped (reported by the caller)
                out.append({"first": avail[0], "mid": avail[(len(avail) - 1) // 2], "last": avail[-1]}[s])
        else:
            out.append(int(s))
    return list(dict.fromkeys(out))


class Deck:
    def __init__(self, cfg, base):
        tpl = rel(base, cfg.get("template"))
        if tpl and not os.path.isfile(tpl):
            die(f"template not found: {tpl}")
        self.prs = Presentation(tpl) if tpl else Presentation()
        if not tpl:
            self.prs.slide_width, self.prs.slide_height = Inches(SLIDE_W), Inches(SLIDE_H)
        # layouts: the ReEDS template's by default; python-pptx's default deck otherwise
        default = {"title": 0, "section": 5, "content": 3} if tpl else {"title": 0, "section": 2, "content": 5}
        self.layouts = {**default, **(cfg.get("layouts") or {})}
        self.w = self.prs.slide_width / 914400
        self.h = self.prs.slide_height / 914400

    def _placeholders(self, slide):
        return sorted(slide.placeholders, key=lambda p: p.placeholder_format.idx)

    def text_slide(self, kind, title, subtitle=None):
        slide = self.prs.slides.add_slide(self.prs.slide_layouts[self.layouts[kind]])
        ph = self._placeholders(slide)
        if slide.shapes.title is not None:
            slide.shapes.title.text = title
            rest = [p for p in ph if p.placeholder_format.idx != 0]
        else:                                   # ReEDS title/section layouts: two text placeholders (title, subtitle)
            rest = ph[1:]
            if ph:
                ph[0].text = title
        if subtitle and rest:
            rest[0].text = subtitle
        return slide

    def figure_slide(self, title, images, notes=None):
        slide = self.prs.slides.add_slide(self.prs.slide_layouts[self.layouts["content"]])
        if slide.shapes.title is not None:
            slide.shapes.title.text = title
        else:
            tb = slide.shapes.add_textbox(Inches(0.5), Inches(0.1), Inches(self.w - 1), Inches(0.6))
            tb.text_frame.text = title
            tb.text_frame.paragraphs[0].runs[0].font.size = Pt(24)
        top, bottom = 0.7, (0.55 if notes else 0.1)
        box = (0.25, top, self.w - 0.5, self.h - top - bottom)           # left, top, width, height (inches)
        n = len(images)
        cols = 1 if n == 1 else 2
        rows = -(-n // cols)
        cw, ch = box[2] / cols, box[3] / rows
        for k, img in enumerate(images):
            with Image.open(img) as im:
                ratio = im.size[0] / im.size[1]
            w, h = (cw, cw / ratio) if cw / ratio <= ch else (ch * ratio, ch)
            left = box[0] + (k % cols) * cw + (cw - w) / 2
            t = box[1] + (k // cols) * ch + (ch - h) / 2
            slide.shapes.add_picture(img, Inches(left), Inches(t), Inches(w), Inches(h))
        if notes:
            tb = slide.shapes.add_textbox(Inches(0.4), Inches(self.h - 0.55), Inches(self.w - 0.8), Inches(0.45))
            tb.text_frame.word_wrap = True
            tb.text_frame.text = str(notes)
            for p in tb.text_frame.paragraphs:
                for r in p.runs:
                    r.font.size = Pt(12)
        return slide


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("config", help="slides YAML")
    ap.add_argument("--output", "-o", help="output .pptx (default: the YAML 'output', relative to the YAML)")
    ap.add_argument("--plot-settings", help="plot settings YAML the plotting ran with; overrides the YAML's "
                                            "plot_settings, and its plot_dir (if set) overrides the YAML's plot_dir")
    a = ap.parse_args()
    cfg = load(a.config)
    base = os.path.dirname(os.path.abspath(a.config))
    plot_dir = rel(base, cfg["plot_dir"])
    if a.plot_settings:
        ps_path = os.path.abspath(a.plot_settings)
        if not os.path.isfile(ps_path):
            die(f"--plot-settings not found: {ps_path}")
        cfg["plot_settings"] = ps_path                      # absolute, so rel() keeps it
        with open(ps_path) as fh:
            ps = yaml.safe_load(fh) or {}
        if ps.get("plot_dir"):                              # relative to the settings file, as the plotting resolves it
            plot_dir = rel(os.path.dirname(ps_path), ps["plot_dir"])
    if not os.path.isdir(plot_dir):
        die(f"plot_dir not found: {plot_dir} (run the plotting first)")
    out = os.path.abspath(a.output) if a.output else rel(base, cfg.get("output", "results.pptx"))
    labels = run_labels(cfg, base)
    years_avail = available_years(plot_dir)
    strict = bool(cfg.get("strict", False))
    deck = Deck(cfg, base)
    deck.text_slide("title", cfg.get("title", "EMIS results"),
                    cfg.get("subtitle") or date.today().strftime("%B %d, %Y"))
    made, missing = 0, []
    for sec in cfg["sections"]:
        if sec.get("title"):
            deck.text_slide("section", sec["title"], sec.get("subtitle"))
        for s in sec.get("slides", []):
            runs = labels if s.get("per_run") else [None]
            if s.get("per_run") and not labels:
                die(f"slide '{s.get('title')}': per_run needs 'runs' or 'plot_settings' in the YAML")
            for lab in runs:
                yrs = resolve_years(s.get("years"), years_avail)
                if not yrs:
                    missing.append(f"{s.get('figure') or s.get('figures')} (no ordc/year_N folders under plot_dir)")
                for yr in yrs:
                    fmt = lambda t: str(t).format(label=lab, year=yr)
                    if s.get("glob"):
                        files = sorted(globmod.glob(os.path.join(plot_dir, fmt(s["glob"]))))
                        if not files:
                            missing.append(fmt(s["glob"]))
                        for f in files:
                            deck.figure_slide(fmt(s["title"]) if s.get("title") else
                                              os.path.splitext(os.path.basename(f))[0].replace("_", " "),
                                              [f], s.get("notes") and fmt(s["notes"]))
                            made += 1
                        continue
                    figs = s.get("figures") or ([s["figure"]] if s.get("figure") else [])
                    if not figs:
                        die(f"slide '{s.get('title')}': needs figure, figures or glob")
                    if len(figs) > 4:
                        die(f"slide '{s.get('title')}': at most 4 figures per slide")
                    paths = [os.path.join(plot_dir, fmt(f)) for f in figs]
                    gone = [p for p in paths if not os.path.isfile(p)]
                    if gone:
                        missing += [os.path.relpath(p, plot_dir) for p in gone]
                        continue
                    deck.figure_slide(fmt(s.get("title", "")), paths, s.get("notes") and fmt(s["notes"]))
                    made += 1
    for m in missing:
        print("missing figure (slide skipped):", m)
    if missing and strict:
        die(f"{len(missing)} figure(s) missing (strict: true)")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    deck.prs.save(out)
    print(f"wrote {out}: {len(deck.prs.slides)} slides ({made} figure slides), {len(missing)} missing figure(s)")


if __name__ == "__main__":
    main()
