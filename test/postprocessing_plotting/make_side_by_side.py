"""Write an HTML page showing each figure of two plot folders side by side (PNG), e.g. Python vs Julia plotting.

    python make_side_by_side.py LEFT_DIR RIGHT_DIR OUT_HTML [--left-label Python] [--right-label Julia]
Figures are matched by file name (the two folders may be laid out differently); images are linked by relative path
from OUT_HTML; figures present on one side only are listed at the top."""
import argparse
import html
import os

p = argparse.ArgumentParser()
p.add_argument("left"); p.add_argument("right"); p.add_argument("out")
p.add_argument("--left-label", default="Python"); p.add_argument("--right-label", default="Julia")
a = p.parse_args()


def pngs(d):
    """file name -> path relative to d (for duplicate names the parent folder is prefixed)"""
    out = {}
    for root, _, files in os.walk(d):
        for f in files:
            if f.endswith(".png"):
                rel = os.path.relpath(os.path.join(root, f), d)
                key = f if f not in out else os.path.join(os.path.basename(root), f)
                out[key] = rel
    return out


lp, rp = pngs(a.left), pngs(a.right)
left, right = set(lp), set(rp)
base = os.path.dirname(os.path.abspath(a.out))
rel = lambda d, f: html.escape(os.path.relpath(os.path.join(d, f), base))
rows = []
for f in sorted(left | right):
    cells = "".join(f'<td>{"<img src=%s>" % chr(34) + rel(d, m[f]) + chr(34) if f in m else "(missing)"}</td>'
                    for d, m in ((a.left, lp), (a.right, rp)))
    rows.append(f"<tr><th colspan=2>{html.escape(f)}</th></tr><tr>{cells}</tr>")
only = sorted(left ^ right)
with open(a.out, "w") as fh:
    fh.write("<!DOCTYPE html><html><head><meta charset='utf-8'><title>Plot comparison</title><style>"
             "body{font-family:sans-serif} table{border-collapse:collapse;width:100%} td{width:50%;vertical-align:top}"
             "img{width:100%} th{text-align:left;background:#eee;padding:4px}</style></head><body>")
    fh.write(f"<h2>{html.escape(a.left_label)} (left) vs {html.escape(a.right_label)} (right): {len(left | right)} figures</h2>")
    fh.write("<p>Only on one side: " + (", ".join(map(html.escape, only)) or "none") + "</p>")
    fh.write("<table>" + "".join(rows) + "</table></body></html>")
print(f"wrote {a.out}: {len(left | right)} figures, {len(only)} only on one side")
