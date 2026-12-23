"""Render an animation's SVG with every element visible to a PNG, for layout checks (not shipped)."""
import re, subprocess, sys, os
from dsl import SRC
MAP = {"box": "fill:#f4f6fa;stroke:#c9cfdb;stroke-width:1.5", "ln": "stroke:#c9cfdb;stroke-width:2;fill:none",
       "arrow": "stroke:#6b7385;stroke-width:2;fill:none", "blue": "fill:#3366cc", "green": "fill:#2e8b57",
       "red": "fill:#c62828", "amber": "fill:#e8a317", "purple": "fill:#7b4fc9", "teal": "fill:#138d90",
       "acc": "fill:#ff5722", "wtxt": "fill:#fff;font-weight:600", "mut": "fill:#6b7385",
       "mono": "font-family:DejaVu Sans Mono;font-size:12px", "small": "font-size:11px", "big": "font-size:16px;font-weight:700"}
def fix(m):
    tag, attrs = m.group(1), m.group(2)
    cm = re.search(r'class="([^"]*)"', attrs)
    style = "font-family:DejaVu Sans;font-size:14px;" if tag == "text" else ""
    if cm:
        for c in cm.group(1).split():
            style += MAP.get(c, "") + ";"
    sm = re.search(r'style="([^"]*)"', attrs)
    if sm:
        attrs = attrs.replace(sm.group(0), "")
        style += re.sub(r"var\(--(\w+)\)", r"\1", sm.group(1))
    return "<%s%s style=\"%s\"" % (tag, attrs, style)
name = sys.argv[1]
s = open(os.path.join(SRC, name + ".svg.part")).read()
s = re.sub(r"<(rect|text|line|circle|path)((?:\s+[a-z-]+=\"[^\"]*\")*)", fix, s)
s = s.replace('<svg ', '<svg style="background:#fff" ')
p = "/tmp/prev_%s.svg" % name
open(p, "w").write(s)
import cairosvg; cairosvg.svg2png(url=p, write_to="/tmp/prev_%s.png" % name, output_width=1100)
print("/tmp/prev_%s.png" % name)
