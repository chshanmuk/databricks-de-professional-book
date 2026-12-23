"""Tiny DSL that writes step-through animation pages for the book.

Each spec file calls page(name, title, sub, w, h, items, steps). Items are made with
B (box), T (text), A (arrow), L (line), TB (table), C (circle token), G (group of items).
Steps are dicts using the engine's actions: on, off, dim, undim, move, text, fill, hl, cap.
Written by Chadaram Shanmuk for this book.
"""
import html, json, os, subprocess

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
SRC = os.path.join(ROOT, "docs", "assets", "animations", "src")

COL = {"blue": "rgba(51,102,204,.18)", "green": "rgba(46,139,87,.2)", "red": "rgba(198,40,40,.18)",
       "amber": "rgba(232,163,23,.24)", "purple": "rgba(123,79,201,.2)", "teal": "rgba(19,141,144,.2)",
       "acc": "rgba(255,87,34,.2)", "grey": None}
SOLID = {"blue", "green", "red", "amber", "purple", "teal", "acc"}

def esc(s):
    return html.escape(str(s), quote=True)

def _g(id, inner, hide):
    if id is None:
        return inner
    return '<g id="%s" class="el%s">%s</g>' % (id, " hide" if hide else "", inner)

def _lines(x, y, text, cls="", lh=16, anchor=None):
    out = []
    for k, ln in enumerate(str(text).split("\n")):
        a = ' text-anchor="%s"' % anchor if anchor else ""
        out.append('<text xml:space="preserve" x="%s" y="%s"%s%s>%s</text>' % (x, y + k * lh, ' class="%s"' % cls if cls else "", a, esc(ln)))
    return "".join(out)

def B(id, x, y, w, h, text="", color="grey", hide=True, cls="", solid=False, center=True, mono=False, title=None):
    """Box with centred (or left) multi-line text. solid=True fills with the colour and uses white text."""
    style = ""
    if solid and color in SOLID:
        rect = '<rect x="%s" y="%s" width="%s" height="%s" rx="8" class="%s"/>' % (x, y, w, h, color)
        tcls = "wtxt"
    else:
        fill = COL.get(color)
        style = ' style="fill:%s"' % fill if fill else ""
        rect = '<rect x="%s" y="%s" width="%s" height="%s" rx="8" class="box"%s/>' % (x, y, w, h, style)
        tcls = ""
    if mono:
        tcls = (tcls + " mono").strip()
    if cls:
        tcls = (tcls + " " + cls).strip()
    inner = rect
    lines = str(text).split("\n") if text != "" else []
    cw = 7.0 if mono else (6.6 if "small" in tcls else 7.9)
    for ln in lines:
        if len(ln) * cw > w - 8:
            print("  WARN %s: '%s' (%d px) wider than box %d" % (id, ln, len(ln) * cw, w))
    if title:
        inner += '<text x="%s" y="%s" class="small mut"%s>%s</text>' % (x + (w / 2 if center else 10), y + 14,
                   ' text-anchor="middle"' if center else "", esc(title))
    n = len(lines)
    lh = 13 if ("small" in tcls or mono) else 16
    top = y + h / 2 - (n - 1) * lh / 2 + 5 + (6 if title else 0)
    if center:
        inner += _lines(x + w / 2, top, text, tcls, lh, "middle") if n else ""
    else:
        inner += _lines(x + 10, top, text, tcls, lh) if n else ""
    return _g(id, inner, hide)

def T(id, x, y, text, cls="", hide=True, anchor=None):
    return _g(id, _lines(x, y, text, cls, 15, anchor), hide)

def A(id, x1, y1, x2, y2, hide=True, color=None, dash=False, label=None):
    st = ""
    if color:
        st += "stroke:var(--%s);" % color
    if dash:
        st += "stroke-dasharray:5 4;"
    inner = '<line x1="%s" y1="%s" x2="%s" y2="%s" class="arrow"%s/>' % (x1, y1, x2, y2, ' style="%s"' % st if st else "")
    if label:
        inner += '<text x="%s" y="%s" class="small mut" text-anchor="middle">%s</text>' % ((x1 + x2) / 2, (y1 + y2) / 2 - 5, esc(label))
    return _g(id, inner, hide)

def L(id, x1, y1, x2, y2, hide=False, dash=False):
    st = ' style="stroke-dasharray:5 4"' if dash else ""
    return _g(id, '<line x1="%s" y1="%s" x2="%s" y2="%s" class="ln"%s/>' % (x1, y1, x2, y2, st), hide)

def C(id, x, y, r=10, color="acc", text="", hide=True):
    inner = '<circle cx="%s" cy="%s" r="%s" class="%s"/>' % (x, y, r, color)
    if text:
        inner += '<text x="%s" y="%s" class="wtxt small" text-anchor="middle">%s</text>' % (x, y + 4, esc(text))
    return _g(id, inner, hide)

def TB(id, x, y, cols, rows, widths, hide=True, head="blue", rh=22, rowcolors=None, title=None):
    """Mini table. rows is a list of lists. rowcolors maps row index -> colour name."""
    out = []
    yy = y
    if title:
        out.append('<text x="%s" y="%s" class="small mut">%s</text>' % (x, y - 6, esc(title)))
    xx = x
    tw = sum(widths)
    out.append('<rect x="%s" y="%s" width="%s" height="%s" rx="4" class="%s"/>' % (x, yy, tw, rh, head))
    for c, wd in zip(cols, widths):
        out.append('<text x="%s" y="%s" class="wtxt mono small">%s</text>' % (xx + 6, yy + 15, esc(c)))
        xx += wd
    yy += rh
    for r, row in enumerate(rows):
        fill = COL.get((rowcolors or {}).get(r, "grey"))
        st = ' style="fill:%s"' % fill if fill else ""
        out.append('<rect x="%s" y="%s" width="%s" height="%s" class="box"%s/>' % (x, yy, tw, rh, st))
        xx = x
        for v, wd in zip(row, widths):
            out.append('<text x="%s" y="%s" class="mono small">%s</text>' % (xx + 6, yy + 15, esc(v)))
            xx += wd
        yy += rh
    return _g(id, "".join(out), hide)

def G(id, *items, hide=True):
    return _g(id, "".join(items), hide)

def page(name, title, sub, w, h, items, steps, interval=4200):
    os.makedirs(SRC, exist_ok=True)
    svg = ['<svg viewBox="0 0 %s %s" xmlns="http://www.w3.org/2000/svg">' % (w, h),
           '<defs><marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">'
           '<path d="M0,0 L10,5 L0,10 z" fill="#888"/></marker></defs>']
    svg += items
    svg.append("</svg>")
    ids = set()
    import re
    for it in items:
        ids.update(re.findall(r'<(?:g|text) id="([^"]+)"', it))
    hidden = set()
    for it in items:
        hidden.update(re.findall(r'<(?:g|text) id="([^"]+)"[^>]*class="el[^"]*\bhide\b', it))
    for st in steps:
        # anything highlighted, moved or retexted becomes visible if it is still hidden
        need = list(st.get("hl", [])) + list(st.get("move", {})) + list(st.get("text", {}))
        for i in st.get("on", []):
            hidden.discard(i)
        for i in need:
            if i in hidden:
                st.setdefault("on", []).append(i)
                hidden.discard(i)
        for i in st.get("off", []):
            hidden.add(i)
    for k, st in enumerate(steps):
        for key in ("on", "off", "dim", "undim", "hl"):
            for i in st.get(key, []):
                assert i in ids, "%s step %d: unknown id %s" % (name, k + 1, i)
        for key in ("move", "text", "fill"):
            for i in st.get(key, {}):
                assert i in ids, "%s step %d: unknown id %s" % (name, k + 1, i)
        for i in st.get("text", {}):
            pass
        assert st.get("cap"), "%s step %d has no caption" % (name, k + 1)
    with open(os.path.join(SRC, name + ".svg.part"), "w") as f:
        f.write("\n".join(svg) + "\n")
    with open(os.path.join(SRC, name + ".steps.js"), "w") as f:
        f.write("Anim.run({interval:%d,steps:%s});\n" % (interval, json.dumps(steps, ensure_ascii=False, indent=0)))
    subprocess.check_call(["bash", os.path.join(ROOT, "scripts", "build_anim.sh"), name, title, sub])

def TX(id, x, y, text, cls="", hide=False, anchor=None):
    """Single-line text whose words a step can change with text:{id: '...'}."""
    a = ' text-anchor="%s"' % anchor if anchor else ""
    return '<text id="%s" x="%s" y="%s" class="el%s%s"%s>%s</text>' % (id, x, y, " hide" if hide else "",
                                                                     " " + cls if cls else "", a, esc(text))
