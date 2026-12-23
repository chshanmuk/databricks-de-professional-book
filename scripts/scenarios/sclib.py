"""Helpers that turn scenario specs into the book's .scenario Markdown blocks."""
import html, json, os
OUT = os.path.join(os.path.dirname(__file__), "out")
os.makedirs(OUT, exist_ok=True)

def tbl(head, rows, marks=None, caption=None):
    """HTML table; marks is a list of '', 'new', 'gone', 'chg' per row."""
    marks = marks or [""] * len(rows)
    h = []
    if caption:
        h.append('<p class="sc-cap"><strong>%s</strong></p>' % html.escape(caption))
    h.append("<table><thead><tr>" + "".join("<th>%s</th>" % html.escape(str(c)) for c in head) + "</tr></thead><tbody>")
    for r, m in zip(rows, marks):
        cls = ' class="row-%s"' % m if m else ""
        h.append("<tr%s>" % cls + "".join("<td>%s</td>" % html.escape("NULL" if c is None else str(c)) for c in r) + "</tr>")
    h.append("</tbody></table>")
    return "\n".join(h)

def code(lang, src):
    return "```%s\n%s\n```" % (lang, src.strip("\n"))

def scenario(title, steps):
    out = ['<div class="scenario" data-title="%s" markdown>' % html.escape(title, quote=True), ""]
    for label, body in steps:
        kind = ' data-kind="twist"' if label == "Exam twist" else ""
        out += ['<div class="sc-step" data-label="%s"%s markdown>' % (label, kind), "", body.strip("\n"), "", "</div>", ""]
    out.append("</div>")
    return "\n".join(out)

def save(chapter, blocks):
    """blocks: list of markdown strings; written to out/<chapter>.md"""
    text = "## Worked scenarios\n\nStep through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.\n\n" + "\n\n".join(blocks) + "\n"
    open(os.path.join(OUT, chapter + ".md"), "w").write(text)
    print("wrote", chapter)
