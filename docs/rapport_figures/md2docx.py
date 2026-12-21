"""Minimal Markdown -> DOCX for the technical report (headings, lists, tables, code, figures, bold/code inline).

Usage: python docs/rapport_figures/md2docx.py docs/RAPPORT_TECHNIQUE.md docs/RAPPORT_TECHNIQUE.docx  (python-docx 1.1)
"""
import re
import sys
from pathlib import Path
from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt

src, dst = sys.argv[1], sys.argv[2]
base = Path(src).resolve().parent
lines = open(src, encoding="utf-8").read().splitlines()
doc = Document()
doc.styles["Normal"].font.name = "Calibri"
doc.styles["Normal"].font.size = Pt(10.5)


def inline(par, text):
    text = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r"\1 (\2)", text)
    for part in re.split(r"(\*\*[^*]+\*\*|`[^`]+`)", text):
        if not part:
            continue
        if part.startswith("**"):
            par.add_run(part[2:-2]).bold = True
        elif part.startswith("`"):
            run = par.add_run(part[1:-1])
            run.font.name = "Consolas"
            run.font.size = Pt(9.5)
        else:
            par.add_run(part)


def toc():
    par = doc.add_paragraph()
    run = par.add_run()
    for tag, text in (("begin", None), (None, 'TOC \\o "1-3" \\h \\z \\u'), ("separate", None), (None, "Mettre à jour le champ (F9) pour afficher la table des matières."), ("end", None)):
        if tag:
            el = OxmlElement("w:fldChar"); el.set(qn("w:fldCharType"), tag); run._r.append(el)
        elif text.startswith("TOC"):
            el = OxmlElement("w:instrText"); el.set(qn("xml:space"), "preserve"); el.text = text; run._r.append(el)
        else:
            run = par.add_run(text)


i, skip_toc = 0, False
while i < len(lines):
    line = lines[i]
    if line.startswith("## Sommaire"):
        doc.add_heading("Sommaire", level=1); toc(); skip_toc = True; i += 1; continue
    if skip_toc:
        if line.startswith("---") or line.startswith("## "):
            skip_toc = False
            if line.startswith("---"):
                i += 1; continue
        else:
            i += 1; continue
    fig = re.match(r"^\s*!\[([^\]]*)\]\(([^)]+)\)\s*$", line)
    if fig:
        path = base / fig.group(2)
        from PIL import Image
        with Image.open(path) as im:
            w, h = im.size
        width = Cm(6) if w < 400 else Cm(16)
        if w >= 400 and h / w > 1.2:
            width = Cm(11)
        doc.add_picture(str(path), width=width)
        doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
        cap = doc.add_paragraph()
        cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
        run = cap.add_run(fig.group(1)); run.italic = True; run.font.size = Pt(9)
        i += 1; continue
    if line.startswith("```"):
        block = []
        i += 1
        while i < len(lines) and not lines[i].startswith("```"):
            block.append(lines[i]); i += 1
        par = doc.add_paragraph()
        run = par.add_run("\n".join(block)); run.font.name = "Consolas"; run.font.size = Pt(8)
        i += 1; continue
    if line.startswith("|") and i + 1 < len(lines) and re.match(r"^\|[\s|:-]+\|$", lines[i + 1]):
        rows = [line]
        i += 2
        while i < len(lines) and lines[i].startswith("|"):
            rows.append(lines[i]); i += 1
        cells = [[c.strip() for c in r.strip("|").split("|")] for r in rows]
        table = doc.add_table(rows=len(cells), cols=len(cells[0]))
        table.style = "Light Grid Accent 1"
        for r, row in enumerate(cells):
            for c, value in enumerate(row[:len(cells[0])]):
                par = table.cell(r, c).paragraphs[0]
                inline(par, value)
                if r == 0:
                    for run in par.runs:
                        run.bold = True
        doc.add_paragraph()
        continue
    m = re.match(r"^(#{1,4}) (.*)", line)
    if m:
        level = len(m.group(1))
        if level == 1:
            doc.add_heading(m.group(2), level=0)
        else:
            doc.add_heading(m.group(2), level=level - 1)
    elif re.match(r"^\s*[-*] ", line):
        indent = (len(line) - len(line.lstrip())) // 2
        par = doc.add_paragraph(style="List Bullet 2" if indent else "List Bullet")
        inline(par, re.sub(r"^\s*[-*] ", "", line))
    elif re.match(r"^\d+\. ", line):
        par = doc.add_paragraph(style="List Number")
        inline(par, re.sub(r"^\d+\. ", "", line))
    elif line.strip() in ("", "---"):
        pass
    else:
        par = doc.add_paragraph()
        inline(par, line)
    i += 1
doc.save(dst)
print("DOCX written", dst)
