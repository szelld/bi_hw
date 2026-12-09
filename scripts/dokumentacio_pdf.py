"""A dokumentáció (docs/dokumentacio.md) PDF-be alakítása.

A Markdownból nyomtatásra formázott HTML készül, amit egy fej nélküli Chrome/Edge nyomtat PDF-be
(így az ékezetek, táblázatok és kódblokkok pontosan jelennek meg).

Futtatás (a repó gyökeréből):
    uv run --project pipeline --with markdown-it-py python scripts/dokumentacio_pdf.py
Kimenet: docs/dokumentacio.pdf
"""
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from markdown_it import MarkdownIt

ROOT = Path(__file__).resolve().parent.parent
DOCUMENTS = {
    # kapcsoló: (forrás, cél, a böngészőfül címe, tömör szedés)
    "--doc": ("dokumentacio", "Mercado Lens – dokumentáció", True),
}
# Tömör szedés a max. 5 oldalas dokumentációhoz: kisebb betű és margó, sűrűbb táblázat.
COMPACT_CSS = """
@page { size: A4; margin: 12mm 13mm 12mm 13mm; }
body { font-size: 9.2pt; line-height: 1.36; }
h1 { font-size: 17pt; margin-bottom: 2pt; }
h2 { font-size: 11.5pt; margin: 10pt 0 4pt; }
p { margin: 2.5pt 0 4pt; }
li { margin: 0.8pt 0; }
table { font-size: 8.4pt; margin: 3pt 0 6pt; }
th, td { padding: 2pt 4.5pt; }
pre { font-size: 7.6pt; padding: 4pt 6pt; white-space: pre; }
pre code { font-size: 7.6pt; }
a { color: #1b64be; }
code { font-size: 8.2pt; padding: 0 2pt; }
table code { font-size: 7.6pt; }
"""
BROWSERS = [
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    "msedge", "google-chrome", "chromium", "chrome",
]

CSS = """
@page { size: A4; margin: 16mm 15mm 16mm 15mm; }
* { box-sizing: border-box; }
html { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
body { font-family: "Segoe UI", "Calibri", Arial, sans-serif; font-size: 10.5pt; line-height: 1.45;
       color: #1d1d1f; margin: 0; }
h1 { font-size: 21pt; margin: 0 0 4pt; color: #0e3d7e; letter-spacing: -0.2pt; }
h1 + p { color: #555; margin-top: 0; }
h2 { font-size: 13.5pt; color: #0e3d7e; margin: 16pt 0 6pt; padding-bottom: 3pt;
     border-bottom: 1.5pt solid #cce3fd; break-after: avoid; }
h3 { font-size: 11.5pt; margin: 10pt 0 4pt; break-after: avoid; }
p { margin: 4pt 0 6pt; }
strong { color: #111; }
hr { border: none; border-top: 1pt solid #ddd; margin: 12pt 0; }
ul, ol { margin: 3pt 0 6pt; padding-left: 18pt; }
li { margin: 1.5pt 0; }
li > p { margin: 1pt 0; }
code { font-family: Consolas, "Cascadia Mono", monospace; font-size: 9.2pt; background: #f2f4f7;
       padding: 0.5pt 3pt; border-radius: 3pt; }
pre { background: #f2f4f7; border: 0.75pt solid #e1e5ea; border-radius: 4pt; padding: 6pt 8pt;
      margin: 4pt 0 8pt; break-inside: avoid; white-space: pre-wrap; }
pre code { background: none; padding: 0; }
/* A narráció (blockquote): ezt kell felolvasni – jól elkülönülő, olvasható doboz */
blockquote { margin: 6pt 0 10pt; padding: 7pt 10pt 7pt 12pt; background: #eef5fe;
             border-left: 3.5pt solid #257de0; border-radius: 0 4pt 4pt 0; break-inside: avoid; }
blockquote p { margin: 3pt 0; }
blockquote blockquote { background: none; border: none; padding: 0; }
table { border-collapse: collapse; width: 100%; margin: 4pt 0 10pt; font-size: 9.8pt; break-inside: avoid; }
th, td { border: 0.75pt solid #d9dde3; padding: 3.5pt 6pt; text-align: left; vertical-align: top; }
th { background: #f2f4f7; font-weight: 600; }
.scene { break-inside: avoid-page; }
.footer-note { margin-top: 14pt; font-size: 8.5pt; color: #777; }
"""


def find_browser() -> str:
    for candidate in BROWSERS:
        path = Path(candidate)
        if path.is_file():
            return str(path)
        found = shutil.which(candidate)
        if found:
            return found
    sys.exit("Nem találok Chrome-ot vagy Edge-et a PDF nyomtatásához.")


def to_html(md_text: str, title: str, compact: bool) -> str:
    # a „Tipp:” bekezdés is blockquote a forrásban – azt ne címkézzük narrációnak
    # CommonMark: a sorköz nélküli felsorolásokat és a listába ágyazott kódblokkokat is helyesen kezeli;
    # breaks=True: a narráció soronkénti gondolatai (pl. a „– …” felsorolás) külön sorban maradnak
    body = MarkdownIt("commonmark", {"breaks": True, "html": False}).enable("table").render(md_text)
    body = re.sub(r"<blockquote>\s*<p><strong>Tipp:</strong>",
                  '<blockquote class="tip"><p><strong>Tipp:</strong>', body)
    css = CSS + """
blockquote.tip { background: #fff8e6; border-left-color: #d28e05; }
"""
    return f"""<!DOCTYPE html>
<html lang="hu"><head><meta charset="utf-8"><title>{title}</title>
<style>{css}{COMPACT_CSS if compact else ""}</style></head><body>
{body}
<p class="footer-note">Mercado Lens – Üzleti intelligencia nagyházi · Széll Dávid</p>
</body></html>"""


def main() -> int:
    flag = next((a for a in sys.argv[1:] if a in DOCUMENTS), "--doc")
    name, title, compact = DOCUMENTS[flag]
    source, target = ROOT / "docs" / f"{name}.md", ROOT / "docs" / f"{name}.pdf"
    html = to_html(source.read_text(encoding="utf-8"), title, compact)
    browser = find_browser()
    with tempfile.TemporaryDirectory() as tmp:
        page = Path(tmp) / "forgatokonyv.html"
        page.write_text(html, encoding="utf-8")
        subprocess.run(
            [browser, "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
             f"--user-data-dir={Path(tmp) / 'profile'}", f"--print-to-pdf={target}", page.as_uri()],
            check=True, capture_output=True, timeout=120,
        )
    print(f"Kész: {target} ({target.stat().st_size // 1024} KB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
