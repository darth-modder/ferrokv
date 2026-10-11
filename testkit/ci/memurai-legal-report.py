#!/usr/bin/env python3
"""Save Memurai's currently linked legal pages for a human pre-run review."""
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin
from urllib.request import Request, urlopen
import re


ROOT = "https://www.memurai.com/"
OUT = Path("artifacts/p0-3/memurai-legal")


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links = []
        self.href = None
        self.label = []

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self.href = dict(attrs).get("href")
            self.label = []

    def handle_data(self, data):
        if self.href is not None:
            self.label.append(data)

    def handle_endtag(self, tag):
        if tag == "a" and self.href is not None:
            self.links.append((self.href, " ".join(self.label).strip()))
            self.href = None


class Text(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        data = " ".join(data.split())
        if data:
            self.parts.append(data)


def get(url):
    request = Request(url, headers={"User-Agent": "FerroKV-P0-3-legal-review"})
    with urlopen(request, timeout=30) as response:
        return response.geturl(), response.read()


OUT.mkdir(parents=True, exist_ok=True)
resolved, body = get(ROOT)
(OUT / "memurai-homepage.html").write_bytes(body)
links = Links()
links.feed(body.decode("utf-8", "replace"))
legal = [(urljoin(resolved, href), label) for href, label in links.links
         if href and re.search(r"eula|licen[cs]e|terms|legal", href + " " + label, re.I)]
if not legal:
    raise SystemExit("No EULA/license/terms links found on Memurai homepage; manual discovery required.")

seen = set()
for index, (url, label) in enumerate(legal, 1):
    if url in seen:
        continue
    seen.add(url)
    try:
        final_url, page = get(url)
    except Exception as exc:
        print(f"Could not retrieve {url}: {exc}")
        continue
    stem = re.sub(r"[^a-z0-9]+", "-", (label or f"legal-{index}").lower()).strip("-")[:50]
    (OUT / f"{index:02d}-{stem or 'legal'}.html").write_bytes(page)
    parser = Text()
    parser.feed(page.decode("utf-8", "replace"))
    rendered = "\n".join(parser.parts)
    clauses = [sentence.strip() for sentence in re.split(r"(?<=[.!?])\s+", rendered)
               if re.search(r"benchmark|publish(?:ing)? results|automated|continuous integration|\bCI\b", sentence, re.I)]
    (OUT / f"{index:02d}-{stem or 'legal'}.txt").write_text(
        f"SOURCE: {final_url}\nLINK LABEL: {label}\n\n"
        f"POTENTIALLY RELEVANT VERBATIM SENTENCES:\n"
        + ("\n".join(clauses) if clauses else "No matching sentence found; review the full text below.")
        + f"\n\nFULL PAGE TEXT:\n{rendered}\n"
    )
    print(f"\n===== {label} | {final_url} =====")
    print("POTENTIALLY RELEVANT VERBATIM SENTENCES:")
    print("\n".join(clauses) if clauses else "No matching sentence found; review the full text below.")
    print("FULL PAGE TEXT:")
    print(rendered)

if not any(re.search(r"eula|end user|license agreement", str(p), re.I)
           for p in OUT.glob("*.txt")):
    print("Review the linked terms above and locate the product EULA before authorizing Memurai.")
