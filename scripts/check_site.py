"""Validate the rendered site and run its SQL and Python examples."""

import json
import os
import re
import subprocess
import sys
import tempfile
import tomllib
import xml.etree.ElementTree as ET
from html import unescape
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
SITE = ROOT / "site"
PUBLIC = SITE / "public"
BASE = tomllib.loads((SITE / "zola.toml").read_text())["base_url"].rstrip("/") + "/"


def check_page(file: Path) -> list[tuple[str, str]]:
    html = file.read_text()
    url = BASE + file.relative_to(PUBLIC).as_posix().removesuffix("index.html")
    assert f'<link rel="canonical" href="{url}">' in html, file
    description = re.search(r'<meta name="description" content="([^"]+)">', html)
    assert description, file
    assert html.count("<h1>") == 1, file
    structured = html.split('<script type="application/ld+json">')[1].split(
        "</script>"
    )[0]
    metadata = json.loads(structured)
    assert metadata["url"] == url, file
    assert metadata["description"] == unescape(description[1]), file
    if url == BASE:
        for question in metadata["hasPart"]:
            assert f"<h3>{question['name']}</h3>" in unescape(html), file
            assert f"<p>{question['acceptedAnswer']['text']}</p>" in unescape(html), (
                file
            )
    for target in re.findall(r'(?:href|src|data-index)="([^"]+)"', html):
        target = unescape(target)
        if target.startswith("#"):
            assert f'id="{target[1:]}"' in html, (file, target)
        elif target.startswith(BASE):
            link = urlsplit(target.removeprefix(BASE))
            local = PUBLIC / link.path
            if local.is_dir():
                local = local / "index.html"
            assert local.is_file(), (file, target)
            if link.fragment:
                assert f'id="{link.fragment}"' in local.read_text(), (file, target)
        else:
            assert target.startswith("https://"), (file, target)
    blocks = re.findall(r'<code data-lang="(python|sql)">(.*?)</code>', html, re.S)
    return [(lang, unescape(re.sub(r"<[^>]*>", "", code))) for lang, code in blocks]


def check_sql(sql: str, folder: Path) -> None:
    import snowduck

    source = folder / "items.csv"
    source.write_text("id\n1\n2\n")
    with snowduck.connect() as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE sales AS SELECT 'north' AS region, 7 AS amount")
        cur.execute("CREATE TABLE my_table AS SELECT ARRAY_CONSTRUCT(1,2) AS items")
        cur.execute(sql.replace("/tmp/items.csv", str(source)))
        if "COPY INTO items" in sql:
            assert cur.execute("SELECT COUNT(*) FROM items").fetchone() == (2,)


def main() -> None:
    guides = list(PUBLIC.rglob("index.html"))
    assert len(guides) == len(list((SITE / "content").rglob("*.md")))
    blocks = [block for guide in guides for block in check_page(guide)]
    examples = [code for lang, code in blocks if lang == "python"]
    queries = [code for lang, code in blocks if lang == "sql"]
    examples.extend(
        re.findall(r"```python\n(.*?)```", (ROOT / "README.md").read_text(), re.S)
    )
    examples.append((ROOT / "examples/ai_evaluation.py").read_text())
    index = json.loads((PUBLIC / "search_index.en.json").read_text())
    urls = {
        BASE + f.relative_to(PUBLIC).as_posix().removesuffix("index.html")
        for f in guides
    }
    assert {row["url"] for row in index} == urls
    for key in ("title", "description"):
        assert all(row[key] for row in index)
        assert len({row[key] for row in index}) == len(guides)
    sitemap = ET.parse(PUBLIC / "sitemap.xml")
    assert {loc.text for loc in sitemap.findall(".//{*}loc")} == urls
    assert f"Sitemap: {BASE}sitemap.xml" in (PUBLIC / "robots.txt").read_text()
    assert (PUBLIC / "preview.png").is_file()
    assert len(examples) >= 8
    with tempfile.TemporaryDirectory() as work:
        os.environ["SNOWDUCK_STAGE_DIR"] = str(Path(work) / "stage")
        for sql in queries:
            check_sql(sql, Path(work))
        for code in examples:
            subprocess.run(
                [sys.executable, "-c", code], check=True, cwd=work, timeout=60
            )
    print(
        f"Checked {len(guides)} pages, {len(queries)} SQL blocks and {len(examples)} Python examples."
    )


if __name__ == "__main__":
    main()
