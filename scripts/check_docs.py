#!/usr/bin/env python3
"""Check the repository's relative Markdown links and example TOML offline."""

from pathlib import Path
import re
import tomllib
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
DOCS = sorted([*ROOT.glob("*.md"), *ROOT.glob("docs/**/*.md"), *ROOT.glob(".github/**/*.md")])


def anchors(path):
    # The project's linked headings are unique, with no inline HTML.
    headings = re.findall(r"^#{1,6}\s+(.+)$", path.read_text(encoding="utf-8"), re.M)
    return {re.sub(r"[^\w -]", "", title.lower()).replace(" ", "-") for title in headings}


def main():
    errors = []
    checked = 0
    sample = tomllib.loads((ROOT / "config.toml.example").read_text(encoding="utf-8"))
    if sample.get("keys") or sample["auth"]["admin_token"] or sample["auth"]["bearer_token"]:
        errors.append("Do not put credentials in config.toml.example")
    for doc in DOCS:
        text = doc.read_text(encoding="utf-8")
        for block in re.findall(r"```toml\n(.*?)```", text, re.S):
            fields = tomllib.loads(block)
            aliases = fields.get("model_aliases", {})
            if "demo-chat" in aliases and aliases["demo-chat"] not in fields.get("model_fallbacks", {}):
                errors.append(f"{doc.name}: demo alias has no fallback chain")
            if aliases and aliases not in (sample["model_aliases"], {"demo-chat": "demo/main"}):
                errors.append(f"{doc.name}: example model aliases differ from config.toml.example")
        for link in re.findall(r"\]\(([^)\s]+)\)", text):
            url = urlsplit(link)
            if url.scheme in {"http", "https", "mailto"}:
                continue
            checked += 1
            target = (doc.parent / unquote(url.path)).resolve() if url.path else doc
            if not target.is_relative_to(ROOT) or not target.exists():
                errors.append(f"{doc.name}: missing local target {link}")
            elif url.fragment and target.suffix == ".md" and unquote(url.fragment) not in anchors(target):
                errors.append(f"{doc.name}: missing heading {link}")
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"PASS  {len(DOCS)} Markdown files, {checked} local references, TOML examples")


if __name__ == "__main__":
    main()
