# /// script
# requires-python = ">=3.13"
# dependencies = ["beautifulsoup4==4.13.4", "html5lib==1.1"]
# ///
"""Convert the Landax REST API structure page (served at /odata/vNN, fetched by fetch_api_docs.py) into per-entity Markdown."""

import argparse
import json
import re
from collections import Counter
from pathlib import Path

from bs4 import BeautifulSoup, NavigableString, Tag

HTML_TAGS = set(
    "html head body div span a p b i u s em strong ul ol li table tbody thead tr td th "
    "hr br form h1 h2 h3 h4 h5 h6 pre code img script style title meta link".split()
)
STANDARD_THRESHOLD = 0.5
# Filled by convert(): (METHOD, /Path({id})) -> rendered return type, from an OpenAPI spec.
OPENAPI_RETURNS: dict[tuple[str, str], str] = {}
OPENAPI_LABEL = ""


def inline(node) -> str:
    if isinstance(node, NavigableString):
        return re.sub(r"\s+", " ", str(node))
    # Nested tables are rendered separately by table_md.
    if not isinstance(node, Tag) or node.name in ("script", "style", "img", "table"):
        return ""
    inner = "".join(inline(c) for c in node.children)
    if node.name == "br":
        return " "
    if node.name == "code":
        return f"`{inner.strip()}`" if inner.strip() else ""
    if node.name == "b" and inner.strip():
        return f"**{inner.strip()}** "
    if node.name in ("p", "div", "li", "tr"):
        return f" {inner} "
    return inner


def text(node) -> str:
    return (
        re.sub(r"\s+", " ", inline(node) if node else "").replace("\u2011", "-").strip()
    )


def cell(node) -> str:
    return text(node).replace("|", "\\|")


def table_md(table: Tag, header: list[str], label: str = "") -> list[str]:
    if thead := table.find("thead", recursive=False):
        header = [cell(td) for td in thead.find_all(["td", "th"])]
    body = table.find("tbody", recursive=False) or table
    rows, nested = [], []
    for tr in body.find_all("tr", recursive=False):
        tds = tr.find_all("td", recursive=False)
        cells = [cell(td) for td in tds]
        cells += [""] * (len(header) - len(cells))
        rows.append("| " + " | ".join(cells[: len(header)]) + " |")
        for td in tds:
            for sub in td.find_all("table"):
                if sub.find_parent("table") is table:
                    nested.append((f"{label}.{cells[0]}".lstrip("."), sub))
    if not rows:
        return []
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header), *rows, ""]
    for name, sub in nested:
        out += [
            f"#### `{name}` fields",
            "",
            *table_md(sub, ["Name", "Type", "Description"], name),
        ]
    return out


def code_block(code: Tag) -> list[str]:
    return ["```", code.get_text().strip("\n"), "```", ""]


def schema_str(schema: dict, refs: dict, depth: int = 0) -> str:
    if "$ref" in schema:
        return schema["$ref"].rsplit("/", 1)[-1]
    kind = schema.get("type", "object")
    if kind == "array":
        out = f"list<{schema_str(schema.get('items', {}), refs, depth + 1)}>"
    elif kind == "object" and isinstance(schema.get("additionalProperties"), dict):
        out = f"map<string, {schema_str(schema['additionalProperties'], refs, depth + 1)}>"
    elif kind == "object" and schema.get("properties") and depth < 2:
        fields = ", ".join(
            f"{k}: {schema_str(v, refs, depth + 1)}"
            for k, v in schema["properties"].items()
        )
        out = f"{{{fields}}}"
    else:
        out = kind
    return f"{out}|null" if schema.get("nullable") else out


def load_openapi(path: Path) -> dict[tuple[str, str], str]:
    spec = json.loads(path.read_text(encoding="utf-8"))
    refs = spec.get("components", {}).get("schemas", {})
    returns = {}
    for route, ops in spec["paths"].items():
        for method, op in ops.items():
            if not isinstance(op, dict):
                continue
            schema = (
                op.get("responses", {})
                .get("200", {})
                .get("content", {})
                .get("application/json", {})
                .get("schema", {})
            )
            value = schema.get("properties", {}).get("value", schema)
            if value:
                key = (method.upper(), route.lower())
                returns[key] = schema_str(value, refs)
    return returns


def fix_returns(line: str, endpoint: str) -> str:
    """Landax's generator drops the start of some generic return types; flag them and add OpenAPI's view."""
    if line.count("<") == line.count(">"):
        return line
    shown = line.removeprefix("Returns: ")
    method, _, url = endpoint.partition(" ")
    route = re.sub(r"^/api/v\d+", "", url.split("?")[0]).replace("(:id)", "({id})")
    found = OPENAPI_RETURNS.get((method, route.lower()), "")
    note = "truncated by Landax"
    if found.removesuffix("|null") not in (
        "",
        "string",
        "integer",
        "boolean",
        "number",
        "object",
    ):
        note += f"; {OPENAPI_LABEL} says `{found}`"
    fence = "``" if "`" in shown else "`"
    return f"Returns: {fence}{shown}{fence} ({note})"


def action_md(li: Tag) -> list[str]:
    title = li.find("div", class_="title", recursive=False)
    content = li.find("div", class_="content", recursive=False)
    method = text(title.find("div", class_="http-method"))
    name_div = title.find("div", class_="action-name")
    deprecated = name_div.find(class_="fn-deprecated-desc")
    paragraphs = content.find_all("p", recursive=False) if content else []
    endpoint = text(paragraphs[0]) if paragraphs else f"{method} {text(name_div)}"
    out = [f"### `{endpoint}`", ""]
    if deprecated:
        note = re.sub(r"^Deprecated\.?\s*", "", text(deprecated))
        out += [f"**Deprecated.** {note}".rstrip(), ""]
    if not content:
        return out
    for child in list(content.children)[1:]:
        if isinstance(child, NavigableString):
            if t := re.sub(r"\s+", " ", child).strip():
                out += [t, ""]
        elif child.name == "table":
            cols = max(
                (
                    sum(
                        int(td.get("colspan", 1))
                        for td in tr.find_all("td", recursive=False)
                    )
                    for tr in child.find_all("tr")
                ),
                default=2,
            )
            header = (
                ["Argument", "Type", "Description"]
                if cols >= 3
                else ["Argument", "Description"]
            )
            out += table_md(child, header)
        elif child.name == "p":
            codes = child.find_all("code")
            if codes and any("\n" in c.get_text() for c in codes):
                for c in codes:
                    out += code_block(c)
            elif t := text(child):
                if t.startswith("Returns:"):
                    t = fix_returns(t, endpoint)
                out += [t, ""]
        elif child.name not in ("hr",) and (t := text(child)):
            out += [t, ""]
    return out


def action_label(li: Tag) -> str:
    title = li.find("div", class_="title", recursive=False)
    name = title.find("div", class_="action-name")
    name = name.find(string=True, recursive=False) if name else ""
    return " ".join(
        filter(
            None, [text(title.find("div", class_="http-method")), (name or "").strip()]
        )
    )


def section_header(meta: Tag) -> tuple[str, str]:
    spans = meta.find_all("span", recursive=False)
    title = text(spans[0]) if spans else ""
    via = text(spans[1]).removeprefix("call via ").strip() if len(spans) > 1 else ""
    return title, via


def actions_of(meta: Tag) -> list[Tag]:
    nested = meta.find("ul", recursive=False)
    if nested:
        return nested.find_all("li", class_="action", recursive=False)
    acts = []
    for sib in meta.find_next_siblings("li"):
        if "meta" in sib.get("class", []):
            break
        if "action" in sib.get("class", []):
            acts.append(sib)
    return acts


def normalize(lines: list[str], resource: str, model: str) -> str:
    s = "\n".join(lines)
    if resource:
        s = re.sub(rf"/{re.escape(resource)}\b", "/{Resource}", s)
    return re.sub(rf"\b{re.escape(model)}\b", "{Model}", s)


def parse_card(li: Tag) -> dict:
    name_span = li.find("span", class_="metadata-name")
    name = text(name_span)
    bubble = li.find("span", class_="text-bubble", recursive=False)
    doc = li.find("div", class_="documentation", recursive=False)
    card = {
        "name": name,
        "category": text(bubble) if bubble else "",
        "description": text(doc),
        "tables": [],
        "action_sections": [],
    }
    for ul in li.find_all("ul", recursive=False):
        for meta in ul.find_all("li", class_="meta", recursive=False):
            title, via = section_header(meta)
            if title in ("OData actions", "Actions", "Model actions"):
                card["action_sections"].append((title, via, actions_of(meta)))
            elif table := meta.find("table", recursive=False):
                card["tables"].append((title, table))
    crud = [
        via for title, via, _ in card["action_sections"] if title == "OData actions"
    ]
    card["resource"] = crud[0].split("/")[-1] if crud else ""
    return card


TABLE_HEADERS = {
    "Properties": ["Name", "Type", "Flags", "Description"],
    "Relations": ["Name", "Target", "Join", "Description"],
    "Filter properties": ["Name", "Type", "Description"],
    "Permissions": ["Permission", "Meaning"],
}


def card_md(card: dict, standard: dict[str, str], version: str) -> list[str]:
    out = [f"# {card['name']}", ""]
    meta = []
    if card["category"]:
        meta.append(f"Category: {card['category']}")
    if card["resource"]:
        meta.append(f"Endpoint: `/api/{version}/{card['resource']}`")
    if meta:
        out += [". ".join(meta), ""]
    if card["description"]:
        out += [card["description"], ""]
    for title, table in card["tables"]:
        out += [
            f"## {title}",
            "",
            *table_md(table, TABLE_HEADERS.get(title, ["Name", "Value"])),
        ]
    for title, via, actions in card["action_sections"]:
        if not actions:
            continue
        out += [f"## {title}", "", f"Called via `{via}`.", ""]
        std_names = []
        for li in actions:
            lines = action_md(li)
            key = normalize(lines, card["resource"], card["name"])
            if key in standard:
                std_names.append(standard[key])
            else:
                out += lines
        if std_names:
            out += [
                "Standard actions (see [_standard-actions.md](_standard-actions.md)): "
                + ", ".join(std_names),
                "",
            ]
    return out


def function_md(li: Tag) -> list[str]:
    head = li.find("div", recursive=False)
    sig = text(head)
    out = [f"## `{sig}`", ""]
    if dep := li.find("div", class_="fn-deprecated-desc", recursive=False):
        out += [f"**{text(dep)}**", ""]
    if doc := li.find("div", class_="documentation", recursive=False):
        out += [text(doc), ""]
    if args := li.find("ul", class_="arguments"):
        out += table_md(args.find("table"), ["Argument", "Type", "Description"])
    return out


def write(path: Path, lines: list[str]) -> None:
    path.write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")


def load_source(path: Path) -> tuple[str, str]:
    raw = path.read_text(encoding="utf-8")
    match = re.search(r"/odata/(v\d+)|Landax API (v\d+)", raw[:500])
    version = match.group(1) or match.group(2)
    if 'class="line-content"' in raw:
        lines = BeautifulSoup(raw, "html.parser").select("td.line-content")
        raw = "\n".join(td.get_text() for td in lines)
    if re.search(r"</(int|string)>", raw):
        raise SystemExit(
            f"{path}: saved from the browser DOM, which mangles generics like list<int>. "
            "Save the view-source page instead."
        )
    # The page prints generics like list<int> unescaped; keep them as text.
    tags = "|".join(sorted(HTML_TAGS, key=len, reverse=True))
    return re.sub(rf"<(?!/?(?:{tags})\b|!)", "&lt;", raw), version


def convert(src: Path, out_root: Path, openapi: list[Path]) -> None:
    global OPENAPI_RETURNS, OPENAPI_LABEL
    source, version = load_source(src)
    out_dir = out_root / f"rest_{version}"
    # Prefer the spec for this version, else the newest one given.
    specs = sorted(openapi, key=lambda p: int(re.search(r"v(\d+)", p.name).group(1)))
    spec = next(
        (p for p in specs if f"_{version}." in p.name), specs[-1] if specs else None
    )
    OPENAPI_RETURNS = load_openapi(spec) if spec else {}
    OPENAPI_LABEL = f"`{spec.name}`" if spec else ""
    soup = BeautifulSoup(source, "html5lib")
    title = text(soup.find("h1"))
    notice = text(soup.find("div", class_="message"))

    cards = [
        parse_card(li)
        for li in soup.find_all("li", class_="structure-box")
        if li.find("span", class_="metadata-name")
    ]
    functions = soup.find("ul", class_="functions")
    function_items = (
        functions.find_all("li", class_="structure-box", recursive=False)
        if functions
        else []
    )

    counts: Counter[str] = Counter()
    example: dict[str, list[str]] = {}
    labels: dict[str, str] = {}
    models_with_actions = 0
    for card in cards:
        if not card["resource"]:
            continue
        models_with_actions += 1
        for _, _, actions in card["action_sections"]:
            for li in actions:
                key = normalize(action_md(li), card["resource"], card["name"])
                counts[key] += 1
                example.setdefault(key, key.splitlines())
                labels.setdefault(key, action_label(li))
    standard = {
        key: labels[key]
        for key, n in counts.items()
        if n >= models_with_actions * STANDARD_THRESHOLD
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("*.md"):
        old.unlink()

    index = [
        f"# {title}",
        "",
        notice,
        "",
        f"Generated from `{src.name}` by `scripts/rest_structure_to_markdown.py`.",
        "",
    ]
    index += [
        "- [_standard-actions.md](_standard-actions.md): actions shared by most models, written once",
        "- [_functions.md](_functions.md): top-level functions",
        "",
        "## Entities",
        "",
        "| Name | Category | Endpoint | Description |",
        "|---|---|---|---|",
    ]
    for card in sorted(cards, key=lambda c: c["name"].lower()):
        write(out_dir / f"{card['name']}.md", card_md(card, standard, version))
        endpoint = f"`{card['resource']}`" if card["resource"] else ""
        desc = card["description"].replace("|", "\\|")
        index.append(
            f"| [{card['name']}]({card['name']}.md) | {card['category']} | {endpoint} | {desc} |"
        )
    write(out_dir / "index.md", index)

    std = [
        "# Standard actions",
        "",
        f"Actions present, identically, on at least {STANDARD_THRESHOLD:.0%} of models. "
        "`{Resource}` is the model's endpoint (e.g. `Incidents`), `{Model}` its model name (e.g. `Incident`).",
        "",
    ]
    for key in sorted(standard, key=lambda k: -counts[k]):
        std += [
            *key.splitlines(),
            "",
            f"_Present on {counts[key]} of {models_with_actions} models._",
            "",
        ]
    write(out_dir / "_standard-actions.md", std)

    fn = [
        "# Top-level functions",
        "",
        "OData function imports (declared in `odata/vNN/$metadata`). The page gives no REST URL for them; "
        "deprecated ones name their REST replacement.",
        "",
    ]
    for li in function_items:
        fn += function_md(li)
    write(out_dir / "_functions.md", fn)

    print(
        f"{src.name}: {len(cards)} entities, {len(standard)} standard actions, {len(function_items)} functions -> {out_dir}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("html", type=Path, nargs="+", help="Saved structure page(s)")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("docs"),
        help="Output root; files go to <out>/rest_<version>/",
    )
    parser.add_argument(
        "--openapi",
        type=Path,
        action="append",
        default=[],
        help="OpenAPI spec(s) named openapi_vNN.json, used to repair broken return types",
    )
    args = parser.parse_args()
    for src in args.html:
        convert(src, args.out, args.openapi)


if __name__ == "__main__":
    main()
