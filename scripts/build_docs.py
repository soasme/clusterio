#!/usr/bin/env python3
"""Build the ClusterIO documentation site from docs/*.md into build/site/.

    python3 scripts/build_docs.py [OUT]

The pages are Markdown, so they read the same on GitHub. This script
renders the subset they use (headings, paragraphs, lists, tables, fenced
code, quotes, inline code, emphasis and links) with the standard library.
``<!-- include: path -->`` on a line of its own inserts a file from the
repository as a code block.
"""

from __future__ import annotations

import html
import json
import re
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
DEFAULT_OUT = ROOT / "build" / "site"
DOMAIN = "clusterio.julin.ai"
SITE_URL = f"https://{DOMAIN}"
REPO = "https://github.com/soasme/clusterio"
TAGLINE = "Build distributed applications with the Python you know."

# (section, slug, source, title, description). The first page is the home page.
PAGES = [
    ("Get Started", "", "index.md", "ClusterIO", TAGLINE),
    (
        "Get Started",
        "quickstart",
        "quickstart.md",
        "Quick start",
        "Install ClusterIO, share a dict, then run the same script on three nodes.",
    ),
    ("Guide", "data", "data.md", "Shared data", "dict, list and files that every node of the cluster shares."),
    (
        "Guide",
        "transactions",
        "transactions.md",
        "Transactions",
        "Functions that run atomically on every node, in log order, and clusterio.now().",
    ),
    (
        "Guide",
        "coordination",
        "coordination.md",
        "Coordination",
        "Lock, Semaphore, Event, Barrier, Queue and Set, as threading and queue have them, across the cluster.",
    ),
    (
        "Guide",
        "scheduling",
        "scheduling.md",
        "Scheduling",
        "Jobs on a schedule, as the schedule library and APScheduler have them, each run once on one node.",
    ),
    (
        "Guide",
        "futures",
        "futures.md",
        "Running tasks",
        "clusterio.executor: concurrent.futures with the cluster's nodes as workers.",
    ),
    (
        "Guide",
        "testing",
        "testing.md",
        "Testing your app",
        "clusterio.testing and pytest fixtures: a cluster in a test, its nodes stopped and cut off at will.",
    ),
    (
        "Guide",
        "configuration",
        "configuration.md",
        "Configuration and CLI",
        "CLUSTERIO_NODE, CLUSTERIO_PEERS, CLUSTERIO_DATA and clusterio run.",
    ),
    (
        "Guide",
        "kubernetes",
        "kubernetes.md",
        "Kubernetes",
        "A Helm chart: a node per pod, stable names for CLUSTERIO_PEERS, a volume per node.",
    ),
    (
        "Guide",
        "embedding",
        "embedding.md",
        "Embedding",
        "Cluster: choose the configuration in code, or run several nodes in one process.",
    ),
    (
        "Guide",
        "consistency",
        "consistency.md",
        "Consistency",
        "What a write and a read guarantee, and what happens without a majority.",
    ),
    (
        "Examples",
        "examples",
        "examples.md",
        "Examples",
        "An etcd-like key-value server, a work queue and a cron scheduler.",
    ),
    (
        "Internals",
        "architecture",
        "architecture.md",
        "Architecture",
        "Raft over TCP, a SQLite log and state machine, and a background thread.",
    ),
    (
        "Internals",
        "correctness",
        "correctness.md",
        "Correctness",
        "The Raft spec, its five safety properties, and the layers of tests.",
    ),
    ("Reference", "api", "api.md", "API reference", "Every public function and class of ClusterIO."),
    ("Reference", "changelog", "../CHANGELOG.md", "Changelog", "What changed in each release."),
]
TABS = [
    ("Get Started", ""),
    ("Guide", "data"),
    ("Examples", "examples"),
    ("Internals", "architecture"),
    ("Reference", "api"),
]

LOGO_SVG = """<svg class="brand-mark" viewBox="0 0 24 24" width="18" height="18" fill="none" aria-hidden="true">
  <rect x="3" y="3" width="18" height="18" rx="2" stroke="currentColor" stroke-width="2"/>
  <polygon points="12,7.5 16.5,15.5 7.5,15.5" stroke="var(--accent)" stroke-width="1.5" stroke-linejoin="round"/>
  <circle cx="12" cy="7.5" r="2" fill="var(--accent)"/><circle cx="16.5" cy="15.5" r="2" fill="var(--accent)"/>
  <circle cx="7.5" cy="15.5" r="2" fill="var(--accent)"/>
</svg>"""
GITHUB_SVG = """<svg width="18" height="18" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
  <path d="M12 .5C5.65.5.5 5.65.5 12c0 5.08 3.29 9.39 7.86 10.91.57.1.78-.25.78-.55v-1.94c-3.2.7-3.87-1.54-3.87-1.54-.52-1.33-1.28-1.68-1.28-1.68-1.05-.72.08-.7.08-.7 1.16.08 1.77 1.19 1.77 1.19 1.03 1.76 2.7 1.25 3.36.96.1-.75.4-1.25.73-1.54-2.55-.29-5.23-1.28-5.23-5.68 0-1.25.45-2.28 1.18-3.08-.12-.29-.51-1.46.11-3.04 0 0 .97-.31 3.17 1.18a11 11 0 0 1 5.78 0c2.2-1.49 3.17-1.18 3.17-1.18.62 1.58.23 2.75.11 3.04.74.8 1.18 1.83 1.18 3.08 0 4.41-2.69 5.38-5.25 5.67.41.36.78 1.06.78 2.14v3.17c0 .31.21.66.79.55A11.51 11.51 0 0 0 23.5 12C23.5 5.65 18.35.5 12 .5Z"/>
</svg>"""

# Syntax highlighting: Python and shell.
PY_KW = set(
    "from import as class def return if elif else for while in not and or is pass assert raise "
    "lambda True False None with try except finally yield async await global nonlocal break continue".split()
)
PY_BI = set("print len range dict list set tuple str int float bool open isinstance super object type".split())
CLUSTERIO = set("clusterio Cluster Unavailable transaction lock now listdir remove".split())
PY_TOK = re.compile(
    r'(#[^\n]*)|("""[\s\S]*?"""|\'\'\'[\s\S]*?\'\'\'|[rbf]?"(?:\\.|[^"\\\n])*"|[rbf]?\'(?:\\.|[^\'\\\n])*\')'
    r"|(@[A-Za-z_][\w.]*)|(\b\d+(?:\.\d+)?\b)|(\b[A-Za-z_]\w*\b)"
)
SH_TOK = re.compile(r'(#[^\n]*)|("(?:\\.|[^"\\\n])*"|\'[^\'\n]*\')|(^\$ )', re.M)


def highlight(code: str, lang: str) -> str:
    if lang in ("python", "py"):
        tok, kinds = PY_TOK, ("cmt", "str", "dec", "num", None)
    elif lang in ("sh", "bash", "console"):
        tok, kinds = SH_TOK, ("cmt", "str", "prompt")
    else:
        return html.escape(code)
    out, last = [], 0
    for m in tok.finditer(code):
        out.append(html.escape(code[last : m.start()]))
        last = m.end()
        i = m.lastindex or 1
        text = m.group(i)
        kind = kinds[i - 1]
        if kind is None:  # an identifier
            kind = "kw" if text in PY_KW else "tt" if text in CLUSTERIO else "bi" if text in PY_BI else None
        out.append(f'<span class="tok-{kind}">{html.escape(text)}</span>' if kind else html.escape(text))
    out.append(html.escape(code[last:]))
    return "".join(out)


# Markdown.
def slugify(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", re.sub(r"<[^>]+>|`", "", text).lower()).strip("-")


def link(href: str, rel_root: str) -> str:
    """A link to another page's Markdown goes to its HTML; a link into the repository goes to GitHub."""
    if href.startswith(("http://", "https://", "#", "mailto:")):
        return href
    path, _, anchor = href.partition("#")
    anchor = f"#{anchor}" if anchor else ""
    for _, slug, source, _, _ in PAGES:
        if Path(path).name == Path(source).name and path.endswith(".md"):
            return f"{rel_root}{slug + '/' if slug else ''}index.html{anchor}"
    target = (DOCS / path).resolve().relative_to(ROOT)
    kind = "tree" if (ROOT / target).is_dir() else "blob"
    return f"{REPO}/{kind}/main/{target.as_posix()}{anchor}"


def inline(text: str, rel_root: str) -> str:
    codes: list[str] = []

    def keep(m: re.Match[str]) -> str:
        codes.append(f"<code>{html.escape(m.group(1))}</code>")
        return f"\x00{len(codes) - 1}\x00"

    text = re.sub(r"`([^`]+)`", keep, text)
    text = html.escape(text, quote=False)
    text = re.sub(
        r"\[([^\]]+)\]\(([^)\s]+)\)",
        lambda m: f'<a href="{html.escape(link(m.group(2), rel_root))}">{m.group(1)}</a>',
        text,
    )
    text = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", text)
    text = re.sub(r"(?<![\w*])\*(?!\s)(.+?)(?<!\s)\*(?![\w*])", r"<em>\1</em>", text)
    return re.sub(r"\x00(\d+)\x00", lambda m: codes[int(m.group(1))], text)


def code_block(code: str, lang: str, title: str = "") -> str:
    return (
        '<div class="code-wrap"><div class="code-head">'
        f'<span class="code-label">{html.escape(title or {"py": "python"}.get(lang, lang) or "text")}</span>'
        '<div class="code-actions"><button type="button" class="code-copy" aria-label="Copy code">Copy</button></div>'
        f'</div><pre class="code-pre"><code>{highlight(code.rstrip(), lang)}</code></pre></div>'
    )


def render(md: str, rel_root: str) -> tuple[str, list[tuple[str, str, str]], str]:
    """Markdown to HTML; returns the body, the table of contents, and the first heading."""
    lines = md.splitlines()
    out: list[str] = []
    toc: list[tuple[str, str, str]] = []
    title = ""
    i = 0
    while i < len(lines):
        line = lines[i]
        if not line.strip():
            i += 1
        elif m := re.match(r"<!-- include: (\S+) -->$", line):
            path = m.group(1)
            out.append(code_block((ROOT / path).read_text(), "python" if path.endswith(".py") else "", path))
            i += 1
        elif line.startswith("```"):
            lang = line[3:].strip()
            j = i + 1
            while not lines[j].startswith("```"):
                j += 1
            out.append(code_block("\n".join(lines[i + 1 : j]), lang))
            i = j + 1
        elif m := re.match(r"(#{1,4}) (.*)", line):
            level, text = len(m.group(1)), m.group(2)
            if level == 1:
                title = title or text
            else:
                hid = slugify(text)
                tag = f"h{level}"
                if level in (2, 3):
                    toc.append((tag, hid, re.sub(r"`", "", text)))
                out.append(
                    f'<{tag} id="{hid}">{inline(text, rel_root)}'
                    f'<a class="anchor" href="#{hid}" aria-label="Link to this section">#</a></{tag}>'
                )
            i += 1
        elif line.startswith("|"):
            rows = []
            while i < len(lines) and lines[i].startswith("|"):
                rows.append([c.strip() for c in lines[i].strip().strip("|").split("|")])
                i += 1
            head, body = rows[0], rows[2:]
            th = "".join(f"<th>{inline(c, rel_root)}</th>" for c in head)
            trs = "".join("<tr>" + "".join(f"<td>{inline(c, rel_root)}</td>" for c in r) + "</tr>" for r in body)
            out.append(f'<div class="table-wrap"><table><thead><tr>{th}</tr></thead><tbody>{trs}</tbody></table></div>')
        elif line.startswith("> "):
            quote = []
            while i < len(lines) and lines[i].startswith(">"):
                quote.append(lines[i][1:].strip())
                i += 1
            first, _, rest = " ".join(quote).partition(" ")
            if first in ("**Note**", "**Warning**"):
                kind = first.strip("*").lower()
                out.append(
                    f'<div class="admonition {kind}"><div class="admonition-title">{kind.title()}</div>'
                    f'<div class="admonition-body"><p>{inline(rest, rel_root)}</p></div></div>'
                )
            else:
                out.append(f"<blockquote><p>{inline(' '.join(quote), rel_root)}</p></blockquote>")
        elif re.match(r"(- |\d+\. )", line):
            ordered = not line.startswith("- ")
            items: list[str] = []
            while i < len(lines) and (re.match(r"(- |\d+\. )", lines[i]) or lines[i].startswith("  ")):
                if re.match(r"(- |\d+\. )", lines[i]):
                    items.append(re.sub(r"^(- |\d+\. )", "", lines[i]))
                else:
                    items[-1] += " " + lines[i].strip()
                i += 1
            tag = "ol" if ordered else "ul"
            out.append(f"<{tag}>" + "".join(f"<li>{inline(t, rel_root)}</li>" for t in items) + f"</{tag}>")
        else:
            para = []
            while (
                i < len(lines) and lines[i].strip() and not re.match(r"(```|#|\||> |- |\d+\. |<!-- include)", lines[i])
            ):
                para.append(lines[i].strip())
                i += 1
            out.append(f"<p>{inline(' '.join(para), rel_root)}</p>")
    return "\n".join(out), toc, title


# Pages.
def href(slug: str) -> str:
    return f"{slug}/index.html" if slug else "index.html"


def render_page(idx: int, version: str) -> tuple[str, list[dict[str, str]]]:
    section, slug, source, title, desc = PAGES[idx]
    rel_root = "../" * len(slug.split("/")) if slug else ""
    body, toc, _ = render((DOCS / source).read_text(), rel_root)

    groups: dict[str, list[str]] = {}
    for sec, s, _, t, _ in PAGES:
        active = ' class="active"' if s == slug else ""
        groups.setdefault(sec, []).append(f'<li><a href="{rel_root}{href(s)}"{active}>{html.escape(t)}</a></li>')
    sidebar = "".join(
        f'<div class="nav-group"><div class="nav-group-title">{html.escape(sec)}</div><ul class="nav-list">{"".join(items)}</ul></div>'
        for sec, items in groups.items()
    )
    active = ' class="active"'
    nav = "".join(f'<a href="{rel_root}{href(s)}"{active if t == section else ""}>{t}</a>' for t, s in TABS)
    h3 = ' class="toc-h3"'
    toc_html = "".join(
        f'<li{h3 if tag == "h3" else ""}><a href="#{hid}">{html.escape(label)}</a></li>' for tag, hid, label in toc
    )
    toc_col = (
        f'<aside class="toc-col" aria-label="On this page"><div class="toc-title">On this page</div><ul class="toc-list">{toc_html}</ul></aside>'
        if toc
        else '<aside class="toc-col"></aside>'
    )
    prev = PAGES[idx - 1] if idx else None
    nxt = PAGES[idx + 1] if idx + 1 < len(PAGES) else None
    pager = (
        f'<a class="pager-link" href="{rel_root}{href(prev[1])}">&larr; {html.escape(prev[3])}</a>'
        if prev
        else "<span></span>"
    ) + (
        f'<a class="pager-link" href="{rel_root}{href(nxt[1])}">{html.escape(nxt[3])} &rarr;</a>'
        if nxt
        else "<span></span>"
    )
    page_title = f"ClusterIO — {TAGLINE}" if not slug else f"{title} — ClusterIO"
    url = f"{SITE_URL}/{slug + '/' if slug else ''}"
    ld = {
        "@context": "https://schema.org",
        "@type": "SoftwareSourceCode" if not slug else "TechArticle",
        "name" if not slug else "headline": title,
        "description": desc,
        "url": url,
        "codeRepository": REPO,
        "programmingLanguage": "Python",
        "license": "https://opensource.org/licenses/MIT",
        "version": version,
        "author": {"@type": "Person", "name": "Ju Lin"},
    }
    ld_json = json.dumps(ld).replace("</", "<\\/")
    doc = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{html.escape(page_title)}</title>
<meta name="description" content="{html.escape(desc)}">
<link rel="canonical" href="{url}">
<link rel="icon" type="image/svg+xml" href="{rel_root}assets/logo.svg">
<link rel="manifest" href="{rel_root}manifest.webmanifest">
<meta name="theme-color" content="#ffffff" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#141413" media="(prefers-color-scheme: dark)">
<meta property="og:type" content="{"website" if not slug else "article"}">
<meta property="og:site_name" content="ClusterIO">
<meta property="og:title" content="{html.escape(page_title)}">
<meta property="og:description" content="{html.escape(desc)}">
<meta property="og:url" content="{url}">
<meta name="twitter:card" content="summary">
<script type="application/ld+json">{ld_json}</script>
<script>(function(){{try{{var t=localStorage.getItem("clusterio-docs-theme");if(t)document.documentElement.setAttribute("data-theme",t);}}catch(_){{}}}})();</script>
<link rel="stylesheet" href="{rel_root}assets/docs.css">
</head>
<body data-root="{rel_root}">
<header class="site-header">
  <div class="header-inner">
    <div class="header-left">
      <button class="menu-toggle" id="menu-toggle" type="button" aria-label="Menu">&#9776;</button>
      <a class="brand" href="{rel_root}index.html">{LOGO_SVG}<span>ClusterIO</span><span class="version-tag">{html.escape(version)}</span></a>
      <nav class="top-nav" aria-label="Primary navigation">{nav}</nav>
    </div>
    <div class="header-right">
      <button class="search-trigger" id="search-trigger" type="button"><span>Search</span><kbd>&#8984;K</kbd></button>
      <button class="icon-btn" id="theme-toggle" type="button" title="Toggle theme" aria-label="Toggle theme">&#9790;</button>
      <a class="icon-btn" href="{REPO}" target="_blank" rel="noopener" title="GitHub" aria-label="GitHub">{GITHUB_SVG}</a>
    </div>
  </div>
</header>
<div class="sidebar-backdrop" id="sidebar-backdrop"></div>
<div class="layout">
  <nav class="sidebar" id="sidebar" aria-label="Documentation sidebar">{sidebar}</nav>
  <main class="content-col">
    <article class="content-inner">
      <div class="breadcrumbs">{html.escape(section)}</div>
      <h1>{html.escape(title)}</h1>
      {body}
      <nav class="page-pager" aria-label="Page pagination">{pager}</nav>
    </article>
  </main>
  {toc_col}
</div>
<div class="search-backdrop" id="search-backdrop" role="dialog" aria-modal="true" aria-label="Search documentation">
  <div class="search-modal">
    <div class="search-input-wrap"><input class="search-input" id="search-input" type="search" placeholder="Search the documentation..." autocomplete="off"></div>
    <div class="search-results" id="search-results"></div>
  </div>
</div>
<script src="{rel_root}assets/docs.js"></script>
</body>
</html>
"""
    plain = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", body)).strip()
    entries = [
        {"kind": "page", "title": title, "section": section, "desc": desc, "url": href(slug), "text": plain[:1500]}
    ]
    entries += [
        {
            "kind": "section",
            "title": label,
            "section": f"{section} / {title}",
            "desc": "",
            "url": f"{href(slug)}#{hid}",
            "text": label,
        }
        for _, hid, label in toc
    ]
    return doc, entries


def verify_links(out: Path) -> None:
    broken = []
    for page in out.rglob("*.html"):
        for target in re.findall(r'href="([^"#]+)[^"]*"', page.read_text()):
            if not target.startswith(("http://", "https://", "mailto:")) and not (page.parent / target).exists():
                broken.append(f"{page.relative_to(out)} -> {target}")
    if broken:
        raise SystemExit("Broken internal links:\n  " + "\n  ".join(broken))


def build(out: Path) -> None:
    if out.exists():
        shutil.rmtree(out)
    (out / "assets").mkdir(parents=True)
    for asset in (DOCS / "assets").iterdir():
        shutil.copy2(asset, out / "assets" / asset.name)
    shutil.copy2(DOCS / "assets" / "logo.svg", out / "favicon.svg")
    version = re.search(r'^version = "([^"]+)"', (ROOT / "pyproject.toml").read_text(), re.M).group(1)  # type: ignore[union-attr]

    index: list[dict[str, str]] = []
    for i, (_, slug, source, _, _) in enumerate(PAGES):
        doc, entries = render_page(i, version)
        index += entries
        dest = out / href(slug)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(doc)
        if not source.startswith(".."):
            shutil.copy2(DOCS / source, out / Path(source).name)  # the Markdown too, for agents
    (out / "assets" / "search-index.json").write_text(json.dumps(index))

    (out / "CNAME").write_text(f"{DOMAIN}\n")
    (out / ".nojekyll").write_text("")
    (out / "robots.txt").write_text(f"User-agent: *\nAllow: /\n\nSitemap: {SITE_URL}/sitemap.xml\n")
    manifest = {
        "name": "ClusterIO",
        "short_name": "ClusterIO",
        "description": TAGLINE,
        "start_url": "/",
        "display": "browser",
        "background_color": "#ffffff",
        "theme_color": "#4338ca",
        "icons": [{"src": "/assets/logo.svg", "sizes": "any", "type": "image/svg+xml"}],
    }
    (out / "manifest.webmanifest").write_text(json.dumps(manifest, indent=2) + "\n")
    urls = "\n".join(f"  <url><loc>{SITE_URL}/{slug + '/' if slug else ''}</loc></url>" for _, slug, _, _, _ in PAGES)
    (out / "sitemap.xml").write_text(
        f'<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n{urls}\n</urlset>\n'
    )

    # llms.txt indexes the pages; llms-full.txt is every page and the agent skill in one file.
    llms = [
        f"# ClusterIO\n\n> {TAGLINE}\n",
        f"Everything in one file: [{SITE_URL}/llms-full.txt]({SITE_URL}/llms-full.txt)\n",
    ]
    llms.append(
        f"## Agent skill\n\n- [ClusterIO skill]({SITE_URL}/skills/clusterio/SKILL.md): how to build with ClusterIO, for coding agents\n"
    )
    llms.append("## Documentation\n")
    llms += [
        f"- [{t}]({SITE_URL}/{Path(src).name if not src.startswith('..') else s + '/'}): {d}"
        for _, s, src, t, d in PAGES
    ]
    (out / "llms.txt").write_text("\n".join(llms) + "\n")
    skill = ROOT / "skills" / "clusterio" / "SKILL.md"
    (out / "skills" / "clusterio").mkdir(parents=True)
    shutil.copy2(skill, out / "skills" / "clusterio" / "SKILL.md")
    full = [f"# ClusterIO {version}\n\n> {TAGLINE}\n\nWebsite: {SITE_URL}/\nRepository: {REPO}\n"]
    for path in [skill] + [DOCS / src for _, _, src, _, _ in PAGES]:
        full.append(f"---\n\n<!-- source: {path.resolve().relative_to(ROOT)} -->\n\n{path.read_text().strip()}\n")
    (out / "llms-full.txt").write_text("\n".join(full))

    verify_links(out)
    print(f"Built {len(PAGES)} pages into {out} ({len(index)} search entries)")


if __name__ == "__main__":
    build(Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_OUT)
