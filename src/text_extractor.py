"""Structured text extraction from archived web pages.

Parses the page HTML and produces a JSON-serialisable dict that preserves
*where* each piece of text was placed on the page (semantic hierarchy),
while stripping Wayback Machine toolbar injections.
"""

import re
from bs4 import BeautifulSoup, NavigableString, Tag
from typing import Dict, List, Any


# ── Wayback Machine cleanup ──────────────────────────────────────────

_WAYBACK_IDS = frozenset({
    "wm-ipp-base", "wm-ipp", "wm-ipp-print", "wm-ipp-inside",
    "donato", "wm-btns", "wm-credit", "wm-expand",
    "playback", "__wb_playback",
})

# Tags that never contain user-visible text
_SKIP_TAGS = frozenset({
    "script", "style", "noscript", "iframe", "svg", "meta",
    "link", "head", "br", "hr", "input", "button",
    "video", "audio", "canvas", "map", "object", "embed",
})

# Structural containers — recurse into their children
_CONTAINER_TAGS = frozenset({
    "html", "body", "header", "nav", "main", "article", "section",
    "aside", "footer", "div", "form", "table", "thead", "tbody",
    "tfoot", "tr", "ul", "ol", "dl", "figure", "details",
    "fieldset", "blockquote", "address",
})

_WAYBACK_URL_RE = re.compile(r"/web/\d+[a-z_]*/(.+)")


class TextExtractor:
    """Extract structured text from a page's HTML source."""

    def extract(self, html: str) -> Dict[str, Any]:
        soup = BeautifulSoup(html, "html.parser")
        self._strip_wayback(soup)

        # Grab metadata BEFORE stripping <head>
        title = self._title(soup)
        meta_desc = self._meta_desc(soup)

        self._strip_tags(soup, _SKIP_TAGS)

        body = soup.body if soup.body else soup

        return {
            "page_title": title,
            "meta_description": meta_desc,
            "full_text": body.get_text(separator=" ", strip=True),
            "structure": self._walk(body),
            "links": self._links(body),
        }

    # ── Cleanup helpers ───────────────────────────────────────────────

    def _strip_wayback(self, soup: BeautifulSoup) -> None:
        """Remove Wayback Machine toolbar and injected assets."""
        for id_ in _WAYBACK_IDS:
            el = soup.find(id=id_)
            if el:
                el.decompose()

        for tag in soup.find_all("script"):
            src = tag.get("src", "")
            text = tag.string or ""
            if "archive.org" in src or "_wm." in text or "wombat" in text.lower():
                tag.decompose()

        for tag in soup.find_all("link"):
            if "archive.org" in tag.get("href", ""):
                tag.decompose()

    @staticmethod
    def _strip_tags(soup: BeautifulSoup, tags: frozenset) -> None:
        for name in tags:
            for el in soup.find_all(name):
                el.decompose()

    # ── Metadata ──────────────────────────────────────────────────────

    @staticmethod
    def _title(soup: BeautifulSoup) -> str:
        tag = soup.find("title")
        return tag.get_text(strip=True) if tag else ""

    @staticmethod
    def _meta_desc(soup: BeautifulSoup) -> str:
        tag = soup.find("meta", attrs={"name": "description"})
        return tag.get("content", "") if tag else ""

    # ── Recursive tree walk ───────────────────────────────────────────

    def _walk(self, element: Tag) -> List[Dict[str, Any]]:
        """
        Walk the DOM and produce a list of nodes.

        Container tags (div, section, header, …) recurse into children.
        Leaf tags (p, h1-h6, span, li, td, a, …) record their text directly.
        """
        nodes: List[Dict[str, Any]] = []
        if element is None:
            return nodes

        for child in element.children:
            if isinstance(child, NavigableString):
                text = child.strip()
                if text:
                    nodes.append({"tag": "#text", "text": text})
                continue

            if not isinstance(child, Tag):
                continue

            tag_name = child.name.lower()
            text = child.get_text(separator=" ", strip=True)
            if not text:
                continue

            node: Dict[str, Any] = {"tag": tag_name}

            if tag_name in _CONTAINER_TAGS:
                children = self._walk(child)
                if children:
                    node["children"] = children
                else:
                    node["text"] = text
            else:
                node["text"] = text

            # Keep useful attributes
            if tag_name == "a" and child.get("href"):
                node["href"] = self._unwrap_wayback_href(child["href"])
            if tag_name == "img" and child.get("alt"):
                node["alt"] = child["alt"]

            nodes.append(node)

        return nodes

    # ── Link extraction ───────────────────────────────────────────────

    def _links(self, element: Tag) -> List[Dict[str, str]]:
        """Flat list of all links with their visible text."""
        result: List[Dict[str, str]] = []
        for a in element.find_all("a", href=True):
            text = a.get_text(strip=True)
            if text:
                result.append({
                    "text": text,
                    "href": self._unwrap_wayback_href(a["href"]),
                })
        return result

    @staticmethod
    def _unwrap_wayback_href(href: str) -> str:
        """
        Convert a Wayback-rewritten URL back to the original.

        ``/web/20151101123456/http://example.com`` → ``http://example.com``
        """
        m = _WAYBACK_URL_RE.search(href)
        if m:
            original = m.group(1)
            if not original.startswith(("http://", "https://", "//")):
                original = "http://" + original
            return original
        return href
