from __future__ import annotations

from io import BytesIO
import re
import zipfile
from urllib.parse import urlparse
from xml.etree import ElementTree as ET

from pypdf import PdfReader


URL_RE = re.compile(r"https?://[^\s<>\"]+", flags=re.IGNORECASE)
DOMAIN_RE = re.compile(r"\b(?:www\.)?[a-z0-9а-яё.-]+\.[a-zа-яё]{2,}(?:/[^\s<>\"]*)?", flags=re.IGNORECASE)

_PSEUDO_HOSTS = {
    "word.document",
    "excel.sheet",
    "powerpoint.presentation",
    "visio.drawing",
    "opendocument.text",
    "opendocument.spreadsheet",
}


def extract_urls_from_text(text: str) -> list[str]:
    result: list[str] = []
    for raw in URL_RE.findall(text or ""):
        result.append(raw.rstrip(".,);]}>"))
    return result


def extract_domain_like_urls_from_text(text: str) -> list[str]:
    result: list[str] = []
    for raw in DOMAIN_RE.findall(text or ""):
        candidate = raw.strip().rstrip(".,);]}>")
        low = candidate.lower()
        if "@" in low:
            continue
        if low.startswith(("http://", "https://")):
            if not is_plausible_domain_url(candidate):
                continue
            result.append(candidate)
            continue
        if "." not in low:
            continue
        candidate = f"https://{candidate}"
        if not is_plausible_domain_url(candidate):
            continue
        result.append(candidate)
    deduped: list[str] = []
    seen: set[str] = set()
    for item in result:
        key = item.lower()
        if key in seen:
            continue
        seen.add(key)
        deduped.append(item)
    return deduped


def is_plausible_domain_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").strip(".").lower()
    if not host or "." not in host:
        return False
    if host in _PSEUDO_HOSTS:
        return False
    if host.endswith((".document", ".sheet", ".presentation", ".drawing")):
        return False
    labels = [label for label in host.split(".") if label]
    if len(labels) < 2:
        return False
    tld = labels[-1]
    if len(tld) < 2 or not re.fullmatch(r"[a-zа-яё]{2,}", tld, flags=re.IGNORECASE):
        return False
    if any(label in {"word", "excel", "powerpoint", "visio", "opendocument"} for label in labels):
        return False
    return True


def extract_docx_text(content: bytes) -> str:
    with zipfile.ZipFile(BytesIO(content)) as archive:
        xml_bytes = archive.read("word/document.xml")
    root = ET.fromstring(xml_bytes)
    chunks = [node.text for node in root.iter() if node.text]
    return " ".join(chunks)


def extract_docx_hyperlinks(content: bytes) -> list[str]:
    try:
        with zipfile.ZipFile(BytesIO(content)) as archive:
            rels_bytes = archive.read("word/_rels/document.xml.rels")
    except Exception:
        return []

    try:
        root = ET.fromstring(rels_bytes)
    except Exception:
        return []

    result: list[str] = []
    seen: set[str] = set()
    for elem in root.iter():
        target = elem.attrib.get("Target")
        mode = elem.attrib.get("TargetMode", "")
        if not target or mode.lower() != "external":
            continue
        candidate = target.strip()
        if not candidate.lower().startswith(("http://", "https://")):
            continue
        key = candidate.lower()
        if key in seen:
            continue
        seen.add(key)
        result.append(candidate)
    return result


def extract_pdf_text(content: bytes) -> str:
    reader = PdfReader(BytesIO(content))
    return "\n".join((page.extract_text() or "") for page in reader.pages)


def extract_legacy_doc_text(content: bytes) -> str:
    # Best-effort fallback for binary .doc files without external tooling.
    chunks: list[str] = []
    for encoding in ("utf-8", "utf-16le", "cp1251", "latin-1"):
        try:
            decoded = content.decode(encoding, errors="ignore")
        except Exception:
            continue
        if decoded:
            chunks.append(decoded)
    return "\n".join(chunks)


def extract_notice_text_from_response(response) -> str:
    url = (response.url or "").lower()
    content_type = (response.headers.get("Content-Type") or "").lower()
    content = response.content

    if url.endswith(".docx") or "wordprocessingml.document" in content_type:
        return extract_docx_text(content)
    if url.endswith(".pdf") or "application/pdf" in content_type:
        return extract_pdf_text(content)
    if url.endswith(".doc") or "msword" in content_type or "octet-stream" in content_type:
        return extract_legacy_doc_text(content)
    return extract_legacy_doc_text(content)


def extract_notice_hyperlinks_from_response(response) -> list[str]:
    url = (response.url or "").lower()
    content_type = (response.headers.get("Content-Type") or "").lower()
    content = response.content

    if url.endswith(".docx") or "wordprocessingml.document" in content_type:
        return extract_docx_hyperlinks(content)
    return []
