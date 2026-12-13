# =============================================================================
# PRODUCTION-GRADE SANCTIONS DATA SCRAPER + MYSQL AUTO-SYNC (Single-cell Jupyter)
# =============================================================================
# Upgrades in this version:
#   - True low-memory XML streaming (iterparse -> JSONL -> chunked CSV)
#   - Safe lxml memory clearing (only after record end; never wipes children)
#   - Known sanctions container tags + non-leaf fallback heuristic + recursive flatten
#   - Accurate .xlsx vs .zip detection (prevents unzipping Excel internals)
#   - Row-scoped filenames (prevents same-country feeds from overwriting each other)
#   - Thread-local requests.Session pooling + per-host rate limiting + 304 caching
#   - Atomic folder swap (_staging -> latest) safe for Windows file locks
#   - Automatic one-time mapped sync into MySQL (sanctions_records + sanctions_metadata)
# =============================================================================

import os
import re
import csv
import json
import time
import hashlib
import logging
import zipfile
import gzip
import shutil
import threading
from pathlib import Path
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock
from collections import defaultdict
from urllib.parse import urlparse, quote_plus
from difflib import SequenceMatcher

import openpyxl
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from lxml import etree
import pdfplumber
from charset_normalizer import from_bytes
from deep_translator import GoogleTranslator
from sqlalchemy import create_engine, text

try:
    import pytesseract
    HAS_TESSERACT = True
except ImportError:
    HAS_TESSERACT = False

# =============================================================================
# 1. TOP-LEVEL CONFIGURATION
# =============================================================================
INPUT_XLSX          = r"C:\Users\CHANDRAKANTH\sanctions test.xlsx"
OUT_DIR             = Path(r"C:\Users\CHANDRAKANTH\sanctions_output-12-02")
MAX_WORKERS         = 4
MAX_ATTEMPTS        = 4
HOST_DELAY          = 2.0        # seconds between same-host requests
CONN_TIMEOUT        = 30         # bumped from 20 for slower gov APIs (e.g. France)
READ_TIMEOUT        = 60
LOG_EVERY_MB        = 10
SKIP_UNCHANGED      = True
XML_MODE            = "join"     # "join" | "index"
ONLY_COUNTRIES      = []         # e.g. ["USA", "UN"] -> empty = all
TRANSLATE_TO_EN     = True
TRANSLATE_HEADERS   = True
TRANSLATE_IN_PLACE  = True
CSV_CHUNK_SIZE      = 10_000     # rows per chunk when streaming JSONL -> CSV

# --- MYSQL SYNC CONFIGURATION ---
SYNC_TO_MYSQL       = True
MAPPING_FILE        = Path(r"C:\Users\CHANDRAKANTH\mapping.json")
MYSQL_USER          = "root"              # <-- change to your MySQL username
MYSQL_PASSWORD      = "mypass"     # <-- change to your MySQL password
MYSQL_HOST          = "localhost"
MYSQL_PORT          = 3306
MYSQL_DB            = "sanctions_db"
MYSQL_CHUNK_SIZE    = 500                 # safe batch size for wide TEXT/MEDIUMTEXT rows

ENGLISH_ENTITIES = {
    "usa", "united states", "us", "united states of america",
    "un", "united nations", "uk", "united kingdom", "great britain",
    "australia", "canada", "eu", "european union", "india",
    "new zealand", "singapore", "ireland", "south africa",
}

KNOWN_RECORD_TAGS = {
    "INDIVIDUAL", "ENTITY",       # UN
    "Designation",                # UK
    "sanctionEntity",             # EU
    "entity", "sdnEntry",         # USA (OFAC Enhanced / SDN)
    "target", "record",           # Switzerland / generic
}

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_4) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36 Edg/124.0.0.0",
]

# =============================================================================
# 2. LOGGING & HELPERS
# =============================================================================
def setup_logging(log_path: Path) -> logging.Logger:
    logger = logging.getLogger("sanctions_scraper")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s",
                            datefmt="%Y-%m-%d %H:%M:%S")
    fh = logging.FileHandler(log_path, encoding="utf-8", mode="w")
    fh.setFormatter(fmt)
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger

def normalize_header(h) -> str:
    if h is None:
        return ""
    return re.sub(r"\s+", " ", str(h).strip().lower())

def fuzzy_match(header: str, candidates: list[str], threshold: float = 0.72) -> str | None:
    header = normalize_header(header)
    best, best_score = None, 0.0
    for c in candidates:
        score = SequenceMatcher(None, header, normalize_header(c)).ratio()
        if score > best_score:
            best_score, best = score, c
    return best if best_score >= threshold else None

def is_non_latin(text: str) -> bool:
    if not text:
        return False
    for ch in text:
        code = ord(ch)
        if (0x0400 <= code <= 0x04FF or 0x0600 <= code <= 0x06FF or
            0x4E00 <= code <= 0x9FFF or 0x3400 <= code <= 0x4DBF or
            0x0590 <= code <= 0x05FF or 0x0E00 <= code <= 0x0E7F):
            return True
    return False

def should_translate_entity(entity: str) -> bool:
    return TRANSLATE_TO_EN and normalize_header(entity) not in ENGLISH_ENTITIES

def safe_filename(name: str, max_len: int = 80) -> str:
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", str(name))
    name = re.sub(r"\s+", "_", name.strip())
    return name[:max_len].rstrip("._") or "file"

def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()

_thread_local = threading.local()

def get_session() -> requests.Session:
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        retries = Retry(
            total=MAX_ATTEMPTS,
            backoff_factor=1.5,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET", "HEAD"],
        )
        adapter = HTTPAdapter(max_retries=retries, pool_connections=10, pool_maxsize=10)
        s.mount("https://", adapter)
        s.mount("http://", adapter)
        _thread_local.session = s
    return _thread_local.session

# =============================================================================
# 3. EXCEL INPUT PARSER (openpyxl + hyperlinks + fuzzy headers)
# =============================================================================
def load_source_list(xlsx_path: str | Path) -> list[dict]:
    wb = openpyxl.load_workbook(xlsx_path, data_only=False)
    ws = wb.active

    headers = [str(c.value).strip() if c.value else f"col_{c.column}" for c in ws[1]]
    targets = {
        "country": ["Country/Entity", "Country", "Entity", "Jurisdiction", "Source"],
        "description": ["Files Description", "Description", "File Description", "Title"],
        "fmt": ["Format", "File Format", "Type"],
        "url": ["Downloadable URL", "Download URL", "URL", "Link", "Download Link"],
        "home": ["Home Page URL", "Homepage", "Source URL", "Home"],
        "freq": ["Update Frequency", "Frequency", "Update"],
        "entitled": ["Entitled With", "Entitled", "Authority"],
        "record_tag": ["Record Tag", "XML Tag", "XML Record Tag"],  # optional override column
    }

    col_map = {}
    for key, candidates in targets.items():
        norm_cands = [normalize_header(c) for c in candidates]
        for i, h in enumerate(headers):
            if normalize_header(h) in norm_cands:
                col_map[key] = i
                break
        if key not in col_map:
            for i, h in enumerate(headers):
                if fuzzy_match(h, candidates):
                    col_map[key] = i
                    break

    if "url" not in col_map:
        raise ValueError("Could not find a Downloadable URL column")

    sources = []
    last_country = ""
    for row_idx, row in enumerate(ws.iter_rows(min_row=2, values_only=False), start=2):
        def cell_val(key):
            idx = col_map.get(key)
            if idx is None or row[idx].value is None:
                return ""
            return str(row[idx].value).strip()

        country = cell_val("country") or last_country
        if country:
            last_country = country
        if ONLY_COUNTRIES and country not in ONLY_COUNTRIES:
            continue

        desc = cell_val("description").lower()
        if "skip for now" in desc or desc == "skip":
            continue

        url_cell = row[col_map["url"]]
        url = ""
        if url_cell.hyperlink and url_cell.hyperlink.target:
            url = url_cell.hyperlink.target.strip()
        elif url_cell.value:
            url = str(url_cell.value).strip()

        if not url.startswith(("http://", "https://")):
            urls = re.findall(r"https?://[^\s,;|]+", str(url_cell.value or ""))
            if not urls:
                continue
            url = urls[0]

        sources.append({
            "row": row_idx,
            "country": country or "Unknown",
            "description": cell_val("description"),
            "format": cell_val("fmt"),
            "url": url,
            "home": cell_val("home"),
            "freq": cell_val("freq"),
            "entitled": cell_val("entitled"),
            "record_tag": cell_val("record_tag"),
        })

    wb.close()
    return sources

# =============================================================================
# 4. DOWNLOAD + CACHING LAYER
# =============================================================================
host_locks = defaultdict(Lock)
host_last_request = defaultdict(float)

def rate_limit(host: str):
    with host_locks[host]:
        elapsed = time.time() - host_last_request[host]
        if elapsed < HOST_DELAY:
            time.sleep(HOST_DELAY - elapsed)
        host_last_request[host] = time.time()

def download_file(url: str, dest: Path, previous_meta: dict | None, logger) -> dict:
    host = urlparse(url).netloc
    rate_limit(host)

    headers = {
        "User-Agent": USER_AGENTS[hash(url) % len(USER_AGENTS)],
        "Accept": "*/*",
        "Accept-Encoding": "gzip, deflate, br",
    }
    if previous_meta and SKIP_UNCHANGED:
        if previous_meta.get("http_etag") and pd.notna(previous_meta.get("http_etag")):
            headers["If-None-Match"] = str(previous_meta["http_etag"])
        if previous_meta.get("http_last_modified") and pd.notna(previous_meta.get("http_last_modified")):
            headers["If-Modified-Since"] = str(previous_meta["http_last_modified"])

    session = get_session()
    try:
        with session.get(url, headers=headers, stream=True,
                         timeout=(CONN_TIMEOUT, READ_TIMEOUT), allow_redirects=True) as r:
            if r.status_code == 304:
                return {"status": "UNCHANGED_CACHED", "url": url}
            r.raise_for_status()

            downloaded, last_log = 0, 0
            with open(dest, "wb") as f:
                for chunk in r.iter_content(chunk_size=1 << 16):
                    if chunk:
                        f.write(chunk)
                        downloaded += len(chunk)
                        if LOG_EVERY_MB and (downloaded - last_log) >= LOG_EVERY_MB * 1_000_000:
                            logger.info(f"  … {downloaded/1e6:.1f} MB of {url}")
                            last_log = downloaded

            return {
                "status": "DOWNLOADED",
                "url": url,
                "http_etag": r.headers.get("ETag", ""),
                "http_last_modified": r.headers.get("Last-Modified", ""),
                "http_content_type": r.headers.get("Content-Type", ""),
                "http_status": r.status_code,
                "size_bytes": downloaded,
                "local_path": str(dest),
            }
    except Exception as e:
        return {"status": "ERROR", "url": url, "error": str(e)}

# =============================================================================
# 5. CONTENT SNIFFING & UNPACKING
# =============================================================================
def sniff_format(path: Path) -> str:
    with open(path, "rb") as f:
        head = f.read(512)

    if head.startswith(b"%PDF"):
        return "pdf"
    if head.startswith(b"PK\x03\x04"):
        try:
            with zipfile.ZipFile(path, "r") as zf:
                names = set(zf.namelist())
                if "[Content_Types].xml" in names and any(n.startswith("xl/") for n in names):
                    return "excel"
        except zipfile.BadZipFile:
            pass
        return "zip"
    if head[:8] == b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1":
        return "excel"
    if head.startswith(b"\x1f\x8b"):
        return "gzip"

    stripped = head.lstrip(b"\xef\xbb\xbf \t\r\n")
    if stripped.startswith((b"<?xml", b"<")) or b"xmlns" in stripped[:300]:
        return "xml"
    if stripped.startswith((b"{", b"[")):
        return "json"
    try:
        text = stripped.decode("utf-8", errors="ignore")
        if "," in text or ";" in text or "\t" in text:
            return "csv"
    except Exception:
        pass
    return "unknown"

def unpack_if_needed(path: Path, work_dir: Path) -> list[Path]:
    fmt = sniff_format(path)
    if fmt == "zip":
        extracted = []
        with zipfile.ZipFile(path, "r") as zf:
            for name in zf.namelist():
                if name.endswith("/"):
                    continue
                target = work_dir / safe_filename(Path(name).name)
                with zf.open(name) as src, open(target, "wb") as dst:
                    shutil.copyfileobj(src, dst)
                extracted.append(target)
        return extracted or [path]

    if fmt == "gzip":
        target = work_dir / (path.stem + "_ungz")
        with gzip.open(path, "rb") as src, open(target, "wb") as dst:
            shutil.copyfileobj(src, dst)
        return [target]

    return [path]

# =============================================================================
# 6. PARSERS (true streaming XML -> JSONL -> CSV)
# =============================================================================
def _local(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag

def safe_clear(elem):
    elem.clear()
    parent = elem.getparent()
    if parent is not None:
        while elem.getprevious() is not None:
            del parent[0]

def _flatten_element(elem, mode: str = "join") -> dict:
    rec = {}

    def _add(k: str, v: str):
        v = v.strip()
        if not v:
            return
        if k in rec:
            if mode == "join":
                if v not in rec[k].split(" | "):
                    rec[k] = f"{rec[k]} | {v}"
            else:
                i = 1
                while f"{k}_{i}" in rec:
                    i += 1
                rec[f"{k}_{i}"] = v
        else:
            rec[k] = v

    def _walk(node, prefix: str = ""):
        for ak, av in node.attrib.items():
            col = f"{prefix}@{_local(ak)}" if prefix else f"@{_local(ak)}"
            _add(col, av)
        if node.text and node.text.strip():
            _add(prefix or "_text", node.text)
        for child in node:
            cname = _local(child.tag)
            _walk(child, f"{prefix}_{cname}" if prefix else cname)

    _walk(elem)
    return rec

def parse_xml_to_jsonl(path: Path, out_jsonl: Path, logger,
                       override_tags: str = "") -> tuple[int, list[str], dict]:
    """
    Two-pass streaming XML -> JSONL.
    Returns (row_count, ordered_fieldnames, metadata).
    Never holds all records in RAM.
    """
    path_counts = defaultdict(int)
    path_child_tags = defaultdict(set)
    stack = []

    # Pass 1: discover structure
    context = etree.iterparse(str(path), events=("start", "end"), recover=True, huge_tree=True)
    for event, elem in context:
        if event == "start":
            stack.append(elem.tag)
            cur_path = tuple(stack)
            path_counts[cur_path] += 1
            if len(stack) >= 2:
                path_child_tags[tuple(stack[:-1])].add(_local(elem.tag))
        else:
            stack.pop()
            safe_clear(elem)
    del context

    if not path_counts:
        return 0, [], {}

    target_tags = (
        {t.strip() for t in override_tags.split(",") if t.strip()}
        if override_tags else KNOWN_RECORD_TAGS
    )

    record_paths = {
        p for p, cnt in path_counts.items()
        if 2 <= len(p) <= 4
        and cnt >= 1
        and _local(p[-1]) in target_tags
        and len(path_child_tags[p]) >= 1
    }

    if not record_paths:
        candidates = [
            p for p, cnt in path_counts.items()
            if 2 <= len(p) <= 5 and cnt >= 2 and len(path_child_tags[p]) >= 2
        ]
        if not candidates:
            return 0, [], {}
        best = max(candidates, key=lambda p: path_counts[p] * len(path_child_tags[p]))
        record_paths = {best}

    # Drop descendants if an ancestor is already selected
    record_paths = {
        p for p in record_paths
        if not any(other != p and p[:len(other)] == other for other in record_paths)
    }

    summary = ", ".join(f"{_local(p[-1])} ({path_counts[p]})" for p in sorted(record_paths))
    logger.info(f"  XML record tag(s) selected: {summary}")

    # Pass 2: stream flattened records to JSONL
    row_count = 0
    seen_fields = {}
    meta = {"root_tags": {}}
    stack = []
    inside_record = 0

    context = etree.iterparse(str(path), events=("start", "end"), recover=True, huge_tree=True)
    with open(out_jsonl, "w", encoding="utf-8") as jf:
        for event, elem in context:
            if event == "start":
                stack.append(elem.tag)
                if tuple(stack) in record_paths:
                    inside_record += 1
            else:
                cur_path = tuple(stack)
                stack.pop()
                if cur_path in record_paths:
                    rec = _flatten_element(elem, mode=XML_MODE)
                    if len(record_paths) > 1:
                        rec["_record_type"] = _local(elem.tag)
                    if rec:
                        jf.write(json.dumps(rec, ensure_ascii=False) + "\n")
                        for k in rec:
                            seen_fields[k] = None
                        row_count += 1
                    inside_record -= 1
                    safe_clear(elem)
                elif inside_record == 0:
                    if path_counts[cur_path] == 1 and elem.text and elem.text.strip():
                        meta["root_tags"][_local(elem.tag)] = elem.text.strip()
                    safe_clear(elem)
    del context
    return row_count, list(seen_fields.keys()), meta

def parse_csv(path: Path) -> pd.DataFrame:
    raw = path.read_bytes()
    detected = from_bytes(raw).best()
    encoding = detected.encoding if detected else "utf-8"
    sample = raw[:8192].decode(encoding, errors="replace")
    try:
        sep = csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
    except Exception:
        sep = ","
    df = pd.read_csv(path, encoding=encoding, sep=sep, dtype=str,
                     on_bad_lines="warn", engine="python")
    cols = pd.Series(df.columns)
    for dup in cols[cols.duplicated()].unique():
        cols[cols[cols == dup].index.values.tolist()] = [
            f"{dup}_{i}" if i != 0 else dup for i in range(sum(cols == dup))
        ]
    df.columns = cols
    return df

def parse_json(path: Path) -> pd.DataFrame:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, list):
        return pd.json_normalize(data)
    if isinstance(data, dict):
        for v in data.values():
            if isinstance(v, list) and v and isinstance(v[0], dict):
                return pd.json_normalize(v)
        return pd.json_normalize([data])
    return pd.DataFrame()

def parse_jsonl(path: Path) -> pd.DataFrame:
    rows = [json.loads(line) for line in open(path, "r", encoding="utf-8") if line.strip()]
    return pd.json_normalize(rows) if rows else pd.DataFrame()

def parse_excel(path: Path) -> dict[str, pd.DataFrame]:
    result = {}
    with pd.ExcelFile(path) as xls:
        for sheet in xls.sheet_names:
            df = pd.read_excel(xls, sheet_name=sheet, dtype=str)
            if not df.empty:
                result[sheet] = df
    return result

def parse_pdf(path: Path, logger) -> list[pd.DataFrame]:
    tables = []
    try:
        with pdfplumber.open(path) as pdf:
            for page in pdf.pages:
                page_tables = page.extract_tables()
                for t in page_tables:
                    if t and len(t) > 1:
                        tables.append(pd.DataFrame(t[1:], columns=t[0]))
                if not page_tables:
                    lines = [l.strip() for l in (page.extract_text() or "").splitlines() if l.strip()]
                    if lines:
                        tables.append(pd.DataFrame({"text": lines}))
    except Exception as e:
        logger.warning(f"  pdfplumber failed: {e}")
    return tables

# =============================================================================
# 7. TRANSLATION LAYER (batched + persistent cache)
# =============================================================================
class TranslationCache:
    def __init__(self, cache_path: Path):
        self.path = cache_path
        self.cache = {}
        if cache_path.exists():
            try:
                self.cache = json.loads(cache_path.read_text(encoding="utf-8"))
            except Exception:
                self.cache = {}
        self.lock = Lock()

    def get(self, text: str) -> str | None:
        return self.cache.get(text)

    def set(self, text: str, translated: str):
        with self.lock:
            self.cache[text] = translated

    def save(self):
        with self.lock:
            self.path.write_text(json.dumps(self.cache, ensure_ascii=False), encoding="utf-8")

def translate_batch(texts: list[str], cache: TranslationCache, logger) -> dict[str, str]:
    to_translate, result = [], {}
    for t in texts:
        if not t or not t.strip() or re.fullmatch(r"[\d\s\-\./:]+", t) or t.startswith("http"):
            result[t] = t
            continue
        cached = cache.get(t)
        if cached is not None:
            result[t] = cached
        else:
            to_translate.append(t)

    if not to_translate:
        return result

    batches, current, current_len = [], [], 0
    for t in to_translate:
        if current_len + len(t) + 1 > 3400 and current:
            batches.append(current)
            current, current_len = [t], len(t)
        else:
            current.append(t)
            current_len += len(t) + 1
    if current:
        batches.append(current)

    translator = GoogleTranslator(source="auto", target="en")
    for batch in batches:
        try:
            parts = translator.translate("\n".join(batch)).split("\n")
            if len(parts) == len(batch):
                for orig, trans in zip(batch, parts):
                    cache.set(orig, trans)
                    result[orig] = trans
                continue
        except Exception as e:
            logger.warning(f"  batch translate fail: {e}")

        for t in batch:
            try:
                trans = translator.translate(t)
                cache.set(t, trans)
                result[t] = trans
            except Exception:
                result[t] = t
        time.sleep(0.3)
    return result

def translate_dataframe(df: pd.DataFrame, entity: str, cache: TranslationCache, logger) -> pd.DataFrame:
    if not should_translate_entity(entity) and not any(is_non_latin(str(c)) for c in df.columns):
        return df

    df = df.copy()
    if TRANSLATE_HEADERS:
        col_map = translate_batch([str(c) for c in df.columns], cache, logger)
        df.columns = [col_map.get(str(c), str(c)) for c in df.columns]

    if not TRANSLATE_IN_PLACE:
        return df

    for col in df.select_dtypes(include="object").columns:
        sample = " ".join(df[col].dropna().astype(str).head(30))
        if not is_non_latin(sample) and not should_translate_entity(entity):
            continue
        unique_vals = [str(v) for v in df[col].dropna().unique() if str(v).strip()]
        if unique_vals:
            mapping = translate_batch(unique_vals, cache, logger)
            df[col] = df[col].map(lambda x: mapping.get(str(x), x) if pd.notna(x) else x)
    return df

def stream_jsonl_to_csv(jsonl_path: Path, out_csv: Path, fieldnames: list[str],
                        trace_meta: dict, country: str, cache: TranslationCache, logger) -> int:
    """Streams JSONL -> CSV in chunks so 100 MB+ XML feeds stay low-memory."""
    trace_cols = list(trace_meta.keys())
    all_cols = trace_cols + fieldnames
    need_translate = should_translate_entity(country) or any(is_non_latin(c) for c in fieldnames)

    # Fast path: no translation needed -> pure csv.DictWriter streaming
    if not need_translate:
        written = 0
        with open(jsonl_path, "r", encoding="utf-8") as jf, \
             open(out_csv, "w", encoding="utf-8-sig", newline="") as cf:
            writer = csv.DictWriter(cf, fieldnames=all_cols, extrasaction="ignore")
            writer.writeheader()
            for line in jf:
                if not line.strip():
                    continue
                rec = json.loads(line)
                rec.update(trace_meta)
                writer.writerow(rec)
                written += 1
        return written

    # Chunked DataFrame path when translation is required
    written, chunk = 0, []
    first_chunk = True
    with open(jsonl_path, "r", encoding="utf-8") as jf:
        for line in jf:
            if not line.strip():
                continue
            rec = json.loads(line)
            chunk.append(rec)
            if len(chunk) >= CSV_CHUNK_SIZE:
                df = pd.DataFrame(chunk, columns=fieldnames)
                for i, (k, v) in enumerate(trace_meta.items()):
                    df.insert(i, k, v)
                df = translate_dataframe(df, country, cache, logger)
                df.to_csv(out_csv, mode="w" if first_chunk else "a",
                          header=first_chunk, index=False, encoding="utf-8-sig")
                written += len(df)
                first_chunk, chunk = False, []
        if chunk:
            df = pd.DataFrame(chunk, columns=fieldnames)
            for i, (k, v) in enumerate(trace_meta.items()):
                df.insert(i, k, v)
            df = translate_dataframe(df, country, cache, logger)
            df.to_csv(out_csv, mode="w" if first_chunk else "a",
                      header=first_chunk, index=False, encoding="utf-8-sig")
            written += len(df)
    return written

# =============================================================================
# 8. MAIN PROCESSING PIPELINE FOR ONE SOURCE
# =============================================================================
def process_one_source(src: dict, staging: Path, prev_latest: Path | None,
                       cache: TranslationCache, logger) -> dict:
    country = src["country"]
    row = src["row"]
    url = src["url"]
    safe_country = safe_filename(country)

    country_dir = staging / "countries" / safe_country
    country_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = staging / "raw" / safe_country
    raw_dir.mkdir(parents=True, exist_ok=True)

    result = {
        "row": row, "country": country, "status": "ERROR",
        "detected": "", "rows": 0, "data_csvs": [],
        "metadata_csv": "", "error": "",
    }

    meta_filename = f"__metadata_row{row}.csv"
    prev_meta = None
    if prev_latest:
        prev_meta_path = prev_latest / "countries" / safe_country / meta_filename
        if prev_meta_path.exists():
            try:
                prev_df = pd.read_csv(prev_meta_path)
                if not prev_df.empty:
                    prev_meta = prev_df.iloc[0].to_dict()
            except Exception:
                pass

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    raw_path = raw_dir / f"{safe_country}_row{row}_{timestamp}"
    dl = download_file(url, raw_path, prev_meta, logger)

    if dl["status"] == "UNCHANGED_CACHED":
        if prev_latest and prev_meta:
            prev_country = prev_latest / "countries" / safe_country
            prev_csvs = [c for c in str(prev_meta.get("data_csv_files", "")).split("|") if c]
            copied = []
            for fname in prev_csvs + [meta_filename]:
                src_f = prev_country / fname
                if src_f.exists():
                    shutil.copy2(src_f, country_dir / fname)
                    if fname != meta_filename:
                        copied.append(fname)
            if copied:
                result.update({
                    "status": "UNCHANGED_CACHED",
                    "detected": str(prev_meta.get("detected_format", "")),
                    "rows": int(prev_meta.get("total_rows", 0)),
                    "data_csvs": copied,
                    "metadata_csv": meta_filename,
                })
                logger.info(f"[{country} row {row}] 304 Not Modified – reused cache")
                return result
        result["error"] = "304 but no previous cache found"
        return result

    if dl["status"] != "DOWNLOADED":
        result["error"] = dl.get("error", "download failed")
        logger.error(f"[{country} row {row}] Download error: {result['error']}")
        return result

    work_dir = raw_dir / f"_work_row{row}_{timestamp}"
    work_dir.mkdir(exist_ok=True)
    files = unpack_if_needed(raw_path, work_dir)

    detected_formats = []
    data_csvs = []
    total_rows = 0

    for idx, fpath in enumerate(files):
        fmt = sniff_format(fpath)
        detected_formats.append(fmt)
        logger.info(f"[{country} row {row}] Detected format: {fmt} → {fpath.name}")

        trace_base = {
            "source_country_or_entity": country,
            "source_list_row": row,
            "source_filename": Path(dl["local_path"]).name,
            "source_url": url,
            "download_timestamp": timestamp,
        }

        try:
            if fmt == "xml":
                jsonl_path = work_dir / f"{fpath.stem}_{idx}.jsonl"
                rcount, fields, _ = parse_xml_to_jsonl(
                    fpath, jsonl_path, logger, override_tags=src.get("record_tag", "")
                )
                if rcount > 0:
                    stem = f"row{row}_xml_records" if len(files) == 1 else f"row{row}_{safe_filename(fpath.stem)}"
                    out_csv = country_dir / f"{stem}.csv"
                    trace_meta = {**trace_base, "source_table": stem}
                    written = stream_jsonl_to_csv(
                        jsonl_path, out_csv, fields, trace_meta, country, cache, logger
                    )
                    data_csvs.append(out_csv.name)
                    total_rows += written
            else:
                dfs = []
                if fmt == "csv":
                    dfs.append((fpath.stem, parse_csv(fpath)))
                elif fmt == "json":
                    dfs.append((fpath.stem, parse_json(fpath)))
                elif fmt == "jsonl" or fpath.suffix == ".jsonl":
                    dfs.append((fpath.stem, parse_jsonl(fpath)))
                elif fmt == "excel":
                    for sheet_name, df in parse_excel(fpath).items():
                        dfs.append((f"{fpath.stem}_{sheet_name}", df))
                elif fmt == "pdf":
                    for i, df in enumerate(parse_pdf(fpath, logger)):
                        dfs.append((f"{fpath.stem}_table{i}", df))
                else:
                    try:
                        dfs.append((fpath.stem, parse_csv(fpath)))
                    except Exception:
                        try:
                            dfs.append((fpath.stem, parse_json(fpath)))
                        except Exception:
                            logger.warning(f"[{country} row {row}] Unsupported/empty: {fpath.name}")

                for stem, df in dfs:
                    if df.empty:
                        continue
                    out_stem = f"row{row}_{safe_filename(stem)}"
                    for pos, (k, v) in enumerate({**trace_base, "source_table": out_stem}.items()):
                        df.insert(pos, k, v)
                    if TRANSLATE_TO_EN:
                        df = translate_dataframe(df, country, cache, logger)
                    out_csv = country_dir / f"{out_stem}.csv"
                    df.to_csv(out_csv, index=False, encoding="utf-8-sig")
                    data_csvs.append(out_csv.name)
                    total_rows += len(df)
        except Exception as e:
            logger.error(f"[{country} row {row}] Parse error on {fpath.name}: {e}")
            result["error"] = str(e)

    # Clean up temporary work files to save disk space
    shutil.rmtree(work_dir, ignore_errors=True)

    meta = {
        "source_row": row,
        "country_or_entity": country,
        "source_url": url,
        "home_page": src.get("home", ""),
        "description": src.get("description", ""),
        "declared_format": src.get("format", ""),
        "detected_format": "|".join(detected_formats),
        "download_timestamp": timestamp,
        "http_etag": dl.get("http_etag", ""),
        "http_last_modified": dl.get("http_last_modified", ""),
        "http_content_type": dl.get("http_content_type", ""),
        "size_bytes": dl.get("size_bytes", 0),
        "sha256": sha256_file(Path(dl["local_path"])) if Path(dl["local_path"]).exists() else "",
        "total_rows": total_rows,
        "data_csv_files": "|".join(data_csvs),
    }
    pd.DataFrame([meta]).to_csv(country_dir / meta_filename, index=False, encoding="utf-8-sig")

    result.update({
        "status": "OK" if data_csvs else "EMPTY",
        "detected": "|".join(detected_formats),
        "rows": total_rows,
        "data_csvs": data_csvs,
        "metadata_csv": meta_filename,
    })
    logger.info(f"[{country} row {row}] → {total_rows} rows, {len(data_csvs)} CSV(s)")
    return result

# =============================================================================
# 9. MYSQL ONE-TIME MAPPED SYNC LAYER
# =============================================================================
def _extract_column(df: pd.DataFrame, spec) -> pd.Series:
    """Maps either a single CSV column or joins a list of non-empty columns with ' | '."""
    if isinstance(spec, str):
        if spec not in df.columns:
            return pd.Series([None] * len(df), index=df.index)
        s = df[spec].fillna("").astype(str).str.strip()
        return s.replace("", None)

    if isinstance(spec, list):
        valid_cols = [c for c in spec if c in df.columns]
        if not valid_cols:
            return pd.Series([None] * len(df), index=df.index)
        joined = [
            " | ".join(v.strip() for v in row if v and v.strip()) or None
            for row in df[valid_cols].fillna("").astype(str).itertuples(index=False, name=None)
        ]
        return pd.Series(joined, index=df.index)

    return pd.Series([None] * len(df), index=df.index)


def sync_all_to_mysql(countries_dir: Path, mapping_file: Path, logger):
    if not mapping_file.exists():
        logger.error(f"[MYSQL] Mapping file not found: {mapping_file} – skipping DB sync")
        return

    db_url = (
        f"mysql+pymysql://{quote_plus(MYSQL_USER)}:{quote_plus(MYSQL_PASSWORD)}"
        f"@{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}?charset=utf8mb4"
    )
    engine = create_engine(db_url, pool_pre_ping=True)

    with open(mapping_file, "r", encoding="utf-8") as f:
        mappings = json.load(f)

    logger.info("-" * 70)
    logger.info("Starting MySQL sync...")

    # 1. Sync all mapped data CSVs into sanctions_records
    total_synced = 0
    for source_key, cfg in mappings.items():
        matches = sorted(countries_dir.glob(cfg["pattern"]))
        if not matches:
            logger.info(f"[MYSQL SKIP] {source_key}: No file matched '{cfg['pattern']}'")
            continue

        # Take the newest matching file (handles timestamped Australia files)
        csv_path = matches[-1]
        try:
            raw_df = pd.read_csv(csv_path, dtype=str, low_memory=False)
            out = pd.DataFrame(index=raw_df.index)
            out["source_key"] = source_key
            out["source_country"] = cfg["country"]

            for meta_col in ["source_list_row", "source_filename", "source_url", "download_timestamp"]:
                out[meta_col] = raw_df[meta_col] if meta_col in raw_df.columns else None

            for target_col, source_spec in cfg["columns"].items():
                out[target_col] = _extract_column(raw_df, source_spec)

            with engine.begin() as conn:
                conn.execute(
                    text("DELETE FROM sanctions_records WHERE source_key = :sk"),
                    {"sk": source_key},
                )
                out.to_sql(
                    "sanctions_records",
                    con=conn,
                    if_exists="append",
                    index=False,
                    chunksize=MYSQL_CHUNK_SIZE,
                    method="multi",
                )
            total_synced += len(out)
            logger.info(f"[MYSQL OK] {source_key}: Synced {len(out):,} rows from {csv_path.name}")
        except Exception as e:
            logger.error(f"[MYSQL ERROR] {source_key} ({csv_path.name}): {e}")

    # 2. Sync all __metadata_row*.csv files into sanctions_metadata
    meta_files = sorted(countries_dir.rglob("__metadata_row*.csv"))
    if meta_files:
        try:
            meta_cols = [
                "source_row", "country_or_entity", "source_url", "home_page",
                "description", "declared_format", "detected_format", "download_timestamp",
                "http_etag", "http_last_modified", "http_content_type",
                "size_bytes", "sha256", "total_rows", "data_csv_files",
            ]
            meta_dfs = [pd.read_csv(mf, dtype=str) for mf in meta_files]
            meta_all = pd.concat(meta_dfs, ignore_index=True)
            for col in meta_cols:
                if col not in meta_all.columns:
                    meta_all[col] = None
            meta_all = meta_all[meta_cols]
            for num_col in ["size_bytes", "total_rows"]:
                meta_all[num_col] = pd.to_numeric(meta_all[num_col], errors="coerce")

            with engine.begin() as conn:
                conn.execute(text("TRUNCATE TABLE sanctions_metadata"))
                meta_all.to_sql(
                    "sanctions_metadata",
                    con=conn,
                    if_exists="append",
                    index=False,
                )
            logger.info(f"[MYSQL OK] Metadata: Synced {len(meta_all)} rows into sanctions_metadata")
        except Exception as e:
            logger.error(f"[MYSQL ERROR] Metadata sync failed: {e}")

    engine.dispose()
    logger.info(f"MySQL sync complete – {total_synced:,} total records loaded")

# =============================================================================
# 10. ORCHESTRATOR – ATOMIC SWAP + AUTO MYSQL SYNC
# =============================================================================
def run_scraper():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    staging = OUT_DIR / "_staging"
    if staging.exists():
        shutil.rmtree(staging, ignore_errors=True)
    (staging / "raw").mkdir(parents=True)
    (staging / "countries").mkdir(parents=True)

    logger = setup_logging(staging / "run.log")
    logger.info("=" * 70)
    logger.info("Sanctions Scraper started")
    logger.info(f"Input : {INPUT_XLSX}")
    logger.info(f"Output: {OUT_DIR}")

    try:
        sources = load_source_list(INPUT_XLSX)
        logger.info(f"Loaded {len(sources)} source rows")
    except Exception as e:
        logger.error(f"Failed to read input Excel: {e}")
        return

    cache = TranslationCache(OUT_DIR / "translation_cache.json")
    prev_latest = OUT_DIR / "latest" if (OUT_DIR / "latest").exists() else None

    results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(process_one_source, src, staging, prev_latest, cache, logger): src
            for src in sources
        }
        for fut in as_completed(futures):
            src = futures[fut]
            try:
                results.append(fut.result())
            except Exception as e:
                logger.error(f"Unhandled error for {src['country']} (row {src['row']}): {e}")
                results.append({
                    "row": src["row"], "country": src["country"], "status": "ERROR",
                    "detected": "", "rows": 0, "data_csvs": [],
                    "metadata_csv": "", "error": str(e),
                })

    results.sort(key=lambda r: r["row"])
    cache.save()

    pd.DataFrame(results).to_csv(staging / "summary.csv", index=False, encoding="utf-8-sig")
    (staging / "summary.json").write_text(
        json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    print("\n" + "=" * 96)
    print(f"{'row':>4} | {'country':<22} | {'status':<16} | {'detected':<10} | {'rows':>8} | files")
    print("-" * 96)
    for r in results:
        files = ", ".join(r["data_csvs"][:2])
        if len(r["data_csvs"]) > 2:
            files += f" (+{len(r['data_csvs'])-2})"
        print(f"{r['row']:4} | {r['country'][:22]:<22} | {r['status']:<16} | "
              f"{r['detected'][:10]:<10} | {r['rows']:8} | {files}")
        if r["error"]:
            print(f"       └─ ERROR: {r['error'][:85]}")
    print("=" * 96)

    usable = sum(1 for r in results if r["status"] in ("OK", "UNCHANGED_CACHED"))
    logger.info(f"Finished – {usable}/{len(results)} sources produced data")

    # Release file lock on run.log before Windows rename
    for h in logger.handlers[:]:
        if isinstance(h, logging.FileHandler):
            h.close()
            logger.removeHandler(h)

    if usable > 0:
        latest = OUT_DIR / "latest"
        if latest.exists():
            bak = OUT_DIR / f"_old_latest_{int(time.time())}"
            try:
                latest.rename(bak)
                shutil.rmtree(bak, ignore_errors=True)
            except Exception:
                shutil.rmtree(latest, ignore_errors=True)
        try:
            staging.rename(latest)
            logger.info(f"Atomic swap complete → {latest}")
        except Exception as e:
            logger.warning(f"Rename failed ({e}), falling back to copytree")
            if latest.exists():
                shutil.rmtree(latest, ignore_errors=True)
            shutil.copytree(staging, latest)
            shutil.rmtree(staging, ignore_errors=True)

        # Auto-sync freshly swapped CSVs into MySQL
        if SYNC_TO_MYSQL:
            sync_all_to_mysql(latest / "countries", MAPPING_FILE, logger)
    else:
        logger.warning("Zero usable sources – previous 'latest/' left untouched")
        shutil.rmtree(staging, ignore_errors=True)

    print(f"\nOutput ready at: {OUT_DIR / 'latest' / 'countries'}")

run_scraper()
