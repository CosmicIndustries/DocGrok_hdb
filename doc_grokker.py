#!/usr/bin/env python3
"""
DocGrokker — Recursive documentation ingestion into the Holographic Vector DB
VISIBILITY: PUBLIC

Crawls paginated/linked docs URLs, accepts manual text input, and stores
everything in the holographic DB for instant semantic retrieval.

Dependencies:
    pip install PyQt6 requests beautifulsoup4 lxml

Holographic package expected: pip install holographic  (your local wheel)
If your API differs, adjust HolographicAdapter below.
"""

import sys
import re
import json
import time
import hashlib
import threading
from datetime import datetime
from urllib.parse import urljoin, urlparse, urldefrag
from collections import deque

import requests
from bs4 import BeautifulSoup

from PyQt6.QtWidgets import (
    QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout,
    QTabWidget, QLineEdit, QTextEdit, QPlainTextEdit, QPushButton,
    QLabel, QSpinBox, QCheckBox, QProgressBar, QListWidget,
    QListWidgetItem, QSplitter, QGroupBox, QComboBox, QFrame,
    QScrollArea, QSizePolicy, QMessageBox, QStatusBar
)
from PyQt6.QtCore import Qt, QThread, pyqtSignal, QTimer, QSize
from PyQt6.QtGui import QFont, QColor, QPalette, QFontDatabase

# ─────────────────────────────────────────────────────────────────────────────
# HOLOGRAPHIC DB ADAPTER
# Real API (holographic-3.0.0):
#
#   from holographic import HoloDB, Schema
#   db = HoloDB(dim=1024, schema=schema, seed=42)
#   db.insert(key, title=..., content=..., url=..., tags=..., source_type=...)
#   db.upsert(key, ...)          # insert or update
#   db.query().where(content=text).limit(n).run()  → list[QueryResult]
#   result.id, result.score, result.get("field")
#   db.save(path)  /  HoloDB.load(path)
#   len(db)
# ─────────────────────────────────────────────────────────────────────────────

import os as _os

class HolographicAdapter:
    """
    Wraps HoloDB for doc storage.  Falls back to a JSON flat-store
    if holographic is not installed so the UI stays usable.
    """
    HOLO_DIM = 1024

    def __init__(self, db_path: str = "docgrokker.hdb"):
        self.db_path        = db_path
        self._db            = None
        self._fallback_store: list[dict] = []
        self._fallback_path = db_path + ".json"

        try:
            from holographic import HoloDB, Schema
            schema = (Schema()
                .text("title",       weight=3.0)
                .text("content",     weight=2.0)
                .text("url",         weight=0.5)
                .text("tags",        weight=1.5)
                .enum("source_type", ["crawl", "manual"], strict=False))

            # Restore persisted DB if it exists, else create fresh
            meta_file = db_path + ".meta.json"
            if _os.path.exists(meta_file):
                self._db = HoloDB.load(db_path)
                print(f"[DocGrokker] Loaded existing DB from {db_path}")
            else:
                self._db = HoloDB(dim=self.HOLO_DIM, schema=schema, seed=42)

            self.backend = "holographic"

        except ImportError:
            self.backend = "json_fallback"
            self._load_fallback()
        except Exception as e:
            print(f"[DocGrokker] holographic init error: {e} — using JSON fallback")
            self.backend = "json_fallback"
            self._load_fallback()

    # ── insert ───────────────────────────────────────────────────────────────
    def insert(self, record: dict) -> bool:
        """Insert a page/document record."""
        if self.backend == "holographic":
            uid      = record["id"]
            tags_str = " ".join(record.get("tags", []))
            try:
                # upsert so re-crawling the same URL just refreshes the record
                self._db.upsert(
                    uid,
                    title=record.get("title", ""),
                    content=record.get("content", ""),
                    url=record.get("url", ""),
                    tags=tags_str,
                    source_type=record.get("source_type", "manual"),
                )
                self._db.save(self.db_path)
                return True
            except Exception as e:
                print(f"[DocGrokker] insert error: {e}")
                return False
        else:
            # Deduplicate by id in fallback store
            existing_ids = {r["id"] for r in self._fallback_store}
            if record["id"] not in existing_ids:
                self._fallback_store.append(record)
            else:
                self._fallback_store = [
                    record if r["id"] == record["id"] else r
                    for r in self._fallback_store
                ]
            self._save_fallback()
            return True

    def insert_many(self, records: list[dict]) -> int:
        """Batch insert using a transaction (atomic, with rollback on failure)."""
        if not records:
            return 0
        if self.backend == "holographic":
            inserted = 0
            try:
                with self._db.transaction():
                    for r in records:
                        uid      = r["id"]
                        tags_str = " ".join(r.get("tags", []))
                        try:
                            self._db.upsert(
                                uid,
                                title=r.get("title", ""),
                                content=r.get("content", ""),
                                url=r.get("url", ""),
                                tags=tags_str,
                                source_type=r.get("source_type", "manual"),
                            )
                            inserted += 1
                        except Exception as e:
                            print(f"[DocGrokker] skip {uid}: {e}")
                self._db.save(self.db_path)
                return inserted
            except Exception as e:
                print(f"[DocGrokker] transaction failed: {e} — serial fallback")
                return sum(1 for r in records if self.insert(r))
        else:
            for r in records:
                self.insert(r)
            return len(records)

    # ── query ────────────────────────────────────────────────────────────────
    def query(self, text: str, top_k: int = 5) -> list[dict]:
        """
        Semantic search.  Probes on both title and content fields,
        merges by best score per record.
        """
        if self.backend == "holographic":
            try:
                # Probe on content (primary) and title (secondary), merge results
                seen: dict[str, dict] = {}

                for field_name in ("content", "title"):
                    try:
                        kwargs = {field_name: text}
                        raw = self._db.query().where(**kwargs).limit(top_k).run()
                        for r in raw:
                            rid = r.id
                            score = float(r.score) if hasattr(r, "score") else 0.0
                            if rid not in seen or score > seen[rid]["score"]:
                                seen[rid] = {
                                    "title":   r.get("title") or rid,
                                    "url":     r.get("url") or "",
                                    "content": r.get("content") or "",
                                    "score":   score,
                                    "tags":    (r.get("tags") or "").split(),
                                }
                    except Exception:
                        pass  # field may not be probed if no records yet

                results = sorted(seen.values(), key=lambda x: -x["score"])
                return results[:top_k]

            except Exception as e:
                print(f"[DocGrokker] query error: {e}")
                return []
        else:
            return self._fallback_query(text, top_k)

    # ── count ────────────────────────────────────────────────────────────────
    def count(self) -> int:
        if self.backend == "holographic":
            try:
                return len(self._db)
            except Exception:
                return -1
        return len(self._fallback_store)

    # ── JSON fallback helpers ─────────────────────────────────────────────────
    def _load_fallback(self):
        try:
            with open(self._fallback_path) as f:
                self._fallback_store = json.load(f)
        except FileNotFoundError:
            self._fallback_store = []

    def _save_fallback(self):
        with open(self._fallback_path, "w") as f:
            json.dump(self._fallback_store, f, indent=2)

    def _fallback_query(self, text: str, top_k: int) -> list[dict]:
        tokens = set(re.findall(r'\w+', text.lower()))
        scored = []
        for rec in self._fallback_store:
            body = (rec.get("content", "") + " " + rec.get("title", "")).lower()
            hit  = sum(1 for t in tokens if t in body)
            if hit:
                scored.append((hit, rec))
        scored.sort(key=lambda x: -x[0])
        return [
            {
                "title":   r.get("title", "Untitled"),
                "url":     r.get("url", ""),
                "content": r.get("content", "")[:800],
                "score":   score / max(len(tokens), 1),
                "tags":    r.get("tags", []),
            }
            for score, r in scored[:top_k]
        ]


# ─────────────────────────────────────────────────────────────────────────────
# CRAWLER WORKER (QThread)
# ─────────────────────────────────────────────────────────────────────────────

class CrawlWorker(QThread):
    log        = pyqtSignal(str)
    progress   = pyqtSignal(int, int)
    page_done  = pyqtSignal(dict)
    finished   = pyqtSignal(int)

    def __init__(self, start_url, max_pages, same_domain_only, depth, delay_ms):
        super().__init__()
        self.start_url = start_url
        self.max_pages = max_pages
        self.same_domain_only = same_domain_only
        self.depth = depth
        self.delay_ms = delay_ms
        self._stop = False

    def stop(self):
        self._stop = True

    def run(self):
        visited = set()
        queue   = deque([(self.start_url, 0)])
        ingested = 0
        base_domain = urlparse(self.start_url).netloc

        session = requests.Session()
        session.headers["User-Agent"] = "DocGrokker/1.0 (semantic-ingest; respectful-crawler)"

        while queue and not self._stop and ingested < self.max_pages:
            url, cur_depth = queue.popleft()
            url, _ = urldefrag(url)

            if url in visited:
                continue
            visited.add(url)

            if self.same_domain_only and urlparse(url).netloc != base_domain:
                continue

            self.log.emit(f"📄 [{cur_depth}] {url}")
            try:
                resp = session.get(url, timeout=10)
                resp.raise_for_status()
            except Exception as e:
                self.log.emit(f"  ⚠ {e}")
                continue

            if "text/html" not in resp.headers.get("content-type", ""):
                continue

            soup = BeautifulSoup(resp.text, "lxml")
            title   = self._extract_title(soup)
            content = self._extract_content(soup)
            tags    = self._extract_tags(soup, url)

            if len(content.strip()) < 80:
                self.log.emit(f"  ↳ thin ({len(content)} chars), skipped")
                continue

            record = {
                "id":          hashlib.sha1(url.encode()).hexdigest()[:16],
                "title":       title,
                "url":         url,
                "content":     content,
                "tags":        tags,
                "source_type": "crawl",
                "timestamp":   datetime.utcnow().isoformat(),
            }
            self.page_done.emit(record)
            ingested += 1
            self.progress.emit(ingested, max(ingested + len(queue), self.max_pages))
            self.log.emit(f"  ✓ stored: '{title}' ({len(content)} chars)")

            if cur_depth < self.depth:
                links = self._extract_links(soup, url, base_domain)
                new = [l for l in links if l not in visited]
                self.log.emit(f"  ↳ {len(new)} links queued")
                for link in new:
                    queue.append((link, cur_depth + 1))

            time.sleep(self.delay_ms / 1000)

        self.finished.emit(ingested)

    def _extract_title(self, soup):
        for sel in ("h1", "title"):
            tag = soup.find(sel)
            if tag:
                t = tag.get_text(strip=True)
                if t:
                    return t
        return "Untitled"

    def _extract_content(self, soup):
        for tag in soup.find_all(["nav", "footer", "header", "aside", "script", "style", "noscript"]):
            tag.decompose()
        for sel in ["article", "main", '[role="main"]', ".content", ".docs-content",
                    ".documentation", ".markdown-body", "#content", "#main"]:
            node = soup.select_one(sel)
            if node:
                return node.get_text(separator="\n", strip=True)
        return soup.get_text(separator="\n", strip=True)

    def _extract_tags(self, soup, url):
        tags = [p for p in urlparse(url).path.strip("/").split("/") if p and len(p) < 40]
        meta_kw = soup.find("meta", attrs={"name": "keywords"})
        if meta_kw and meta_kw.get("content"):
            tags.extend(k.strip() for k in meta_kw["content"].split(","))
        return list(dict.fromkeys(tags))[:10]

    def _extract_links(self, soup, base_url, base_domain):
        links = []
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if href.startswith(("javascript:", "mailto:", "#", "tel:")):
                continue
            full, _ = urldefrag(urljoin(base_url, href))
            parsed = urlparse(full)
            if parsed.scheme not in ("http", "https"):
                continue
            if self.same_domain_only and parsed.netloc != base_domain:
                continue
            links.append(full)
        return links


# ─────────────────────────────────────────────────────────────────────────────
# STYLESHEET
# ─────────────────────────────────────────────────────────────────────────────

DARK_BG  = "#0d1117"
PANEL_BG = "#161b22"
BORDER   = "#30363d"
ACCENT   = "#58a6ff"
ACCENT2  = "#3fb950"
ACCENT3  = "#f78166"
TEXT     = "#e6edf3"
TEXT_DIM = "#8b949e"
INPUT_BG = "#21262d"
HOVER    = "#1c2128"

STYLE = f"""
QMainWindow, QWidget {{
    background:{DARK_BG}; color:{TEXT};
    font-family:'JetBrains Mono','Fira Code','Cascadia Code',monospace; font-size:13px;
}}
QTabWidget::pane {{ border:1px solid {BORDER}; background:{PANEL_BG}; border-radius:6px; }}
QTabBar::tab {{
    background:{DARK_BG}; color:{TEXT_DIM}; padding:8px 22px;
    border:1px solid {BORDER}; border-bottom:none; border-radius:4px 4px 0 0; margin-right:2px;
}}
QTabBar::tab:selected {{ background:{PANEL_BG}; color:{ACCENT}; border-bottom:2px solid {ACCENT}; }}
QLineEdit, QPlainTextEdit, QTextEdit, QSpinBox, QComboBox {{
    background:{INPUT_BG}; color:{TEXT}; border:1px solid {BORDER};
    border-radius:5px; padding:6px 10px; selection-background-color:{ACCENT};
}}
QLineEdit:focus, QPlainTextEdit:focus, QTextEdit:focus {{ border:1px solid {ACCENT}; }}
QPushButton {{
    background:{INPUT_BG}; color:{TEXT}; border:1px solid {BORDER};
    border-radius:5px; padding:7px 18px; font-weight:600;
}}
QPushButton:hover {{ background:{HOVER}; border:1px solid {ACCENT}; color:{ACCENT}; }}
QPushButton#primary {{ background:{ACCENT}; color:{DARK_BG}; border:none; }}
QPushButton#primary:hover {{ background:#79c0ff; color:{DARK_BG}; }}
QPushButton#danger {{ color:{ACCENT3}; border-color:{ACCENT3}; }}
QPushButton#danger:hover {{ background:#3d1c1c; }}
QPushButton#success {{ background:{ACCENT2}; color:{DARK_BG}; border:none; }}
QPushButton#success:hover {{ background:#56d364; color:{DARK_BG}; }}
QProgressBar {{
    background:{INPUT_BG}; border:1px solid {BORDER}; border-radius:4px; height:8px; text-align:center;
}}
QProgressBar::chunk {{ background:{ACCENT}; border-radius:4px; }}
QGroupBox {{
    border:1px solid {BORDER}; border-radius:6px; margin-top:12px; padding-top:8px;
    color:{TEXT_DIM}; font-size:11px; font-weight:700; letter-spacing:1px;
}}
QGroupBox::title {{ subcontrol-origin:margin; left:10px; padding:0 6px; }}
QListWidget {{
    background:{INPUT_BG}; border:1px solid {BORDER}; border-radius:5px; outline:none;
}}
QListWidget::item {{ padding:8px 10px; border-bottom:1px solid {BORDER}; }}
QListWidget::item:selected {{ background:#1f3a5f; color:{ACCENT}; }}
QListWidget::item:hover {{ background:{HOVER}; }}
QCheckBox {{ color:{TEXT_DIM}; spacing:8px; }}
QCheckBox::indicator {{ width:14px; height:14px; border:1px solid {BORDER}; border-radius:3px; background:{INPUT_BG}; }}
QCheckBox::indicator:checked {{ background:{ACCENT}; border-color:{ACCENT}; }}
QLabel#badge {{
    background:{INPUT_BG}; border:1px solid {BORDER}; border-radius:4px;
    padding:2px 8px; color:{ACCENT2}; font-size:11px; font-weight:700;
}}
QStatusBar {{ background:{PANEL_BG}; border-top:1px solid {BORDER}; color:{TEXT_DIM}; font-size:11px; }}
QSplitter::handle {{ background:{BORDER}; width:1px; }}
"""


# ─────────────────────────────────────────────────────────────────────────────
# MAIN WINDOW
# ─────────────────────────────────────────────────────────────────────────────

class DocGrokker(QMainWindow):
    def __init__(self):
        super().__init__()
        self.db = HolographicAdapter()
        self._crawl_worker: CrawlWorker | None = None
        self._pending_records: list[dict] = []
        self._search_results: list[dict] = []

        self._flush_timer = QTimer()
        self._flush_timer.setInterval(2000)
        self._flush_timer.timeout.connect(self._flush_pending)
        self._flush_timer.start()

        self.setWindowTitle("DocGrokker ∷ Holographic Semantic Ingest")
        self.resize(1100, 780)
        self._build_ui()
        self._update_db_badge()

    # ── UI BUILD ─────────────────────────────────────────────────────────────
    def _build_ui(self):
        self.setStyleSheet(STYLE)
        central = QWidget()
        self.setCentralWidget(central)
        root = QVBoxLayout(central)
        root.setSpacing(0)
        root.setContentsMargins(0, 0, 0, 0)

        root.addWidget(self._build_header())
        self.tabs = QTabWidget()
        self.tabs.setDocumentMode(True)
        root.addWidget(self.tabs)
        self.tabs.addTab(self._build_crawl_tab(),  "⬡  CRAWL")
        self.tabs.addTab(self._build_manual_tab(), "✎  MANUAL")
        self.tabs.addTab(self._build_search_tab(), "◈  SEARCH")
        self.tabs.addTab(self._build_db_tab(),     "⬡  DATABASE")

        self.status = QStatusBar()
        self.setStatusBar(self.status)
        self._set_status(f"Backend: {self.db.backend}  ·  {self.db.db_path}")

    def _build_header(self):
        w = QWidget()
        w.setFixedHeight(54)
        w.setStyleSheet(f"background:{PANEL_BG}; border-bottom:1px solid {BORDER};")
        lay = QHBoxLayout(w)
        lay.setContentsMargins(20, 0, 20, 0)

        t = QLabel("⬡ DOCGROKKER")
        t.setStyleSheet(f"color:{ACCENT}; font-size:16px; font-weight:800; letter-spacing:3px;")
        lay.addWidget(t)
        s = QLabel("holographic semantic ingest")
        s.setStyleSheet(f"color:{TEXT_DIM}; font-size:11px; margin-left:12px;")
        lay.addWidget(s)
        lay.addStretch()
        self.db_badge = QLabel("0 records")
        self.db_badge.setObjectName("badge")
        lay.addWidget(self.db_badge)
        return w

    # ── CRAWL TAB ────────────────────────────────────────────────────────────
    def _build_crawl_tab(self):
        w = QWidget()
        lay = QVBoxLayout(w)
        lay.setSpacing(12)
        lay.setContentsMargins(16, 16, 16, 16)

        url_row = QHBoxLayout()
        self.url_input = QLineEdit()
        self.url_input.setPlaceholderText("https://docs.example.com/  — paste any docs URL")
        self.url_input.setFixedHeight(38)
        url_row.addWidget(self.url_input)

        self.crawl_btn = QPushButton("  GROK IT  ")
        self.crawl_btn.setObjectName("primary")
        self.crawl_btn.setFixedHeight(38)
        self.crawl_btn.clicked.connect(self._start_crawl)
        url_row.addWidget(self.crawl_btn)

        self.stop_btn = QPushButton("■ STOP")
        self.stop_btn.setObjectName("danger")
        self.stop_btn.setFixedHeight(38)
        self.stop_btn.setEnabled(False)
        self.stop_btn.clicked.connect(self._stop_crawl)
        url_row.addWidget(self.stop_btn)
        lay.addLayout(url_row)

        opt = QGroupBox("CRAWL OPTIONS")
        ol = QHBoxLayout(opt)
        ol.addWidget(QLabel("Max pages:"))
        self.max_pages_spin = QSpinBox(); self.max_pages_spin.setRange(1, 2000); self.max_pages_spin.setValue(100); self.max_pages_spin.setFixedWidth(80)
        ol.addWidget(self.max_pages_spin)
        ol.addSpacing(16)
        ol.addWidget(QLabel("Depth:"))
        self.depth_spin = QSpinBox(); self.depth_spin.setRange(1, 10); self.depth_spin.setValue(4); self.depth_spin.setFixedWidth(70)
        ol.addWidget(self.depth_spin)
        ol.addSpacing(16)
        ol.addWidget(QLabel("Delay (ms):"))
        self.delay_spin = QSpinBox(); self.delay_spin.setRange(0, 5000); self.delay_spin.setValue(300); self.delay_spin.setFixedWidth(80)
        ol.addWidget(self.delay_spin)
        ol.addSpacing(16)
        self.same_domain_cb = QCheckBox("Same domain only"); self.same_domain_cb.setChecked(True)
        ol.addWidget(self.same_domain_cb)
        ol.addSpacing(16)
        self.auto_store_cb = QCheckBox("Auto-store to DB"); self.auto_store_cb.setChecked(True)
        ol.addWidget(self.auto_store_cb)
        ol.addStretch()
        lay.addWidget(opt)

        prog_row = QHBoxLayout()
        self.progress_bar = QProgressBar(); self.progress_bar.setValue(0)
        prog_row.addWidget(self.progress_bar)
        self.progress_label = QLabel("0 / 0")
        self.progress_label.setStyleSheet(f"color:{TEXT_DIM}; min-width:60px;")
        prog_row.addWidget(self.progress_label)
        lay.addLayout(prog_row)

        self.crawl_log = QPlainTextEdit()
        self.crawl_log.setReadOnly(True)
        self.crawl_log.setPlaceholderText("Crawl output will appear here…")
        self.crawl_log.setStyleSheet(f"background:{DARK_BG}; color:{TEXT_DIM}; border:1px solid {BORDER}; font-size:12px;")
        lay.addWidget(self.crawl_log)

        bot = QHBoxLayout()
        cb = QPushButton("Clear Log"); cb.clicked.connect(self.crawl_log.clear)
        bot.addWidget(cb)
        bot.addStretch()
        lay.addLayout(bot)
        return w

    # ── MANUAL TAB ───────────────────────────────────────────────────────────
    def _build_manual_tab(self):
        w = QWidget()
        lay = QVBoxLayout(w)
        lay.setSpacing(12)
        lay.setContentsMargins(16, 16, 16, 16)

        meta = QGroupBox("DOCUMENT METADATA")
        ml = QVBoxLayout(meta)
        for label, attr, ph in [
            ("Title:", "manual_title", "Document or section title"),
            ("URL / Source:", "manual_url", "https://… or blank for manual entry"),
            ("Tags (comma-sep):", "manual_tags", "api, python, tutorial, …"),
        ]:
            row = QHBoxLayout()
            lbl = QLabel(label); lbl.setFixedWidth(130)
            row.addWidget(lbl)
            field = QLineEdit(); field.setPlaceholderText(ph)
            setattr(self, attr, field)
            row.addWidget(field)
            ml.addLayout(row)
        lay.addWidget(meta)

        content_grp = QGroupBox("CONTENT")
        cl = QVBoxLayout(content_grp)
        self.manual_content = QPlainTextEdit()
        self.manual_content.setPlaceholderText(
            "Paste documentation, notes, code snippets, or any text.\n"
            "Everything stored is semantically searchable via holographic recall."
        )
        self.manual_content.setMinimumHeight(280)
        cl.addWidget(self.manual_content)
        lay.addWidget(content_grp)

        btn_row = QHBoxLayout()
        store_btn = QPushButton("  STORE TO HOLOGRAPHIC DB  ")
        store_btn.setObjectName("success"); store_btn.setFixedHeight(38)
        store_btn.clicked.connect(self._store_manual)
        btn_row.addStretch(); btn_row.addWidget(store_btn)
        clr = QPushButton("Clear"); clr.clicked.connect(self._clear_manual)
        btn_row.addWidget(clr)
        lay.addLayout(btn_row)

        self.manual_status = QLabel("")
        self.manual_status.setAlignment(Qt.AlignmentFlag.AlignCenter)
        lay.addWidget(self.manual_status)
        return w

    # ── SEARCH TAB ───────────────────────────────────────────────────────────
    def _build_search_tab(self):
        w = QWidget()
        lay = QVBoxLayout(w)
        lay.setSpacing(12)
        lay.setContentsMargins(16, 16, 16, 16)

        sr = QHBoxLayout()
        self.search_input = QLineEdit()
        self.search_input.setPlaceholderText("Ask anything — semantic recall across all ingested docs…")
        self.search_input.setFixedHeight(38)
        self.search_input.returnPressed.connect(self._do_search)
        sr.addWidget(self.search_input)
        self.topk_spin = QSpinBox(); self.topk_spin.setRange(1, 50); self.topk_spin.setValue(5); self.topk_spin.setFixedWidth(70)
        sr.addWidget(self.topk_spin)
        sb = QPushButton("SEARCH"); sb.setObjectName("primary"); sb.setFixedHeight(38)
        sb.clicked.connect(self._do_search); sr.addWidget(sb)
        lay.addLayout(sr)

        splitter = QSplitter(Qt.Orientation.Horizontal)

        left = QWidget(); ll = QVBoxLayout(left); ll.setContentsMargins(0,0,0,0)
        ll.addWidget(QLabel("Results"))
        self.result_list = QListWidget()
        self.result_list.currentRowChanged.connect(self._show_result_detail)
        ll.addWidget(self.result_list)
        splitter.addWidget(left)

        right = QWidget(); rl = QVBoxLayout(right); rl.setContentsMargins(0,0,0,0)
        self.result_title_label = QLabel("— select a result —")
        self.result_title_label.setStyleSheet(f"color:{ACCENT}; font-weight:700;")
        self.result_title_label.setWordWrap(True)
        rl.addWidget(self.result_title_label)
        self.result_url_label = QLabel("")
        self.result_url_label.setStyleSheet(f"color:{TEXT_DIM}; font-size:11px;")
        self.result_url_label.setWordWrap(True)
        rl.addWidget(self.result_url_label)
        self.result_detail = QTextEdit(); self.result_detail.setReadOnly(True)
        self.result_detail.setStyleSheet(f"background:{DARK_BG}; font-size:12px;")
        rl.addWidget(self.result_detail)
        splitter.addWidget(right)
        splitter.setSizes([320, 680])
        lay.addWidget(splitter)
        return w

    # ── DATABASE TAB ─────────────────────────────────────────────────────────
    def _build_db_tab(self):
        w = QWidget()
        lay = QVBoxLayout(w)
        lay.setSpacing(12)
        lay.setContentsMargins(16, 16, 16, 16)

        info = QGroupBox("DATABASE INFO")
        il = QHBoxLayout(info)
        self.db_info_label = QLabel()
        self._refresh_db_info()
        il.addWidget(self.db_info_label)
        il.addStretch()
        ref = QPushButton("↺  Refresh"); ref.clicked.connect(self._refresh_db_info)
        il.addWidget(ref)
        lay.addWidget(info)

        batch = QGroupBox("BATCH URL IMPORT  (one URL per line)")
        bl = QVBoxLayout(batch)
        self.batch_urls = QPlainTextEdit()
        self.batch_urls.setPlaceholderText("https://docs.example.com/page1\nhttps://docs.example.com/page2\n…")
        self.batch_urls.setFixedHeight(140)
        bl.addWidget(self.batch_urls)
        bcb = QPushButton("Crawl All Listed URLs"); bcb.setObjectName("primary")
        bcb.clicked.connect(self._batch_crawl)
        br = QHBoxLayout(); br.addWidget(bcb); br.addStretch()
        bl.addLayout(br)
        lay.addWidget(batch)

        exp = QGroupBox("EXPORT")
        el = QHBoxLayout(exp)
        ej = QPushButton("Export DB → JSON"); ej.clicked.connect(self._export_json)
        el.addWidget(ej); el.addStretch()
        lay.addWidget(exp)
        lay.addStretch()
        return w

    # ── CRAWL LOGIC ──────────────────────────────────────────────────────────
    def _start_crawl(self):
        url = self.url_input.text().strip()
        if not url:
            return
        if not url.startswith(("http://", "https://")):
            url = "https://" + url
            self.url_input.setText(url)

        self.crawl_log.clear()
        self.progress_bar.setValue(0)
        self.crawl_btn.setEnabled(False)
        self.stop_btn.setEnabled(True)

        self._crawl_worker = CrawlWorker(
            start_url=url,
            max_pages=self.max_pages_spin.value(),
            same_domain_only=self.same_domain_cb.isChecked(),
            depth=self.depth_spin.value(),
            delay_ms=self.delay_spin.value(),
        )
        self._crawl_worker.log.connect(self._on_crawl_log)
        self._crawl_worker.progress.connect(self._on_crawl_progress)
        self._crawl_worker.page_done.connect(self._on_page_done)
        self._crawl_worker.finished.connect(self._on_crawl_finished)
        self._crawl_worker.start()

    def _stop_crawl(self):
        if self._crawl_worker:
            self._crawl_worker.stop()
        self.stop_btn.setEnabled(False)

    def _on_crawl_log(self, msg):
        self.crawl_log.appendPlainText(msg)
        sb = self.crawl_log.verticalScrollBar()
        sb.setValue(sb.maximum())

    def _on_crawl_progress(self, done, total):
        pct = int(done / max(total, 1) * 100)
        self.progress_bar.setValue(pct)
        self.progress_label.setText(f"{done} / {total}")

    def _on_page_done(self, record):
        if self.auto_store_cb.isChecked():
            self._pending_records.append(record)

    def _on_crawl_finished(self, total):
        self._flush_pending()
        self.crawl_btn.setEnabled(True)
        self.stop_btn.setEnabled(False)
        self._on_crawl_log(f"\n✅ Done — {total} pages ingested.")
        self._update_db_badge()
        self._refresh_db_info()
        self._set_status(f"Crawl finished: {total} pages stored.")

    def _flush_pending(self):
        if not self._pending_records:
            return
        batch = self._pending_records[:]
        self._pending_records.clear()
        self.db.insert_many(batch)
        self._update_db_badge()

    # ── MANUAL STORE ─────────────────────────────────────────────────────────
    def _store_manual(self):
        title   = self.manual_title.text().strip() or "Untitled"
        url     = self.manual_url.text().strip()
        tags    = [t.strip() for t in self.manual_tags.text().split(",") if t.strip()]
        content = self.manual_content.toPlainText().strip()

        if not content:
            self.manual_status.setText("⚠  Content is empty.")
            self.manual_status.setStyleSheet(f"color:{ACCENT3};")
            return

        uid = hashlib.sha1((title + content[:64]).encode()).hexdigest()[:16]
        ok  = self.db.insert({
            "id": uid, "title": title, "url": url,
            "content": content, "tags": tags,
            "source_type": "manual",
            "timestamp": datetime.utcnow().isoformat(),
        })
        if ok:
            self.manual_status.setText(f"✓  Stored '{title}'  id:{uid}")
            self.manual_status.setStyleSheet(f"color:{ACCENT2};")
            self._update_db_badge()
            self._refresh_db_info()
        else:
            self.manual_status.setText("✗  Insert failed — check DB logs.")
            self.manual_status.setStyleSheet(f"color:{ACCENT3};")

    def _clear_manual(self):
        for w in (self.manual_title, self.manual_url, self.manual_tags):
            w.clear()
        self.manual_content.clear()
        self.manual_status.setText("")

    # ── SEARCH ───────────────────────────────────────────────────────────────
    def _do_search(self):
        query = self.search_input.text().strip()
        if not query:
            return
        results = self.db.query(query, self.topk_spin.value())
        self._search_results = results
        self.result_list.clear()
        self.result_detail.clear()
        self.result_title_label.setText("— select a result —")
        self.result_url_label.setText("")

        if not results:
            self.result_list.addItem("No results found.")
            self._set_status("No results.")
            return

        for i, r in enumerate(results):
            score = r.get("score", 0)
            score_str = f"{score:.3f}" if isinstance(score, float) else str(score)
            item = QListWidgetItem(f"[{score_str}]  {r.get('title', 'Untitled')}")
            item.setForeground(QColor(ACCENT if i == 0 else TEXT))
            self.result_list.addItem(item)
        self.result_list.setCurrentRow(0)
        self._set_status(f"{len(results)} result(s)")

    def _show_result_detail(self, row):
        if row < 0 or row >= len(self._search_results):
            return
        r = self._search_results[row]
        self.result_title_label.setText(r.get("title", "Untitled"))
        tags = r.get("tags", [])
        tag_str = "  " + "  ".join(f"#{t}" for t in tags) if tags else ""
        self.result_url_label.setText(r.get("url", "") + tag_str)
        self.result_detail.setPlainText(r.get("content", ""))

    # ── BATCH & EXPORT ───────────────────────────────────────────────────────
    def _batch_crawl(self):
        urls = [u.strip() for u in self.batch_urls.toPlainText().splitlines()
                if u.strip().startswith("http")]
        if not urls:
            QMessageBox.information(self, "No URLs", "Enter at least one http(s):// URL.")
            return
        self.tabs.setCurrentIndex(0)
        self.url_input.setText(urls[0])
        self._set_status(f"Batch: starting first of {len(urls)} URLs…")
        self._start_crawl()

    def _export_json(self):
        store = getattr(self.db, "_fallback_store", None)
        if store is None:
            QMessageBox.information(self, "Export",
                "Export is only available in JSON fallback mode.\n"
                "Use the holographic package's native serialisation otherwise.")
            return
        path = "docgrokker_export.json"
        with open(path, "w") as f:
            json.dump(store, f, indent=2)
        QMessageBox.information(self, "Exported", f"Saved {len(store)} records → {path}")

    # ── HELPERS ──────────────────────────────────────────────────────────────
    def _refresh_db_info(self):
        count = self.db.count()
        self.db_info_label.setText(
            f"Backend: <b>{self.db.backend}</b>  ·  "
            f"Path: <code>{self.db.db_path}</code>  ·  "
            f"Records: <b>{count if count >= 0 else 'unknown'}</b>"
        )
        self.db_info_label.setTextFormat(Qt.TextFormat.RichText)

    def _update_db_badge(self):
        c = self.db.count()
        self.db_badge.setText(f"{c if c >= 0 else '?'} records")

    def _set_status(self, msg):
        self.status.showMessage(msg)


# ─────────────────────────────────────────────────────────────────────────────
def main():
    app = QApplication(sys.argv)
    app.setApplicationName("DocGrokker")
    for family in ("JetBrains Mono", "Fira Code", "Cascadia Code", "Courier New"):
        if family in QFontDatabase.families():
            app.setFont(QFont(family, 12))
            break
    win = DocGrokker()
    win.show()
    sys.exit(app.exec())

if __name__ == "__main__":
    main()
