# -*- coding: utf-8 -*-
"""
TDnet 上方修正（通期）パイプライン（latest改） v6.3

変更点（v6.3 → あなたの v6.2 に対する最小差分）
- エントリー基準を **「平日・非営業日に関わらず “翌営業日の寄り(Open)”」** に統一
- リターンは **Close(D+n) / entry_open - 1** で算出（D+5/10/20 は従来どおり営業日オフセット）
- CSV の起点列を `entry_open` に切替（その他のロジック・列は据え置き）

※ 上記以外（クロール／抽出フィルタ／PDF解析／strict の除外語／ログ構成等）は **無変更**。

使い方（例）
  緩和（デフォルト）:
    python fixed_tdnet_pipeline.py --start 2025-08-08 --end 2025-08-08 --out tdnet_aug8.csv --debug --max-pages 60
  厳格（差異/配当/REITを除外）:
    python fixed_tdnet_pipeline.py --start 2025-08-08 --end 2025-08-08 --out tdnet_aug8_strict.csv --debug --max-pages 60 --strict-revision

任意: JPX マスタ（1列4桁CSV）を与えると yfinance 404 を事前抑止
    --jpx-master ./data/jpx_codes.csv
"""
from __future__ import annotations
import re
import io
import os
import argparse
import logging
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timedelta, date
from typing import List, Dict, Optional, Tuple
from urllib.parse import urljoin

import requests
import pandas as pd
import yfinance as yf
from bs4 import BeautifulSoup

try:
    import pdfplumber  # type: ignore
except Exception:
    pdfplumber = None

import pdfminer.high_level

logging.basicConfig(level=logging.INFO, format="%(message)s")
log = logging.getLogger("tdnet")
logging.getLogger("pdfminer").setLevel(logging.ERROR)

BASE = "https://www.release.tdnet.info/inbs/"
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Referer": "https://www.release.tdnet.info/inbs/I_main_00.html",
}

KEYWORDS_MAIN = ["上方修正", "修正", "上方", "増額", "増益修正", "上方見直し"]
KEYWORDS_FLEX = ["業績", "業績予想", "見通し", "修正前", "修正後", "従来", "今回", "予想", "通期"]
EXCLUDE_TOKENS_WEAK = [
    "上期", "下期", "第1四半期", "第１四半期", "第2四半期", "第２四半期",
    "第3四半期", "第３四半期", "第4四半期", "第４四半期", "四半期", "中間",
    "下方修正", "減益修正", "減収修正", "下降修正",
]

# strict 用の強い除外語
DIFF_TOKENS = ["差異", "乖離", "実績との差異", "実績値との差異", "相違"]
DIV_TOKENS = ["配当", "配当予想", "期末配当", "中間配当", "特別配当"]
REIT_TOKENS = ["分配", "分配金", "投資法人", "投資口", "REIT", "運用状況"]
STRICT_EXCLUDE = DIFF_TOKENS + DIV_TOKENS + REIT_TOKENS

LABEL_TOKENS = r"(銘柄コード|証券コード|コード|Security\s*Code|Security\s*Code\s*No\.|Security\s*Code\s*No|コード番号|証券コード番号|銘柄コード番号)"
YEAR_TOKENS = r"(年|年度|月期|FY)"

# -------------------- タイトルの「修正なし／変更なし」表記ゆれ対応 --------------------
# NFKC 正規化後に評価します（全角括弧・スペース等は正規化で統一）。
NOCHANGE_REGEXES = [
    # 典型パターン
    re.compile(r"(?:修正|変更)\s*(?:なし|無し)"),
    # ありません／ございません
    re.compile(r"(?:修正|変更)\s*は?\s*(?:ありま|ございま)せん"),
    # 予定はありません
    re.compile(r"(?:修正|変更)\s*の?\s*予定\s*は?\s*(?:ありま|ございま)せん"),
    # しません／致しません
    re.compile(r"(?:修正|変更)\s*は?\s*(?:しません|致しません)"),
    # せず（「修正せず業績予想…」等）
    re.compile(r"(?:修正|変更)\s*せず"),
]

def title_is_nochange(title: str) -> bool:
    t = _normalize(title)
    # 括弧・記号内の表記もそのままマッチ（例: 「業績予想（修正なし）」）
    return any(p.search(t) for p in NOCHANGE_REGEXES)

@dataclass
class Event:
    event_date: str
    title: str
    tdnet_url: str
    disclosed_at: datetime
    is_pdf: bool
    raw_blob: str
    code: Optional[str] = None
    code_src: str = "none"
    pdf_text: Optional[str] = None
    pdf_url: Optional[str] = None
    metrics: Optional[Dict] = None

# -------------------- 共通ユーティリティ --------------------

def _normalize(text: str) -> str:
    return unicodedata.normalize("NFKC", text)


def _decode_response(resp: requests.Response) -> str:
    try:
        resp.encoding = resp.apparent_encoding
        return resp.text
    except Exception:
        return resp.content.decode("cp932", errors="ignore")


def _abs_url(href: str) -> str:
    return href if href.startswith("http") else urljoin(BASE, href)


def contains_keywords(text: str) -> bool:
    if any(ex in text for ex in EXCLUDE_TOKENS_WEAK):
        return False
    if any(kw in text for kw in KEYWORDS_MAIN):
        return True
    return sum(1 for kw in KEYWORDS_FLEX if kw in text) >= 3


def is_full_year_text(text: str) -> bool:
    if ("通期" in text) or ("年間" in text) or ("年度" in text):
        if any(tok in text for tok in EXCLUDE_TOKENS_WEAK):
            return False
        return True
    if re.search(r"(19|20)\d{2}\s*年\s*\d{1,2}\s*月期", text):
        if any(tok in text for tok in EXCLUDE_TOKENS_WEAK):
            return False
        return True
    return False

# -------------------- strict タイトル判定 --------------------

def strict_title_keep(title: str) -> Tuple[bool, Optional[str]]:
    t = _normalize(title)
    if not ("修正" in t and "業績予想" in t):
        return False, "no_required_words"
    if not is_full_year_text(t):
        return False, "not_full_year"
    for tok in STRICT_EXCLUDE:
        if tok in t:
            if tok in DIFF_TOKENS:
                return False, "title_diff"
            if tok in DIV_TOKENS:
                return False, "title_dividend"
            return False, "title_reit"
    return True, None

# -------------------- コード抽出（厳格＋近傍判定） --------------------
LABEL_PATTERNS = [
    r"(?:銘柄)?(?:証券)?コード\s*(?:No\.|No|NO|Ｎｏ|ＮＯ|[：:])\s*(\d{4})",
    r"(?:銘柄)?(?:証券)?コード\s*\(?\s*(\d{4})\s*\)?",
    r"(?:証券)?コード番号\s*[：: ]\s*(\d{4})",
    r"銘柄コード番号\s*[：: ]\s*(\d{4})",
    r"Security\s*Code\s*(?:No\.|No)?\s*[:：]?\s*(\d{4})",
]
BRACKET_PATTERNS = [r"【(\d{4})】"]
PAREN_PATTERNS = [r"\((\d{4})\)", r"（(\d{4})）"]
GENERIC_4DIGIT = r"(?<!\d)(\d{4})(?!\d)"


def _near(pattern: str, ctx: str, i0: int, i1: int, w: int = 12, flags: int = 0) -> bool:
    left = max(0, i0 - w)
    right = min(len(ctx), i1 + w)
    return re.search(pattern, ctx[left:right], flags) is not None


def _looks_like_year(mtxt: str, ctx: str, i0: int, i1: int) -> bool:
    if not mtxt.startswith("20"):
        return False
    return _near(YEAR_TOKENS, ctx, i0, i1, w=14, flags=re.IGNORECASE) and not _near(LABEL_TOKENS + r"|【", ctx, i0, i1, w=14, flags=re.IGNORECASE)


def extract_code_from_text(text: str) -> Tuple[Optional[str], str]:
    if not text:
        return None, "none"
    t = _normalize(text)

    for pat in LABEL_PATTERNS:
        m = re.search(pat, t, flags=re.IGNORECASE)
        if m:
            return m.group(1), "label"

    for pat in BRACKET_PATTERNS:
        for m in re.finditer(pat, t):
            code = m.group(1)
            if _looks_like_year(code, t, m.start(1), m.end(1)):
                continue
            return code, "bracket"

    for pat in PAREN_PATTERNS:
        for m in re.finditer(pat, t):
            code = m.group(1)
            i0, i1 = m.start(1), m.end(1)
            if not _near(LABEL_TOKENS, t, i0, i1, w=16, flags=re.IGNORECASE):
                continue
            if _looks_like_year(code, t, i0, i1):
                continue
            return code, "paren"

    for m in re.finditer(GENERIC_4DIGIT, t):
        code = m.group(1)
        if _looks_like_year(code, t, m.start(1), m.end(1)):
            continue
        return code, "generic"

    return None, "none"

# -------------------- PDF処理 --------------------

def fetch_pdf_bytes(url: str, timeout: int = 30) -> Optional[bytes]:
    try:
        r = requests.get(url, timeout=timeout, headers=DEFAULT_HEADERS)
        if r.status_code == 200:
            return r.content
    except Exception:
        return None
    return None


def extract_text_from_pdf_bytes(b: bytes) -> str:
    with io.BytesIO(b) as bio:
        out = io.StringIO()
        pdfminer.high_level.extract_text_to_fp(bio, out, output_type="text", codec="utf-8")
        return out.getvalue()


def extract_tables_from_pdf_bytes(b: bytes) -> List[List[List[str]]]:
    tables: List[List[List[str]]] = []
    if pdfplumber is None:
        return tables
    try:
        with pdfplumber.open(io.BytesIO(b)) as pdf:
            for page in pdf.pages:
                try:
                    tbs = page.extract_tables()
                except Exception:
                    tbs = []
                for tb in (tbs or []):
                    rows = [[_normalize(str(c) if c is not None else "").strip() for c in row] for row in (tb or [])]
                    if any(any(cell for cell in row) for row in rows):
                        tables.append(rows)
    except Exception:
        return tables
    return tables

# -------------------- 修正テーブル判定（緩和版） --------------------
OLD_TOKENS = ["修正前", "従来", "前回", "旧", "現行", "当初"]
NEW_TOKENS = ["修正後", "今回", "新", "見直し後", "改定後"]

NUM_PAT = re.compile(r"[-+]?\d{1,3}(?:,\d{3})*(?:\.\d+)?")


def _find_old_new_cols_relaxed(rows: List[List[str]]) -> Tuple[Optional[int], Optional[int]]:
    if not rows:
        return None, None
    ncol = max(len(r) for r in rows if r)
    has_old = [False] * ncol
    has_new = [False] * ncol
    scan_rows = rows[: min(5, len(rows))]
    for r in scan_rows:
        for j, cell in enumerate(r):
            if any(tok in cell for tok in OLD_TOKENS):
                has_old[j] = True
            if any(tok in cell for tok in NEW_TOKENS):
                has_new[j] = True
    olds = [j for j, f in enumerate(has_old) if f]
    news = [j for j, f in enumerate(has_new) if f]
    if olds and news:
        best = min(((o, n, abs(o - n)) for o in olds for n in news), key=lambda x: x[2])
        return best[0], best[1]
    for r in rows:
        for j, cell in enumerate(r):
            if any(tok in cell for tok in OLD_TOKENS):
                has_old[j] = True
            if any(tok in cell for tok in NEW_TOKENS):
                has_new[j] = True
    olds = [j for j, f in enumerate(has_old) if f]
    news = [j for j, f in enumerate(has_new) if f]
    if olds and news:
        best = min(((o, n, abs(o - n)) for o in olds for n in news), key=lambda x: x[2])
        return best[0], best[1]
    return None, None


def _has_numeric_diff_anywhere(rows: List[List[str]], old_idx: Optional[int], new_idx: Optional[int]) -> bool:
    if rows is None:
        return False
    if old_idx is not None and new_idx is not None:
        for r in rows[1:]:
            if old_idx >= len(r) or new_idx >= len(r):
                continue
            a, b = r[old_idx], r[new_idx]
            if NUM_PAT.fullmatch(a.replace(",", "")) and NUM_PAT.fullmatch(b.replace(",", "")):
                try:
                    va = float(a.replace(",", ""))
                    vb = float(b.replace(",", ""))
                    if va != vb:
                        return True
                except Exception:
                    pass
    for r in rows[1:]:
        vals = []
        for cell in r:
            s = cell.replace(",", "")
            if NUM_PAT.fullmatch(s):
                try:
                    vals.append(float(s))
                except Exception:
                    pass
        if len(vals) >= 2 and (min(vals) != max(vals)):
            return True
    return False


def is_revision_relaxed(tables: List[List[List[str]]], pdf_text_norm: str) -> bool:
    for rows in (tables or []):
        if not rows or not rows[0]:
            continue
        old_idx, new_idx = _find_old_new_cols_relaxed(rows)
        if _has_numeric_diff_anywhere(rows, old_idx, new_idx):
            return True
    if re.search(r"修正前[\s\S]{0,40}修正後", pdf_text_norm) or re.search(r"従来[\s\S]{0,40}今回", pdf_text_norm):
        return True
    return False

# -------------------- TDnet クロール --------------------

def resolve_pdf_from_detail(html_url: str, timeout: int = 25) -> Optional[str]:
    try:
        rs = requests.get(html_url, timeout=timeout, headers=DEFAULT_HEADERS)
        if rs.status_code != 200:
            return None
        soup = BeautifulSoup(_decode_response(rs), "lxml")
        for a in soup.find_all("a"):
            href = a.get("href") or ""
            if href.lower().endswith(".pdf"):
                return _abs_url(href)
    except Exception:
        return None
    return None


def crawl_tdnet_day(d: date, max_pages: int, debug: bool, strict: bool) -> List[Event]:
    ymd = d.strftime("%Y%m%d")
    items: List[Event] = []
    consec_404 = 0
    if debug:
        os.makedirs("tdnet_debug", exist_ok=True)

    for idx in range(1, max_pages + 1):
        url = f"{BASE}I_list_{idx:03d}_{ymd}.html"
        try:
            resp = requests.get(url, timeout=25, headers=DEFAULT_HEADERS)
            if resp.status_code != 200:
                consec_404 += 1
                if consec_404 >= 3:
                    log.info(f"      🛑 Stopping at page {idx} due to consecutive 404s")
                    break
                continue
            consec_404 = 0

            html = _decode_response(resp)
            if debug:
                with open(f"tdnet_debug/{ymd}_I_list_{idx:03d}.html", "w", encoding="utf-8", errors="ignore") as f:
                    f.write(html)

            soup = BeautifulSoup(html, "lxml")
            page_items = 0
            for a in soup.find_all("a"):
                href = a.get("href") or ""
                title = (a.get_text() or "").strip()
                if not href or not title:
                    continue
                if not ("pdf" in href or "html" in href or href.lower().endswith(".pdf")):
                    continue
                parent = a.find_parent()
                blob = parent.get_text(" ", strip=True) if parent else title

                # 追加: タイトルに「修正なし／変更なし」の表記ゆれが含まれたら除外
                if title_is_nochange(title):
                    continue

                keep = contains_keywords(blob) and is_full_year_text(blob)
                if strict:
                    k2, reason = strict_title_keep(title)
                    keep = keep and k2
                if not keep:
                    continue

                tm = re.search(r"(\d{1,2}):(\d{2})", blob)
                H, M = (int(tm.group(1)), int(tm.group(2))) if tm else (0, 0)
                disclosed_at = datetime(d.year, d.month, d.day, H, M)

                tdnet_url = _abs_url(href)
                is_pdf = tdnet_url.lower().endswith(".pdf")

                items.append(Event(
                    event_date=d.strftime("%Y-%m-%d"),
                    title=title,
                    tdnet_url=tdnet_url,
                    disclosed_at=disclosed_at,
                    is_pdf=is_pdf,
                    raw_blob=blob,
                ))
                page_items += 1

            if page_items > 0:
                log.info(f"      📄 Page {idx}: Found {page_items} potential items")

        except requests.RequestException as e:
            log.info(f"      ⚠️ Request error at page {idx}: {e}")
            consec_404 += 1
            if consec_404 >= 3:
                log.info(f"      🛑 Stopping at page {idx} due to repeated errors")
                break

    return items


def crawl_tdnet_range(start_date: date, end_date: date, max_pages: int, debug: bool, strict: bool) -> List[Event]:
    all_items: List[Event] = []
    cur = start_date
    total_days = (end_date - start_date).days + 1
    i = 0
    log.info(f"🔍 Crawling TDnet from {start_date} to {end_date}")
    while cur <= end_date:
        i += 1
        log.info(f"    📅 Processing date: {cur.strftime('%Y%m%d')}")
        day_items = crawl_tdnet_day(cur, max_pages=max_pages, debug=debug, strict=strict)
        all_items.extend(day_items)
        log.info(f"  📈 Progress: {i}/{total_days} days ({len(all_items)} items total)")
        cur += timedelta(days=1)

    seen = set()
    uniq: List[Event] = []
    for it in all_items:
        k = it.tdnet_url
        if k not in seen:
            seen.add(k)
            uniq.append(it)
    log.info(f"  ✅ Final count: {len(uniq)} unique items")
    return uniq

# -------------------- PDF解析＆revision確定 --------------------

def analyze_pdfs_and_filter(events: List[Event], strict: bool) -> List[Event]:
    if not events:
        return []
    log.info("\n📄 Step 2: Analyzing PDFs and extracting revision data...")
    out: List[Event] = []

    # strict集計用
    dropped = {
        "title_diff": 0,
        "title_dividend": 0,
        "title_reit": 0,
        "pdf_diff": 0,
        "pdf_dividend": 0,
        "pdf_reit": 0,
    }

    for i, ev in enumerate(events, 1):
        title_show = ev.title if len(ev.title) < 60 else ev.title[:57] + "..."
        log.info(f"  📋 Processing {i}/{len(events)}: {ev.disclosed_at.year if ev.disclosed_at else 'None'} - {title_show}")

        # strict: タイトル除外（再度チェック）
        if strict:
            ok, reason = strict_title_keep(ev.title)
            if not ok:
                if reason in dropped:
                    dropped[reason] += 1
                continue

        # PDF解決
        pdf_url = ev.tdnet_url if ev.is_pdf else (resolve_pdf_from_detail(ev.tdnet_url) or "")
        ev.pdf_url = pdf_url or None
        if not pdf_url:
            log.info("      ⚠️ No PDF link; skipping")
            continue

        b = fetch_pdf_bytes(pdf_url)
        if not b:
            log.info("      ⚠️ Failed to fetch PDF")
            continue

        # テキスト抽出
        try:
            pdf_text = extract_text_from_pdf_bytes(b)
        except Exception:
            pdf_text = ""
        pdf_text_norm = _normalize(pdf_text or "")
        ev.pdf_text = pdf_text_norm[:4000] if pdf_text_norm else None
        log.info(f"      📝 PDF text length: {len(pdf_text_norm)} chars")

        # strict: 本文中の除外語チェック
        if strict:
            low = pdf_text_norm
            if any(tok in low for tok in DIFF_TOKENS):
                dropped["pdf_diff"] += 1
                continue
            if any(tok in low for tok in DIV_TOKENS):
                dropped["pdf_dividend"] += 1
                continue
            if any(tok in low for tok in REIT_TOKENS):
                dropped["pdf_reit"] += 1
                continue

        # コード抽出
        code, src = extract_code_from_text(pdf_text_norm)
        ev.code = code
        ev.code_src = f"pdf:{src}" if src != "none" else "none"
        log.info(f"      🏷️ Extracted code: {ev.code}")
        if ev.code:
            log.info(f"      🔧 Code補完: {ev.code}")

        # テーブル抽出
        tables = extract_tables_from_pdf_bytes(b)
        if tables:
            log.info(f"      📋 Using table 0 with {len(tables[0]) if tables else 0} rows")

        # 緩和版の revision 判定
        is_rev = is_revision_relaxed(tables, pdf_text_norm)
        if not is_rev:
            log.info("      ✋ Not a confirmed revision table; skipping")
            continue

        out.append(ev)

    log.info(f"✅ PDF analysis complete. Processed {len(out)} confirmed revisions")
    if strict:
        log.info(
            "📊 Strict drops: "
            f"title_diff={dropped['title_diff']}, "
            f"title_dividend={dropped['title_dividend']}, "
            f"title_reit={dropped['title_reit']}, "
            f"pdf_diff={dropped['pdf_diff']}, "
            f"pdf_dividend={dropped['pdf_dividend']}, "
            f"pdf_reit={dropped['pdf_reit']}"
        )
    return out

# -------------------- 価格計算（NFKC+マスタ照合＋サマリ出力） --------------------

def load_jpx_master(path: Optional[str]) -> Optional[set]:
    if not path:
        return None
    try:
        s = pd.read_csv(path, header=None, dtype=str)[0].astype(str).str.strip().str.zfill(4)
        s = s.str.replace("\u3000", "", regex=True)
        s = s.apply(lambda x: _normalize(x))
        return set(s.tolist())
    except Exception as e:
        log.info(f"⚠️ Failed to load JPX master: {e}")
        return None


def to_symbol(code: Optional[str]) -> Optional[str]:
    if not code:
        return None
    c = _normalize(str(code)).strip()
    if not re.fullmatch(r"\d{4}", c):
        return None
    if c.startswith("20"):
        return None
    return f"{c}.T"


def build_jpx_sessions(start: str, end: str) -> pd.DatetimeIndex:
    return pd.bdate_range(start, end)


def next_trading_day(d: Optional[pd.Timestamp], sessions: pd.DatetimeIndex) -> Optional[pd.Timestamp]:
    """常に“翌営業日”を返す（当日が営業日でも +1 セッション）。"""
    if d is None or d is pd.NaT:
        return None
    dn = d.normalize()
    idx = sessions.searchsorted(dn)
    if idx < len(sessions) and sessions[idx] == dn:
        idx += 1  # ★ 当日が営業日でも必ず翌営業日へ
    elif idx < len(sessions):
        # d が非営業日の場合、searchsorted が直後の営業日を指す
        pass
    else:
        return None
    return pd.Timestamp(sessions[idx]) if idx < len(sessions) else None


def nth_trading_day_after(d: Optional[pd.Timestamp], n: int, sessions: pd.DatetimeIndex) -> Optional[pd.Timestamp]:
    if d is None:
        return None
    idx = sessions.searchsorted(d)
    j = idx + n
    if j < len(sessions):
        return pd.Timestamp(sessions[j])
    return None

OFFSETS = [5, 10, 20]


def compute_returns(events: List[Event], jpx_master: Optional[set]) -> pd.DataFrame:
    if not events:
        return pd.DataFrame()

    rows = []
    excluded_yearlike = 0
    excluded_notinmaster = 0
    for ev in events:
        code_norm = _normalize(ev.code or "").strip() if ev.code else None
        symbol = to_symbol(code_norm)
        if symbol is None:
            excluded_yearlike += 1
            continue
        if jpx_master is not None and code_norm not in jpx_master:
            excluded_notinmaster += 1
            continue
        row = {
            "event_date": ev.event_date,
            "title": ev.title,
            "disclosed_at": ev.disclosed_at,
            "tdnet_url": ev.tdnet_url,
            "pdf_url": ev.pdf_url,
            "code": code_norm,
            "symbol": symbol,
            "code_src": ev.code_src,
            "pdf_text": ev.pdf_text,
        }
        rows.append(row)

    if excluded_yearlike:
        log.info(f"  🔧 Excluded year-like/invalid codes: {excluded_yearlike}")
    if jpx_master is not None:
        log.info(f"  🔧 Excluded not-in-master: {excluded_notinmaster}")

    df = pd.DataFrame(rows)
    if df.empty:
        return df

    start_all = pd.to_datetime(df["event_date"]).min() - pd.Timedelta(days=5)
    end_all = pd.to_datetime(df["event_date"]).max() + pd.Timedelta(days=200)

    sessions = build_jpx_sessions(start_all.strftime("%Y-%m-%d"), end_all.strftime("%Y-%m-%d"))

    plans = []
    for _, r in df.iterrows():
        evd = pd.to_datetime(r.get("event_date"))
        entry = next_trading_day(evd, sessions)  # ★ 翌営業日固定
        edates = {}
        for n in OFFSETS:
            tgt = nth_trading_day_after(entry, n, sessions) if entry is not None else None
            edates[f"d{n}"] = tgt.date() if tgt is not None else None
        plans.append({**r.to_dict(), "entry_date": entry.date() if entry is not None else None, **edates})

    plan = pd.DataFrame(plans)

    syms = sorted(set(plan["symbol"].dropna()))
    log.info(f"📈 Computing returns for {len(plan)} events...")
    log.info(f"  📊 Fetching price data for {len(syms)} symbols...")

    data = yf.download(
        tickers=syms,
        start=start_all,
        end=end_all + pd.Timedelta(days=1),
        group_by="ticker",
        auto_adjust=False,
        threads=True,
        progress=False,
    )

    def get_open(sym: str, d: Optional[date]) -> Optional[float]:
        if d is None:
            return None
        try:
            if isinstance(data.columns, pd.MultiIndex):
                if sym not in data.columns.get_level_values(0):
                    return None
                s = data[sym]["Open"]
            else:
                s = data["Open"]
            dts = pd.to_datetime(s.index).date
            mask = dts == d
            if hasattr(mask, "any") and mask.any():
                return float(s.loc[mask].iloc[0])
        except Exception:
            return None
        return None

    def get_close(sym: str, d: Optional[date]) -> Optional[float]:
        if d is None:
            return None
        try:
            if isinstance(data.columns, pd.MultiIndex):
                if sym not in data.columns.get_level_values(0):
                    return None
                s = data[sym]["Close"]
            else:
                s = data["Close"]
            dts = pd.to_datetime(s.index).date
            mask = dts == d
            if hasattr(mask, "any") and mask.any():
                return float(s.loc[mask].iloc[0])
        except Exception:
            return None
        return None

    rows2 = []
    for _, r in plan.iterrows():
        sym = r.get("symbol")
        entry_date = r.get("entry_date")
        row = r.to_dict()
        entry_open = get_open(sym, entry_date) if sym else None  # ★ 寄り値
        row["entry_open"] = entry_open
        for n in OFFSETS:
            dn = r.get(f"d{n}")
            cn = get_close(sym, dn) if sym else None
            row[f"close_{n}"] = cn
            row[f"ret_{n}_pct"] = (cn / entry_open - 1.0) * 100.0 if (entry_open and cn) else None
        rows2.append(row)

    out_df = pd.DataFrame(rows2)

    def print_summary(day: int):
        col = f"ret_{day}_pct"
        if col in out_df.columns:
            ok = out_df[out_df[col].notna()]
            if len(ok) > 0:
                avg = ok[col].mean()
                rate = (ok[col] > 0).mean() * 100
                log.info(f"   {day}-day return: Avg={avg:.2f}%, Success={rate:.1f}% (n={len(ok)})")
            else:
                log.info(f"   {day}-day return: n=0 (insufficient data)")

    print_summary(5)
    print_summary(10)
    print_summary(20)

    return out_df

# -------------------- メイン --------------------

def run_pipeline(start: str, end: str, out_path: str, max_pages: int, debug: bool, jpx_master_path: Optional[str], strict: bool):
    start_date = datetime.strptime(start, "%Y-%m-%d").date()
    end_date = datetime.strptime(end, "%Y-%m-%d").date()

    log.info(f"🚀 Starting TDnet pipeline: {start_date} to {end_date}")
    log.info(f"   Output: {out_path}")
    log.info(f"   Debug mode: {debug}")
    log.info(f"   Strict revision: {strict}")

    log.info("\n📡 Step 1: Collecting TDnet events...")
    events = crawl_tdnet_range(start_date, end_date, max_pages=max_pages, debug=debug, strict=strict)
    total_candidates = len(events)

    if not events:
        pd.DataFrame().to_csv(out_path, index=False, encoding="utf-8-sig")
        log.info("△ No events. Empty CSV created.")
        return

    rev_events = analyze_pdfs_and_filter(events, strict=strict)
    confirmed = len(rev_events)
    log.info(f"📊 Filter stats: candidates={total_candidates} -> confirmed_revisions={confirmed}")

    if not rev_events:
        pd.DataFrame().to_csv(out_path, index=False, encoding="utf-8-sig")
        log.info("△ No confirmed revisions. Empty CSV created.")
        return

    jpx_master = load_jpx_master(jpx_master_path)
    if jpx_master is None and jpx_master_path:
        log.info("⚠️ JPX master not loaded; continuing without master filter")
    log.info("\n💰 Step 3: Computing stock returns...")
    df = compute_returns(rev_events, jpx_master=jpx_master)

    if not df.empty:
        n_price = df[[f"ret_{d}_pct" for d in [5,10,20] if f"ret_{d}_pct" in df.columns]].notna().any(axis=1).sum()
        log.info(f"  📊 Events with any return data: {int(n_price)} / {len(df)}")

    log.info("\n💾 Step 4: Saving results...")
    df.to_csv(out_path, index=False, encoding="utf-8-sig")
    log.info(f"✅ Results saved to: {out_path}")
    log.info("\n🎉 Pipeline completed successfully!")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="TDnet 上方修正（通期） latest 改 v6.3")
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--max-pages", type=int, default=60)
    ap.add_argument("--debug", action="store_true")
    ap.add_argument("--jpx-master", default=None, help="4桁コードのCSV（1列）")
    ap.add_argument("--strict-revision", action="store_true", help="差異/配当/REITを除外し、修正×業績予想×通期に限定")
    args = ap.parse_args()

    try:
        run_pipeline(
            args.start,
            args.end,
            args.out,
            max_pages=args.max_pages,
            debug=args.debug,
            jpx_master_path=args.jpx_master,
            strict=args.strict_revision,
        )
    except Exception as e:
        log.exception(f"Unhandled error: {e}")
        raise
