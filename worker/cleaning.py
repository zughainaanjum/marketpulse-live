# Cleaning rules used by the worker.
# raw file -> validate (pydantic) -> clean text -> convert units -> remove duplicates -> add new fields
# clean_batch() returns (table name, clean rows, number of rejected rows)

import csv
import hashlib
import html
import json
import re
from datetime import datetime, timezone
from typing import Optional

from pydantic import BaseModel, field_validator

# we only keep news about these 5 topics, everything else is dropped.
# first match wins, so order matters
TOPIC_WORDS = {
    "gold": ["gold", "bullion", "precious metal"],
    "inflation": ["inflation", "consumer price", "cpi", "price index", "cost of living"],
    "crypto": ["crypto", "bitcoin", "btc", "ethereum", "blockchain", "stablecoin", "solana",
               "binance", "coinbase"],
    "tech": ["tech", "ai", "artificial intelligence", "chip", "semiconductor", "nvidia", "apple",
             "microsoft", "google", "meta", "amazon", "openai", "software", "smartphone", "cloud"],
    "economy": ["economy", "economic", "gdp", "interest rate", "central bank", "fed", "recession",
                "unemployment", "jobs", "trade", "tariff", "imf", "budget", "tax", "stocks",
                "wall street", "markets", "bond", "oil", "dollar"],
}

OUNCE_GRAMS = 31.1035  # 1 troy ounce
TOLA_GRAMS = 11.6638   # 1 tola

ASSET_NAMES = {"bitcoin": "Bitcoin", "ethereum": "Ethereum", "solana": "Solana", "pax-gold": "Gold"}


def find_topic(text):
    text = text.lower()
    for topic, words in TOPIC_WORDS.items():
        for word in words:
            # \b = whole word, so "ai" does not match "said"
            if re.search(r"\b" + re.escape(word) + r"s?\b", text):
                return topic
    return None


def move_level(change):
    if change is None:
        return "unknown"
    if abs(change) < 2:
        return "calm"
    if abs(change) < 5:
        return "moving"
    return "big move"


def clean_text(text):
    # &amp; -> &, and remove extra spaces / new lines
    if text is None:
        return None
    text = html.unescape(str(text))
    text = re.sub(r"\s+", " ", text).strip()
    return text or None


def unix_to_date(seconds):
    return datetime.fromtimestamp(int(seconds), tz=timezone.utc)


# ---------- pydantic models (a row that breaks a rule is rejected) ----------

class News(BaseModel):
    article_id: str
    headline: str
    summary: Optional[str] = None
    publisher: Optional[str] = None
    url: Optional[str] = None
    published_at: datetime

    @field_validator("headline")
    def check_headline(cls, v):
        if len(v) < 10:
            raise ValueError("headline too short")
        return v

    @field_validator("url")
    def check_url(cls, v):
        if v and not v.startswith("http"):
            raise ValueError("bad url")
        return v


class Price(BaseModel):
    asset: str
    price_usd: float
    change_24h: Optional[float] = None
    price_time: datetime

    @field_validator("price_usd")
    def check_price(cls, v):
        if v <= 0:
            raise ValueError("price must be more than 0")
        return round(v, 2)


class Inflation(BaseModel):
    country: str
    year: int
    inflation_pct: float

    @field_validator("inflation_pct")
    def check_pct(cls, v):
        if v < -50 or v > 1000:
            raise ValueError("inflation out of range")
        return round(v, 2)


# ---------- read each source into a list of dicts ----------

def read_news_json(path):
    with open(path, encoding="utf-8") as f:
        articles = json.load(f)
    rows = []
    for a in articles:
        rows.append({
            "article_id": str(a.get("id") or ""),
            "headline": clean_text(a.get("headline")),
            "summary": clean_text(a.get("summary")),
            "publisher": clean_text(a.get("source")),
            "url": a.get("url"),
            "published_at": unix_to_date(a["datetime"]) if a.get("datetime") else None,
        })
    return rows


def read_news_csv(path):
    rows = []
    with open(path, encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if "headline" not in (reader.fieldnames or []):
            raise ValueError("csv has no headline column")
        for line in reader:
            headline = clean_text(line.get("headline"))
            # csv has no id, so make one from the headline
            article_id = hashlib.sha1((headline or "").lower().encode()).hexdigest()[:16]
            rows.append({
                "article_id": article_id,
                "headline": headline,
                "summary": clean_text(line.get("summary")),
                "publisher": clean_text(line.get("publisher")),
                "url": (line.get("url") or "").strip() or None,
                "published_at": line.get("published_at"),
            })
    return rows


def read_prices(path):
    # {"bitcoin": {"usd": 91000, "usd_24h_change": -1.2, "last_updated_at": 1763370000}, ...}
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    rows = []
    for coin, values in data.items():
        rows.append({
            "asset": ASSET_NAMES.get(coin, coin),
            "price_usd": values.get("usd"),
            "change_24h": values.get("usd_24h_change"),
            "price_time": unix_to_date(values.get("last_updated_at") or 0),
        })
    return rows


def read_inflation(path):
    # world bank gives [page info, [rows]]
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    rows = []
    for item in data[1] or []:
        if item["value"] is None:  # no number for this year yet
            continue
        rows.append({"country": item["country"]["value"], "year": item["date"],
                     "inflation_pct": item["value"]})
    return rows


# ---------- main function ----------

def clean_batch(source, path):
    clean = []
    rejected = 0

    if source == "news" or source == "csv":
        if source == "news":
            raw_rows = read_news_json(path)
        else:
            raw_rows = read_news_csv(path)
        seen = set()
        for raw in raw_rows:
            try:
                row = News(**raw).model_dump()
            except Exception:
                rejected += 1
                continue
            # remove duplicates (same id or same headline)
            if row["article_id"] in seen or row["headline"].lower() in seen:
                continue
            seen.add(row["article_id"])
            seen.add(row["headline"].lower())

            row["topic"] = find_topic(row["headline"] + " " + (row["summary"] or ""))
            if row["topic"] is None:  # not one of our topics
                rejected += 1
                continue
            clean.append(row)
        return "news", clean, rejected

    if source == "prices":
        for raw in read_prices(path):
            try:
                row = Price(**raw).model_dump()
            except Exception:
                rejected += 1
                continue
            if row["change_24h"] is not None:
                row["change_24h"] = round(row["change_24h"], 2)
            row["move_level"] = move_level(row["change_24h"])
            clean.append(row)

            # unit conversion: gold price per ounce -> per tola
            if row["asset"] == "Gold":
                tola = dict(row)
                tola["asset"] = "Gold (1 tola)"
                tola["price_usd"] = round(row["price_usd"] / OUNCE_GRAMS * TOLA_GRAMS, 2)
                clean.append(tola)
        return "prices", clean, rejected

    if source == "inflation":
        for raw in read_inflation(path):
            try:
                clean.append(Inflation(**raw).model_dump())
            except Exception:
                rejected += 1
        return "inflation", clean, rejected

    raise ValueError("unknown source: " + source)
