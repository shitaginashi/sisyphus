from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sqlite3
import time
from typing import Any
from urllib.parse import quote
import requests
import yaml

from config import (
    DEFAULT_DURABLE_SEEDS,
    DEFAULT_SOURCES,
    FEED_JSONL_PATH,
    HARVESTER_DB_PATH,
    Y_DAMPENING_POLICY,
    SourceConfig,
    load_credentials,
)

DEFAULT_HEADERS = {
    "User-Agent": "sisyphus-harvester/0.2 (kuro; longitudinal-ingest)",
    "Accept": "application/json",
}

DEFAULT_BS_PUBLIC_SEARCH = "https://public.api.bsky.app/xrpc/app.bsky.feed.searchPosts"
DEFAULT_BS_PDS = "https://bsky.social"

_PLATFORM_TO_CANONICAL: dict[str, str] = {
    "bs": "bsky",
    "bsky": "bsky",
    "bluesky": "bsky",
    "ma": "mastodon",
    "mastodon": "mastodon",
    "masto": "mastodon",
    "rss": "rss",
    "meta": "meta",
    "rd": "reddit",
    "reddit": "reddit",
}

_CANONICAL_TO_SURF: dict[str, str] = {
    "bsky": "BS",
    "mastodon": "MA",
    "rss": "RSS",
    "meta": "META",
    "reddit": "RD",
}

HARVESTER_DDL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS sources (
    source_id TEXT PRIMARY KEY,
    platform TEXT NOT NULL CHECK (platform IN ('mastodon', 'bsky', 'rss', 'meta', 'reddit')),
    endpoint TEXT NOT NULL DEFAULT '',
    rate_limit_rpm INTEGER NOT NULL DEFAULT 30,
    backoff_seconds REAL NOT NULL DEFAULT 2.0,
    active INTEGER NOT NULL DEFAULT 0 CHECK (active IN (0, 1)),
    last_polled_at TEXT,
    last_status TEXT NOT NULL DEFAULT 'UNPOLLED'
);

CREATE TABLE IF NOT EXISTS seeds (
    seed_id TEXT PRIMARY KEY,
    axis TEXT NOT NULL CHECK (axis IN ('X', 'Y', 'Z')),
    lane TEXT NOT NULL,
    query_term TEXT NOT NULL,
    z_anchor TEXT,
    y_dampen INTEGER NOT NULL DEFAULT 1 CHECK (y_dampen IN (0, 1)),
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS targets (
    target_id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL REFERENCES sources(source_id),
    seed_id TEXT NOT NULL REFERENCES seeds(seed_id),
    external_native_id TEXT NOT NULL,
    author_handle TEXT NOT NULL DEFAULT '',
    url TEXT NOT NULL DEFAULT '',
    text_excerpt TEXT NOT NULL DEFAULT '',
    raw_payload_json TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    UNIQUE(source_id, external_native_id)
);

CREATE TABLE IF NOT EXISTS observations (
    obs_id INTEGER PRIMARY KEY AUTOINCREMENT,
    target_id INTEGER NOT NULL REFERENCES targets(target_id),
    seed_id TEXT NOT NULL REFERENCES seeds(seed_id),
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'SCORED', 'REJECTED', 'DAMPENED')),
    score REAL NOT NULL DEFAULT 0.0,
    y_raw REAL,
    y_dampened REAL,
    notes TEXT NOT NULL DEFAULT '',
    observed_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_targets_seed_seen
    ON targets (seed_id, first_seen_at);

CREATE INDEX IF NOT EXISTS idx_obs_status_observed
    ON observations (status, observed_at, obs_id);

CREATE INDEX IF NOT EXISTS idx_obs_target_id
    ON observations (target_id, obs_id);
"""


def _platform_name(src: SourceConfig) -> str:
    raw = str(getattr(src, "platform", None) or getattr(src, "surf", "") or "").strip().lower()
    return _PLATFORM_TO_CANONICAL.get(raw, raw)


def _surf_code(src: SourceConfig) -> str:
    plat = _platform_name(src)
    return _CANONICAL_TO_SURF.get(plat, plat.upper())


def _clean_text_excerpt(raw_text: str, limit: int = 280) -> str:
    no_tags = re.sub(r"<[^>]+>", " ", raw_text or "")
    collapsed = re.sub(r"\s+", " ", no_tags).strip()
    return collapsed[:limit]


def _clean_secret(val: Any) -> str:
    s = str(val or "").strip()
    if not s or s == "???" or s.startswith("<"):
        return ""
    return s


def _ma_creds(creds: dict[str, Any]) -> tuple[str, str]:
    if not isinstance(creds, dict):
        return "", ""
    block = creds.get("MA") if isinstance(creds.get("MA"), dict) else {}
    base_url = _clean_secret(block.get("base_url") or creds.get("MASTODON_API_BASE_URL")).rstrip("/")
    token = _clean_secret(block.get("access_token") or creds.get("MASTODON_ACCESS_TOKEN"))
    return base_url, token


def _bs_creds(creds: dict[str, Any]) -> tuple[str, str, str, str]:
    if not isinstance(creds, dict):
        return "", "", DEFAULT_BS_PUBLIC_SEARCH, DEFAULT_BS_PDS
    block = creds.get("BS") if isinstance(creds.get("BS"), dict) else {}
    handle = _clean_secret(block.get("handle") or creds.get("BLUESKY_HANDLE"))
    app_pw = _clean_secret(block.get("app_password") or creds.get("BLUESKY_APP_PASSWORD"))
    pub_url = (
        _clean_secret(block.get("public_search_url") or creds.get("BLUESKY_PUBLIC_SEARCH_URL"))
        or DEFAULT_BS_PUBLIC_SEARCH
    )
    pds_url = (
        _clean_secret(block.get("pds_url") or creds.get("BLUESKY_PDS_URL"))
        or DEFAULT_BS_PDS
    ).rstrip("/")
    return handle, app_pw, pub_url, pds_url


def _rss_feeds(creds: dict[str, Any]) -> list[str]:
    if not isinstance(creds, dict):
        return []
    direct = creds.get("RSS_FEEDS") or creds.get("rss_feeds")
    if isinstance(direct, list):
        return [str(u).strip() for u in direct if str(u).strip()]
    for key in ("RSS", "rss"):
        block = creds.get(key)
        if isinstance(block, dict) and isinstance(block.get("feeds"), list):
            return [str(u).strip() for u in block["feeds"] if str(u).strip()]
    return []


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def init_db(db_path: Path = HARVESTER_DB_PATH) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists() and db_path.stat().st_size > 0:
        header = db_path.read_bytes()[:16]
        if header != b"SQLite format 3\x00":
            raise RuntimeError(
                f"Existing file at {db_path} is not a SQLite database (header={header!r}). "
                "Move or remove it before initializing harvester.db."
            )

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.executescript(HARVESTER_DDL)

    now = utc_now_iso()
    for src in DEFAULT_SOURCES:
        plat = _platform_name(src)
        active_int = 1 if src.active else 0
        status = "READY" if active_int else "INACTIVE_PROVISIONED"
        conn.execute(
            """
            INSERT INTO sources (
                source_id, platform, endpoint, rate_limit_rpm, backoff_seconds, active, last_status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_id) DO NOTHING
            """,
            (
                src.source_id,
                plat,
                src.endpoint,
                src.rate_limit_rpm,
                src.backoff_seconds,
                active_int,
                status,
            ),
        )

    for seed in DEFAULT_DURABLE_SEEDS:
        conn.execute(
            """
            INSERT INTO seeds (
                seed_id, axis, lane, query_term, z_anchor, y_dampen, active, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(seed_id) DO NOTHING
            """,
            (
                seed["seed_id"],
                seed["axis"],
                seed["lane"],
                seed["query_term"],
                seed.get("z_anchor"),
                1 if seed.get("y_dampen", True) else 0,
                1 if seed.get("active", True) else 0,
                now,
            ),
        )

    conn.commit()
    return conn


def _backoff_seconds(resp: requests.Response | None, base_seconds: float) -> float:
    if resp is not None:
        retry_after = resp.headers.get("Retry-After")
        if retry_after:
            try:
                return max(base_seconds, float(retry_after))
            except ValueError:
                pass
    return base_seconds


def preflight_check(src: SourceConfig, creds: dict[str, Any]) -> tuple[bool, str]:
    if not src.active:
        return False, "INACTIVE_PROVISIONED"

    surf = _surf_code(src)

    if surf == "MA":
        _, token = _ma_creds(creds)
        if not (src.endpoint or "").strip():
            return False, "NO_ENDPOINT"
        if not token:
            return False, "MISSING_MA_TOKEN"
        return True, "OK"

    if surf == "BS":
        if not (src.endpoint or "").strip():
            return False, "NO_ENDPOINT"
        return True, "OK"

    if surf == "RSS":
        if not _rss_feeds(creds):
            return False, "NO_RSS_FEEDS"
        return True, "OK"

    return False, f"UNSUPPORTED_SURF_{surf}"


def _bs_create_session(
    pds_url: str,
    handle: str,
    app_password: str,
    timeout: float = 15.0,
) -> dict[str, str]:
    resp = requests.post(
        f"{pds_url}/xrpc/com.atproto.server.createSession",
        json={"identifier": handle, "password": app_password},
        headers=DEFAULT_HEADERS,
        timeout=timeout,
    )
    resp.raise_for_status()
    payload = resp.json() or {}
    return {
        "accessJwt": str(payload.get("accessJwt") or ""),
        "pdsEndpoint": str(
            (((payload.get("didDoc") or {}).get("service") or [{}])[0].get("serviceEndpoint"))
            or pds_url
        ).rstrip("/"),
    }


def fetch_items(
    src: SourceConfig,
    seed: dict[str, Any],
    creds: dict[str, Any],
    timeout: float = 15.0,
) -> list[dict[str, Any]]:
    query = str(seed["query_term"]).strip()
    if not query:
        return []
    surf = _surf_code(src)
    items: list[dict[str, Any]] = []

    if surf == "MA":
        # Mastodon tag timelines only accept a single hashtag token without spaces.
        if " " in query:
            return []
        base_url, token = _ma_creds(creds)
        root = base_url or "https://mastodon.social"
        if "{query}" in src.endpoint:
            rel_path = src.endpoint.split("/api/v1/", 1)[-1].format(query=quote(query))
            url = f"{root}/api/v1/{rel_path}"
        else:
            url = f"{root}/api/v1/timelines/tag/{quote(query)}"
        headers = {**DEFAULT_HEADERS, "Authorization": f"Bearer {token}"}
        resp = requests.get(url, headers=headers, params={"limit": 10}, timeout=timeout)
        if resp.status_code == 429:
            time.sleep(_backoff_seconds(resp, src.backoff_seconds))
            resp.raise_for_status()
        resp.raise_for_status()
        for entry in resp.json() or []:
            eng = float(
                (entry.get("favourites_count") or 0)
                + (entry.get("reblogs_count") or 0)
                + (entry.get("replies_count") or 0)
            )
            items.append(
                {
                    "external_native_id": str(entry.get("id", "")),
                    "author_handle": str(((entry.get("account") or {}).get("acct")) or ""),
                    "url": str(entry.get("url") or ""),
                    "text": str(entry.get("content") or ""),
                    "engagement_raw": eng,
                    "raw": entry,
                }
            )

    elif surf == "BS":
        handle, app_pw, pub_url, pds_url = _bs_creds(creds)
        posts: list[dict[str, Any]] = []
        used_auth = False

        if handle and app_pw:
            try:
                sess = _bs_create_session(pds_url, handle, app_pw, timeout=timeout)
                if sess["accessJwt"]:
                    auth_headers = {
                        **DEFAULT_HEADERS,
                        "Authorization": f"Bearer {sess['accessJwt']}",
                    }
                    resp = requests.get(
                        "https://api.bsky.app/xrpc/app.bsky.feed.searchPosts",
                        params={"q": query, "limit": 10},
                        headers=auth_headers,
                        timeout=timeout,
                    )
                    if resp.status_code == 429:
                        time.sleep(_backoff_seconds(resp, src.backoff_seconds))
                        resp.raise_for_status()
                    resp.raise_for_status()
                    posts = (resp.json() or {}).get("posts", []) or []
                    used_auth = True
            except requests.RequestException as exc:
                print(f"[WARN] {src.source_id} auth fallback ({exc}); trying public search.")
                used_auth = False

        if not used_auth:
            target_url = pub_url or src.endpoint
            resp = requests.get(
                target_url,
                params={"q": query, "limit": 10},
                headers=DEFAULT_HEADERS,
                timeout=timeout,
            )
            if resp.status_code == 429:
                time.sleep(_backoff_seconds(resp, src.backoff_seconds))
                resp.raise_for_status()
            resp.raise_for_status()
            posts = (resp.json() or {}).get("posts", []) or []

        for post in posts:
            rec = post.get("record") or {}
            auth = post.get("author") or {}
            uri = str(post.get("uri") or "")
            eng = float(
                (post.get("likeCount") or 0)
                + (post.get("repostCount") or 0)
                + (post.get("replyCount") or 0)
            )
            items.append(
                {
                    "external_native_id": str(post.get("cid") or uri),
                    "author_handle": str(auth.get("handle") or ""),
                    "url": uri,
                    "text": str(rec.get("text") or ""),
                    "engagement_raw": eng,
                    "raw": post,
                }
            )

    elif surf == "RSS":
        import feedparser

        feeds = _rss_feeds(creds)
        q_lower = query.lower()
        for feed_url in feeds:
            parsed = feedparser.parse(feed_url)
            for idx, entry in enumerate(getattr(parsed, "entries", []) or []):
                title = str(getattr(entry, "title", "") or "")
                summary = str(getattr(entry, "summary", "") or "")
                combined = f"{title} {summary}".strip()
                if q_lower not in combined.lower():
                    continue
                ext_id = str(
                    getattr(entry, "id", "")
                    or getattr(entry, "link", "")
                    or f"{feed_url}#{idx}"
                )
                items.append(
                    {
                        "external_native_id": ext_id,
                        "author_handle": str(getattr(entry, "author", "") or feed_url),
                        "url": str(getattr(entry, "link", "") or feed_url),
                        "text": combined,
                        "engagement_raw": 0.0,
                        "raw": {
                            "title": title,
                            "summary": summary,
                            "link": getattr(entry, "link", ""),
                        },
                    }
                )

    return [it for it in items if it.get("external_native_id")]


def _compute_y_fields(seed: dict[str, Any], engagement_raw: float) -> tuple[float | None, float | None]:
    if str(seed.get("axis") or "").upper() != "Y":
        return None, None
    y_raw = float(engagement_raw)
    if int(seed.get("y_dampen", 1)) == 1:
        weight = float(Y_DAMPENING_POLICY.get("standalone_weight", 0.25))
        return y_raw, round(y_raw * weight, 6)
    return y_raw, y_raw


def record_harvest_point(
    conn: sqlite3.Connection,
    *,
    source_id: str,
    seed: dict[str, Any],
    external_native_id: str,
    author_handle: str,
    url: str,
    text_excerpt: str,
    engagement_raw: float,
    raw_payload: dict[str, Any],
    observed_at: str | None = None,
) -> tuple[int, bool]:
    now = observed_at or utc_now_iso()
    seed_id = str(seed["seed_id"])
    raw_json = json.dumps(raw_payload, ensure_ascii=False)

    existing = conn.execute(
        "SELECT target_id FROM targets WHERE source_id = ? AND external_native_id = ?",
        (source_id, external_native_id),
    ).fetchone()
    is_new_target = existing is None

    conn.execute(
        """
        INSERT INTO targets (
            source_id, seed_id, external_native_id, author_handle, url, text_excerpt, raw_payload_json, first_seen_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(source_id, external_native_id) DO NOTHING
        """,
        (source_id, seed_id, external_native_id, author_handle, url, text_excerpt, raw_json, now),
    )

    row = conn.execute(
        "SELECT target_id FROM targets WHERE source_id = ? AND external_native_id = ?",
        (source_id, external_native_id),
    ).fetchone()
    if row is None:
        raise RuntimeError(f"Failed to resolve target for {source_id}:{external_native_id}")

    target_id = int(row["target_id"])

    prev = conn.execute(
        "SELECT score FROM observations WHERE target_id = ? ORDER BY obs_id DESC LIMIT 1",
        (target_id,),
    ).fetchone()
    prev_score = float(prev["score"]) if prev is not None else engagement_raw
    delta = engagement_raw - prev_score
    y_raw, y_dampened = _compute_y_fields(seed, engagement_raw)

    conn.execute(
        """
        INSERT INTO observations (
            target_id, seed_id, status, score, y_raw, y_dampened, notes, observed_at
        )
        VALUES (?, ?, 'PENDING', ?, ?, ?, ?, ?)
        """,
        (
            target_id,
            seed_id,
            engagement_raw,
            y_raw,
            y_dampened,
            f"eng={engagement_raw};delta={delta};new_tgt={int(is_new_target)}",
            now,
        ),
    )
    return target_id, is_new_target


def write_feed_jsonl(feed_path: Path, rows: list[dict[str, Any]], *, append: bool = False) -> None:
    feed_path.parent.mkdir(parents=True, exist_ok=True)
    mode = "a" if append else "w"
    with feed_path.open(mode, encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def run_poll(
    db_path: Path = HARVESTER_DB_PATH,
    feed_path: Path = FEED_JSONL_PATH,
    dry_run: bool = False,
    emit_jsonl: bool = False,
    append_feed: bool = False,
) -> dict[str, int]:
    creds = load_credentials()
    conn = init_db(db_path)
    seeds = [
        dict(r)
        for r in conn.execute("SELECT * FROM seeds WHERE active = 1 ORDER BY seed_id").fetchall()
    ]

    p0_surf_order = ("MA", "BS", "RSS")
    ordered_sources = sorted(
        DEFAULT_SOURCES,
        key=lambda s: p0_surf_order.index(_surf_code(s))
        if _surf_code(s) in p0_surf_order
        else 999,
    )

    stats = {"checked": 0, "skipped": 0, "new_targets": 0, "observations_added": 0}
    staged_rows: list[dict[str, Any]] = []
    now_iso = utc_now_iso()

    try:
        for src in ordered_sources:
            surf = _surf_code(src)
            ok, reason = preflight_check(src, creds)
            if not ok:
                stats["skipped"] += 1
                if not dry_run:
                    conn.execute(
                        "UPDATE sources SET last_polled_at = ?, last_status = ? WHERE source_id = ?",
                        (now_iso, reason, src.source_id),
                    )
                    conn.commit()
                print(f"[SKIP] {src.source_id} ({surf}): {reason}")
                continue

            stats["checked"] += 1
            step_s = 60.0 / max(1, src.rate_limit_rpm)

            for seed in seeds:
                try:
                    fetched = fetch_items(src, seed, creds)
                except requests.RequestException as exc:
                    print(f"[WARN] {src.source_id} seed={seed['seed_id']}: {exc}")
                    time.sleep(step_s)
                    continue

                for item in fetched:
                    if dry_run:
                        stats["observations_added"] += 1
                        print(
                            f"[DRY-RUN] {surf} {src.source_id} <- {seed['seed_id']} : {item['external_native_id']}"
                        )
                        continue

                    _, is_new = record_harvest_point(
                        conn,
                        source_id=src.source_id,
                        seed=seed,
                        external_native_id=item["external_native_id"],
                        author_handle=item["author_handle"],
                        url=item["url"],
                        text_excerpt=_clean_text_excerpt(item["text"]),
                        engagement_raw=float(item.get("engagement_raw") or 0.0),
                        raw_payload=item["raw"],
                        observed_at=now_iso,
                    )
                    stats["observations_added"] += 1
                    if is_new:
                        stats["new_targets"] += 1

                    if emit_jsonl:
                        staged_rows.append(
                            {
                                "ts": now_iso,
                                "surf": surf,
                                "source_id": src.source_id,
                                "seed_id": seed["seed_id"],
                                "axis": seed["axis"],
                                "lane": seed["lane"],
                                "z_anchor": seed.get("z_anchor"),
                                "y_dampen": seed.get("y_dampen", 1),
                                "external_native_id": item["external_native_id"],
                                "url": item["url"],
                                "text": item["text"],
                            }
                        )

                time.sleep(step_s)

            if not dry_run:
                conn.execute(
                    "UPDATE sources SET last_polled_at = ?, last_status = 'OK' WHERE source_id = ?",
                    (now_iso, src.source_id),
                )
                conn.commit()

        if not dry_run and emit_jsonl:
            write_feed_jsonl(feed_path, staged_rows, append=append_feed)
    finally:
        conn.close()

    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Sisyphus P0 Harvester")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--emit-jsonl", action="store_true")
    parser.add_argument("--append", action="store_true")
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--interval-s", type=int, default=3600)
    args = parser.parse_args()

    while True:
        summary = run_poll(
            dry_run=args.dry_run,
            emit_jsonl=args.emit_jsonl,
            append_feed=args.append,
        )
        print(yaml.safe_dump({"sisyphus_summary": summary}, sort_keys=False).strip())
        if not args.loop:
            break
        time.sleep(max(1, args.interval_s))


if __name__ == "__main__":
    main()