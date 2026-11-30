from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any
import yaml

DATA_ROOT = Path("/home/kuro/data")
API_CREDENTIALS_PATH = DATA_ROOT / "api_credentials.yml"
HARVESTER_DB_PATH = DATA_ROOT / "harvester.db"
TAXONOMY_DB_PATH = DATA_ROOT / "taxonomy.db"
FEED_JSONL_PATH = DATA_ROOT / "sisyphus_feed.jsonl"
DEPOT_DIR = DATA_ROOT / "depot"
SIDECARS_DIR = DATA_ROOT / "sidecars"
LOGS_DIR = DATA_ROOT / "logs"
WORK_DIR = DATA_ROOT / "work"


@dataclass(frozen=True)
class AliasSSoT:
    # Canonical surface aliases in code/DB/JSON: "BS" and "MA"
    to_alias: dict[str, str]
    # Maps alias ("BS", "MA") -> upstream protocol key ("bsky", "mastodon")
    alias_to_proto: dict[str, str]
    db_path_aliases: dict[str, Path]
    table_aliases: dict[str, str]
    fs_aliases: dict[str, Path]
    stage_prefixes: dict[str, str]


DEFAULT_ALIAS_SSOT = AliasSSoT(
    to_alias={
        "bs": "BS",
        "bsky": "BS",
        "bluesky": "BS",
        "ma": "MA",
        "mastodon": "MA",
        "masto": "MA",
        "rss": "RSS",
        "meta": "META",
        "reddit": "RD",
        "rd": "RD",
    },
    alias_to_proto={
        "BS": "bsky",
        "MA": "mastodon",
        "RSS": "rss",
        "META": "meta",
        "RD": "reddit",
    },
    db_path_aliases={
        "harv_db": HARVESTER_DB_PATH,
        "tax_db": TAXONOMY_DB_PATH,
    },
    table_aliases={
        "seeds": "t_seed",
        "sources": "t_src",
        "targets": "t_tgt",
        "observations": "t_obs",
    },
    fs_aliases={
        "data_root": DATA_ROOT,
        "creds_file": API_CREDENTIALS_PATH,
        "depot_dir": DEPOT_DIR,
        "sidecars_dir": SIDECARS_DIR,
        "logs_dir": LOGS_DIR,
        "work_dir": WORK_DIR,
        "feed_file": FEED_JSONL_PATH,
        "ledger_file": DEPOT_DIR / "ledger.yml",
    },
    stage_prefixes={
        "precursor": "1",
        "edit": "2",
        "bank": "3",
    },
)


def load_alias_ssot(ssot_path: Path | None = None) -> AliasSSoT:
    candidates: list[Path] = []
    if ssot_path is not None:
        candidates.append(Path(ssot_path))
    candidates.extend([SIDECARS_DIR / "branding.yml", DATA_ROOT / "branding.yml"])

    registry: dict[str, Any] = {}
    for path in candidates:
        if path.is_file():
            data = yaml.safe_load(path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("alias_registry"), dict):
                registry = data["alias_registry"]
                break

    if not registry:
        return DEFAULT_ALIAS_SSOT

    to_alias = dict(DEFAULT_ALIAS_SSOT.to_alias)
    alias_to_proto = dict(DEFAULT_ALIAS_SSOT.alias_to_proto)

    surfaces = registry.get("surfaces")
    if isinstance(surfaces, dict):
        for key, spec in surfaces.items():
            if not isinstance(spec, dict):
                continue
            alias_code = str(spec.get("code") or key).strip().upper()
            proto = str(spec.get("target") or key).strip().lower()
            if alias_code:
                to_alias[alias_code.lower()] = alias_code
                to_alias[str(key).strip().lower()] = alias_code
                if proto:
                    to_alias[proto] = alias_code
                    alias_to_proto[alias_code] = proto

    table_aliases = dict(DEFAULT_ALIAS_SSOT.table_aliases)
    db_cfg = registry.get("db")
    if isinstance(db_cfg, dict) and isinstance(db_cfg.get("tables"), dict):
        for logical, alias_name in db_cfg["tables"].items():
            if logical and alias_name:
                table_aliases[str(logical)] = str(alias_name)

    fs_aliases = dict(DEFAULT_ALIAS_SSOT.fs_aliases)
    fs_cfg = registry.get("fs")
    if isinstance(fs_cfg, dict):
        root = Path(str(fs_cfg.get("data_root") or DATA_ROOT))
        fs_aliases["data_root"] = root
        for key, rel_or_abs in fs_cfg.items():
            if key == "data_root" or not rel_or_abs:
                continue
            p = Path(str(rel_or_abs))
            fs_aliases[str(key)] = p if p.is_absolute() else (root / p)

    stage_prefixes = dict(DEFAULT_ALIAS_SSOT.stage_prefixes)
    stages_cfg = registry.get("stages")
    if isinstance(stages_cfg, dict):
        for k, v in stages_cfg.items():
            if k and v is not None:
                stage_prefixes[str(k)] = str(v)

    return AliasSSoT(
        to_alias=to_alias,
        alias_to_proto=alias_to_proto,
        db_path_aliases=DEFAULT_ALIAS_SSOT.db_path_aliases,
        table_aliases=table_aliases,
        fs_aliases=fs_aliases,
        stage_prefixes=stage_prefixes,
    )


def surf_alias(raw_surface: str, ssot: AliasSSoT = DEFAULT_ALIAS_SSOT) -> str:
    norm = (raw_surface or "").strip().lower()
    if norm in ssot.to_alias:
        return ssot.to_alias[norm]
    raise ValueError(f"Unknown surface alias: {raw_surface!r}")


def proto_for_alias(alias_code: str, ssot: AliasSSoT = DEFAULT_ALIAS_SSOT) -> str:
    code = (alias_code or "").strip().upper()
    if code in ssot.alias_to_proto:
        return ssot.alias_to_proto[code]
    raise ValueError(f"Unmapped surface alias code: {alias_code!r}")