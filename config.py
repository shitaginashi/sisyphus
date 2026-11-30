from __future__ import annotations

from dataclasses import dataclass, field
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

P0_PRIORITY_ORDER: tuple[str, ...] = ("mastodon", "bsky", "rss")
PROVISIONED_INACTIVE_SURFACES: tuple[str, ...] = ("meta", "reddit")

# Release scope: XYZ only (ID orthogonal/deferred for this release).
RELEASE_AXES: tuple[str, ...] = ("X", "Y", "Z")
DURABLE_Z_PLATFORMS: tuple[str, ...] = ("ComfyUI", "Resolve", "GIMP", "Blender")

Y_DAMPENING_POLICY: dict[str, Any] = {
    "mode": "dampen_or_drop_on_distortion",  # tangential confirmation; dampen or drop when distorting
    "standalone_weight": 0.25,
    "corroboration_boost": 0.15,
    "min_observation_intervals_before_prune": 30,
}


@dataclass(frozen=True)
class SourceConfig:
    source_id: str
    platform: str
    endpoint: str
    active: bool = False
    rate_limit_rpm: int = 30
    backoff_seconds: float = 2.0
    extra: dict[str, Any] = field(default_factory=dict)


DEFAULT_SOURCES: tuple[SourceConfig, ...] = (
    SourceConfig(
        source_id="mastodon_p0",
        platform="mastodon",
        endpoint="https://mastodon.social/api/v1/timelines/tag/{query}",
        active=True,
        rate_limit_rpm=30,
    ),
    SourceConfig(
        source_id="bsky_p0",
        platform="bsky",
        endpoint="https://public.api.bsky.app/xrpc/app.bsky.feed.searchPosts",
        active=True,
        rate_limit_rpm=30,
    ),
    SourceConfig(
        source_id="rss_p0",
        platform="rss",
        endpoint="",
        active=True,
        rate_limit_rpm=60,
    ),
    SourceConfig(
        source_id="meta_provisioned",
        platform="meta",
        endpoint="",
        active=False,
        rate_limit_rpm=10,
    ),
    SourceConfig(
        source_id="reddit_provisioned",
        platform="reddit",
        endpoint="",
        active=False,
        rate_limit_rpm=15,
    ),
)

DEFAULT_DURABLE_SEEDS: tuple[dict[str, Any], ...] = (
    # X: High-signal mythos anchors (paleface retired; no biblical motifs)
    {
        "seed_id": "seed_x_cthulhu",
        "axis": "X",
        "lane": "mythos_core",
        "query_term": "cthulhu",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    {
        "seed_id": "seed_x_hastur",
        "axis": "X",
        "lane": "mythos_core",
        "query_term": "hastur",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    {
        "seed_id": "seed_x_carcosa",
        "axis": "X",
        "lane": "mythos_core",
        "query_term": "carcosa",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    {
        "seed_id": "seed_x_yuggoth",
        "axis": "X",
        "lane": "mythos_core",
        "query_term": "yuggoth",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    # X: Buzzworthy dread, subconscious/primal fear, and ruins/archeology/exhibits
    {
        "seed_id": "seed_x_existential_dread",
        "axis": "X",
        "lane": "dread_subconscious",
        "query_term": "existential dread",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    {
        "seed_id": "seed_x_primal_fear",
        "axis": "X",
        "lane": "dread_subconscious",
        "query_term": "primal fear",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    {
        "seed_id": "seed_x_subconscious",
        "axis": "X",
        "lane": "dread_subconscious",
        "query_term": "subconscious",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    {
        "seed_id": "seed_x_ruins_archeology",
        "axis": "X",
        "lane": "ruins_archeology",
        "query_term": "ruins archeology",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    # Y: Wide-net atmospheric & perceptual currents (dampened/stripped when distorting)
    {
        "seed_id": "seed_y_gothic_occult",
        "axis": "Y",
        "lane": "gothic_occult_witchcraft",
        "query_term": "gothic occult witchcraft",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    {
        "seed_id": "seed_y_aesthetic_form",
        "axis": "Y",
        "lane": "surreal_manga_romantic_neoclassical",
        "query_term": "surrealist dark romantic neoclassical",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    {
        "seed_id": "seed_y_oneiric_drift",
        "axis": "Y",
        "lane": "oneiric_psychedelic_hallucination",
        "query_term": "dream hallucination psychedelic",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    # Z: AI-qualified persistent platforms & durable capability/paradigm primitives
    {
        "seed_id": "seed_z_comfyui",
        "axis": "Z",
        "lane": "durable_platform",
        "query_term": "ComfyUI",
        "y_dampen": True,
        "z_anchor": "ComfyUI",
        "active": True,
    },
    {
        "seed_id": "seed_z_resolve_ai",
        "axis": "Z",
        "lane": "durable_platform_ai",
        "query_term": "DaVinci Resolve AI",
        "y_dampen": True,
        "z_anchor": "Resolve",
        "active": True,
    },
    {
        "seed_id": "seed_z_blender_ai",
        "axis": "Z",
        "lane": "durable_platform_ai",
        "query_term": "Blender AI",
        "y_dampen": True,
        "z_anchor": "Blender",
        "active": True,
    },
    {
        "seed_id": "seed_z_gimp_ai",
        "axis": "Z",
        "lane": "durable_platform_ai",
        "query_term": "GIMP AI",
        "y_dampen": True,
        "z_anchor": "GIMP",
        "active": True,
    },
    {
        "seed_id": "seed_z_motion_lora",
        "axis": "Z",
        "lane": "capability_class",
        "query_term": "camera motion LoRA",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
    {
        "seed_id": "seed_z_lwm",
        "axis": "Z",
        "lane": "emerging_paradigm",
        "query_term": "large world model",
        "y_dampen": True,
        "z_anchor": None,
        "active": True,
    },
)


def load_credentials(creds_path: Path = API_CREDENTIALS_PATH) -> dict[str, Any]:
    """Load credentials from /home/kuro/data/api_credentials.yml without logging secrets."""
    if not creds_path.is_file():
        return {}
    loaded = yaml.safe_load(creds_path.read_text(encoding="utf-8"))
    return loaded if isinstance(loaded, dict) else {}