#!/usr/bin/env python3
"""
High-throughput MQTT consumer with:
- threaded ingest/processing pipeline
- bounded queues/deques (memory stays bounded)
- pluggable decoders (Meshtastic first)
- geospatial filters (countries, center+radius, country+radius)
- live dual-column terminal UI
"""

from __future__ import annotations

import argparse
import base64
import json
import math
import os
import queue
import re
import select
import signal
import sys
import termios
import threading
import time
import tty
from collections import OrderedDict, deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import paho.mqtt.client as mqtt
from rich import box
from rich.console import Group
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

try:
    import reverse_geocoder as rg

    HAS_REVERSE_GEOCODER = True
except Exception:
    HAS_REVERSE_GEOCODER = False

try:
    from iso3166 import countries as iso_countries

    HAS_ISO3166 = True
except Exception:
    HAS_ISO3166 = False

try:
    import pycountry_convert as pycc

    HAS_PYCOUNTRY_CONVERT = True
except Exception:
    HAS_PYCOUNTRY_CONVERT = False

try:
    from cryptography.hazmat.backends import default_backend
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    HAS_CRYPTOGRAPHY = True
except Exception:
    HAS_CRYPTOGRAPHY = False

try:
    from meshtastic.protobuf import mesh_pb2, mqtt_pb2, portnums_pb2, telemetry_pb2

    HAS_MESHTASTIC_PROTO = True
except Exception:
    HAS_MESHTASTIC_PROTO = False


DEFAULT_BROKER = "mqtt.meshtastic.org"
DEFAULT_USERNAME = "meshdev"
DEFAULT_PASSWORD = "large4cats"
DEFAULT_SUBSCRIBE_TOPIC = ""
DEFAULT_FREQ_COLUMNS = "EU_868,EU_433"
DEFAULT_SETTINGS_DIR = ".config/mqttsniffer"

DEFAULT_BLOCKED_COUNTRIES = (
    "IR",
    "IQ",
    "AF",
    "PK",
    "TR",
    "AM",
    "AZ",
    "TM",
    "AE",
    "QA",
    "BH",
    "KW",
    "SA",
    "SY",
    "JO",
    "OM",
    "LB",
)

DEFAULT_MESHTASTIC_KEY_B64 = "1PG7OiApB1nwvP+rz05pAQ=="
DEFAULT_MESHTASTIC_KEY_ALIAS = "AQ=="
DEFAULT_MESHTASTIC_KEY_BYTES = base64.b64decode(DEFAULT_MESHTASTIC_KEY_B64.encode("ascii"))

COUNTRY_ALIASES = {
    "iran": "IR",
    "iraq": "IQ",
    "afghanistan": "AF",
    "pakistan": "PK",
    "turkey": "TR",
    "armenia": "AM",
    "azerbaijan": "AZ",
    "turkmenistan": "TM",
    "united arab emirates": "AE",
    "uae": "AE",
    "qatar": "QA",
    "bahrain": "BH",
    "kuwait": "KW",
    "saudi arabia": "SA",
    "syria": "SY",
    "jordan": "JO",
    "oman": "OM",
    "lebanon": "LB",
}

CONTINENT_LABEL_TO_CODE = {
    "africa": "AF",
    "asia": "AS",
    "europe": "EU",
    "north_america": "NA",
    "south_america": "SA",
    "oceania": "OC",
}

CONTINENT_CYCLE = ("EU", "AS", "AF", "NA", "SA", "OC")

# Fallback country centers (used when reverse_geocoder is unavailable)
STATIC_COUNTRY_CENTERS = {
    "IR": (32.0, 53.0),
    "IQ": (33.0, 44.0),
    "AF": (34.0, 66.0),
    "PK": (30.0, 70.0),
    "TR": (39.0, 35.0),
    "AM": (40.0, 45.0),
    "AZ": (40.0, 47.0),
    "TM": (39.0, 59.0),
    "AE": (24.0, 54.0),
    "QA": (25.3, 51.2),
    "BH": (26.0, 50.5),
    "KW": (29.3, 47.5),
    "SA": (24.0, 45.0),
    "SY": (35.0, 38.0),
    "JO": (31.0, 36.0),
    "OM": (21.0, 57.0),
    "LB": (33.8, 35.8),
}

LAT_KEYS = {"lat", "latitude", "lati", "latitudei", "latitude_i", "lat_i"}
LON_KEYS = {"lon", "lng", "long", "longitude", "loni", "longitudei", "longitude_i", "lon_i"}

TEXT_FIELDS = (
    "text",
    "message",
    "payload",
    "shortname",
    "longname",
    "from",
    "to",
    "from_id",
    "to_id",
    "portnum",
    "channel",
)


@dataclass(frozen=True)
class InboundPacket:
    ts: float
    topic: str
    payload: bytes


@dataclass(frozen=True)
class DecodedPacket:
    ts: float
    topic: str
    frequency: str
    decoder: str
    msg_type: str
    summary: str
    source: str
    node_id: int
    lat: Optional[float]
    lon: Optional[float]
    parsed_ok: bool
    detail: str = ""
    target_id: int = 0
    channel_idx: int = -1
    channel_id: str = ""


@dataclass(frozen=True)
class RenderPacket:
    ts: float
    topic: str
    frequency: str
    decoder: str
    msg_type: str
    summary: str
    source: str
    node_id: int
    country: str
    lat: Optional[float]
    lon: Optional[float]
    parsed_ok: bool
    detail: str = ""
    target_id: int = 0
    channel_idx: int = -1
    channel_id: str = ""
    watch_hit: bool = False


@dataclass(frozen=True)
class GeoCircle:
    label: str
    lat: float
    lon: float
    radius_km: float


class Counters:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counts: Dict[str, int] = {}

    def inc(self, key: str, amount: int = 1) -> None:
        with self._lock:
            self._counts[key] = self._counts.get(key, 0) + amount

    def snapshot(self) -> Dict[str, int]:
        with self._lock:
            return dict(self._counts)


class RateTracker:
    def __init__(self) -> None:
        self._last_ts = time.time()
        self._last: Dict[str, int] = {}

    def rates(self, snapshot: Dict[str, int], keys: Iterable[str]) -> Dict[str, float]:
        now = time.time()
        dt = max(now - self._last_ts, 1e-6)
        result: Dict[str, float] = {}
        for key in keys:
            cur = snapshot.get(key, 0)
            prev = self._last.get(key, 0)
            result[key] = max(cur - prev, 0) / dt
        self._last_ts = now
        self._last = snapshot
        return result


class NodeGeoCache:
    def __init__(self, max_nodes: int = 50_000) -> None:
        self.max_nodes = max_nodes
        self._lock = threading.Lock()
        self._cache: "OrderedDict[int, Tuple[float, float]]" = OrderedDict()

    def get(self, node_id: int) -> Optional[Tuple[float, float]]:
        if node_id == 0:
            return None
        with self._lock:
            value = self._cache.get(node_id)
            if value is not None:
                self._cache.move_to_end(node_id)
            return value

    def set(self, node_id: int, lat: float, lon: float) -> None:
        if node_id == 0:
            return
        with self._lock:
            self._cache[node_id] = (lat, lon)
            self._cache.move_to_end(node_id)
            while len(self._cache) > self.max_nodes:
                self._cache.popitem(last=False)


@dataclass
class NodeContext:
    node_id: int
    lat: float
    lon: float
    country: str
    updated_ts: float


class NodeContextCache:
    def __init__(self, max_nodes: int, persist_file: str, persist_enabled: bool = True) -> None:
        self.max_nodes = max_nodes
        self.persist_file = persist_file
        self.persist_enabled = persist_enabled
        self._lock = threading.Lock()
        self._dirty = False
        self._cache: "OrderedDict[int, NodeContext]" = OrderedDict()

    def get(self, node_id: int) -> Optional[NodeContext]:
        if node_id <= 0:
            return None
        with self._lock:
            ctx = self._cache.get(node_id)
            if ctx is not None:
                self._cache.move_to_end(node_id)
            return ctx

    def set(self, node_id: int, lat: float, lon: float, country: str, ts: float) -> None:
        if node_id <= 0:
            return
        with self._lock:
            self._cache[node_id] = NodeContext(node_id=node_id, lat=lat, lon=lon, country=country, updated_ts=ts)
            self._cache.move_to_end(node_id)
            while len(self._cache) > self.max_nodes:
                self._cache.popitem(last=False)
            self._dirty = True

    def load(self) -> None:
        if not self.persist_enabled:
            return
        path = Path(self.persist_file)
        if not path.exists():
            return
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, list):
                return
        except Exception:
            return

        with self._lock:
            for row in data:
                try:
                    node_id = int(row["node_id"])
                    lat = float(row["lat"])
                    lon = float(row["lon"])
                    country = str(row.get("country", "??")).upper()
                    ts = float(row.get("updated_ts", 0.0))
                except Exception:
                    continue
                self._cache[node_id] = NodeContext(node_id=node_id, lat=lat, lon=lon, country=country, updated_ts=ts)
            while len(self._cache) > self.max_nodes:
                self._cache.popitem(last=False)
            self._dirty = False

    def flush(self, force: bool = False) -> None:
        if not self.persist_enabled:
            return
        with self._lock:
            if not self._dirty and not force:
                return
            items = list(self._cache.values())[-self.max_nodes :]
            self._dirty = False

        serializable = [
            {
                "node_id": ctx.node_id,
                "lat": ctx.lat,
                "lon": ctx.lon,
                "country": ctx.country,
                "updated_ts": ctx.updated_ts,
            }
            for ctx in items
        ]

        path = Path(self.persist_file)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = path.with_suffix(path.suffix + ".tmp")
            tmp_path.write_text(json.dumps(serializable, separators=(",", ":")), encoding="utf-8")
            tmp_path.replace(path)
        except Exception:
            pass


def normalize_key(key: str) -> str:
    return re.sub(r"[\s_\-]", "", key.lower())


def to_float(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def normalize_coord(value: Any, *, is_lat: bool) -> Optional[float]:
    number = to_float(value)
    if number is None:
        return None
    minv, maxv = (-90.0, 90.0) if is_lat else (-180.0, 180.0)
    if minv <= number <= maxv:
        return number
    for scale in (1e7, 1e6, 1e5):
        scaled = number / scale
        if minv <= scaled <= maxv:
            return scaled
    return None


def extract_coords_from_dict(obj: Dict[str, Any]) -> Optional[Tuple[float, float]]:
    key_map = {normalize_key(k): v for k, v in obj.items() if isinstance(k, str)}
    lat_val: Optional[float] = None
    lon_val: Optional[float] = None

    for key, value in key_map.items():
        if key in LAT_KEYS:
            lat_val = normalize_coord(value, is_lat=True)
        elif key in LON_KEYS:
            lon_val = normalize_coord(value, is_lat=False)

    if lat_val is not None and lon_val is not None:
        return lat_val, lon_val

    coords = obj.get("coordinates")
    if isinstance(coords, (list, tuple)) and len(coords) >= 2:
        lon = normalize_coord(coords[0], is_lat=False)
        lat = normalize_coord(coords[1], is_lat=True)
        if lat is not None and lon is not None:
            return lat, lon

    return None


def extract_lat_lon(obj: Any) -> Optional[Tuple[float, float]]:
    stack: List[Any] = [obj]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            coords = extract_coords_from_dict(current)
            if coords is not None:
                return coords
            stack.extend(current.values())
        elif isinstance(current, list):
            stack.extend(current)
    return None


def compact(value: Any, limit: int = 120) -> str:
    text = str(value).replace("\n", " ").replace("\r", " ")
    text = " ".join(text.split())
    if len(text) <= limit:
        return text
    return text[: limit - 3] + "..."


def proto_dump_text(value: Any, limit: int = 1600) -> str:
    try:
        return compact(str(value), limit=limit)
    except Exception:
        return ""


def format_node_id(node_id: int) -> str:
    if node_id <= 0:
        return "-"
    return f"!{node_id:08x}"


def parse_mesh_node_id(token: str) -> Optional[int]:
    raw = token.strip()
    if not raw:
        return None
    if raw.startswith("!"):
        raw = raw[1:]
    if raw.lower().startswith("0x"):
        raw = raw[2:]
    try:
        if re.fullmatch(r"[0-9a-fA-F]+", raw):
            value = int(raw, 16)
        else:
            value = int(raw, 10)
    except Exception:
        return None
    if value <= 0:
        return None
    return value


def parse_mesh_node_id_set(spec: str) -> Tuple[set[int], List[str]]:
    raw = spec.strip()
    if not raw:
        return set(), []
    if raw.lower() in {"none", "all", "clear"}:
        return set(), []
    values: set[int] = set()
    warnings: List[str] = []
    tokens = [x.strip() for x in re.split(r"[,\s;]+", raw) if x.strip()]
    for token in tokens:
        value = parse_mesh_node_id(token)
        if value is None:
            warnings.append(f"invalid watch device id ignored: {token}")
            continue
        values.add(value)
    return values, warnings


def summarize(parsed_obj: Optional[Any], text_fallback: str) -> str:
    if isinstance(parsed_obj, dict):
        for field in TEXT_FIELDS:
            if field in parsed_obj and isinstance(parsed_obj[field], (str, int, float, bool)):
                return compact(parsed_obj[field])
    if isinstance(parsed_obj, dict):
        return compact(str(parsed_obj))
    if isinstance(parsed_obj, list):
        return compact(str(parsed_obj))
    return compact(text_fallback)


def detect_frequency(topic: str, freq_tokens: Sequence[str]) -> Optional[str]:
    upper_topic = topic.upper()
    for freq in freq_tokens:
        token = freq.upper()
        if f"/{token}/" in upper_topic or upper_topic.startswith(f"MSH/{token}/"):
            return freq
    return None


def fmt_time(ts: float) -> str:
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S.%f")[:-3]


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return r * c


def parse_center_radius(spec: str) -> Optional[GeoCircle]:
    parts = [x.strip() for x in spec.split(",")]
    if len(parts) != 3:
        return None
    try:
        lat = float(parts[0])
        lon = float(parts[1])
        radius = float(parts[2])
    except ValueError:
        return None
    if radius <= 0:
        return None
    return GeoCircle(label=f"center({lat:.3f},{lon:.3f})/{radius:.0f}km", lat=lat, lon=lon, radius_km=radius)


def try_decode_text(payload: bytes) -> str:
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError:
        return payload.decode("utf-8", errors="ignore")


def maybe_parse_json(text: str) -> Optional[Any]:
    stripped = text.strip()
    if not stripped:
        return None
    if stripped[0] not in "[{":
        return None
    try:
        import json

        return json.loads(stripped)
    except Exception:
        return None


def resolve_country_code(token: str) -> Optional[str]:
    raw = token.strip()
    if not raw:
        return None
    if len(raw) == 2 and raw.isalpha():
        return raw.upper()

    low = raw.lower()
    if low in COUNTRY_ALIASES:
        return COUNTRY_ALIASES[low]

    if HAS_ISO3166:
        try:
            country = iso_countries.get(raw)
            return country.alpha2.upper()
        except Exception:
            pass
        for country in iso_countries:
            if low == country.name.lower() or low == country.apolitical_name.lower():
                return country.alpha2.upper()
            if low in country.name.lower() or low in country.apolitical_name.lower():
                return country.alpha2.upper()
    return None


def continent_code(token: str) -> Optional[str]:
    raw = token.strip()
    if not raw:
        return None
    upper = raw.upper()
    if upper in CONTINENT_CYCLE:
        return upper

    normalized = re.sub(r"[^a-z_]", "", raw.lower().replace(" ", "_"))
    return CONTINENT_LABEL_TO_CODE.get(normalized)


def countries_for_continent(cont_code: str) -> List[str]:
    code = cont_code.upper()
    if not HAS_ISO3166 or not HAS_PYCOUNTRY_CONVERT:
        return []

    countries: List[str] = []
    for country in iso_countries:
        alpha2 = country.alpha2.upper()
        try:
            got = pycc.country_alpha2_to_continent_code(alpha2)
        except Exception:
            continue
        if got == code:
            countries.append(alpha2)
    return sorted(countries)


def all_country_codes() -> List[str]:
    if HAS_ISO3166:
        return sorted(country.alpha2.upper() for country in iso_countries)
    return sorted(set(STATIC_COUNTRY_CENTERS.keys()) | set(DEFAULT_BLOCKED_COUNTRIES))


def country_label(code: str) -> str:
    cc = code.strip().upper()
    if not cc:
        return "??"
    if HAS_ISO3166:
        try:
            return str(iso_countries.get(cc).name)
        except Exception:
            return cc
    return cc


class GeoResolver:
    def __init__(self, precision: int) -> None:
        self.precision = precision
        self._lookup_lock = threading.Lock()
        self._country_cache: Dict[Tuple[float, float], str] = {}
        self._country_centers: Optional[Dict[str, Tuple[float, float]]] = None
        self._country_points: Dict[str, List[Tuple[float, float]]] = {}
        self._country_edge_radius_cache: Dict[Tuple[float, float, str], float] = {}
        self._rgeo = rg.RGeocoder(mode=1, verbose=False) if HAS_REVERSE_GEOCODER else None

    def country_code(self, lat: float, lon: float) -> str:
        key = (round(lat, self.precision), round(lon, self.precision))
        cached = self._country_cache.get(key)
        if cached is not None:
            return cached

        if not HAS_REVERSE_GEOCODER:
            self._country_cache[key] = "??"
            return "??"

        with self._lookup_lock:
            cached = self._country_cache.get(key)
            if cached is not None:
                return cached
            try:
                result = rg.search([key], mode=1)
                if result and isinstance(result, list):
                    code = str(result[0].get("cc", "??")).upper()
                else:
                    code = "??"
            except Exception:
                code = "??"
            self._country_cache[key] = code
            return code

    def country_center(self, country_code: str) -> Optional[Tuple[float, float]]:
        code = country_code.upper()
        if self._country_centers is None:
            self._country_centers = self._build_country_centers()
        return self._country_centers.get(code)

    def farthest_distance_to_country(self, center_lat: float, center_lon: float, country_code: str) -> Optional[float]:
        code = country_code.upper()
        cache_key = (round(center_lat, 4), round(center_lon, 4), code)
        cached = self._country_edge_radius_cache.get(cache_key)
        if cached is not None:
            return cached

        points = self._country_points.get(code)
        if points is None:
            points = []
            if self._rgeo is not None:
                for item in self._rgeo.locations:
                    try:
                        cc = str(item.get("cc", "")).upper()
                        if cc != code:
                            continue
                        lat = float(item["lat"])
                        lon = float(item["lon"])
                    except Exception:
                        continue
                    points.append((lat, lon))
            if not points:
                center = self.country_center(code)
                if center is not None:
                    points = [center]
            self._country_points[code] = points

        if not points:
            return None

        radius = 0.0
        for lat, lon in points:
            d = haversine_km(center_lat, center_lon, lat, lon)
            if d > radius:
                radius = d
        self._country_edge_radius_cache[cache_key] = radius
        return radius

    def _build_country_centers(self) -> Dict[str, Tuple[float, float]]:
        centers: Dict[str, Tuple[float, float]] = dict(STATIC_COUNTRY_CENTERS)
        if self._rgeo is None:
            return centers

        sums: Dict[str, Tuple[float, float, int]] = {}
        for item in self._rgeo.locations:
            try:
                cc = str(item.get("cc", "")).upper()
                if not cc:
                    continue
                lat = float(item["lat"])
                lon = float(item["lon"])
            except Exception:
                continue
            prev = sums.get(cc)
            if prev is None:
                sums[cc] = (lat, lon, 1)
            else:
                sums[cc] = (prev[0] + lat, prev[1] + lon, prev[2] + 1)

        for cc, (sum_lat, sum_lon, count) in sums.items():
            if count > 0 and cc not in centers:
                centers[cc] = (sum_lat / count, sum_lon / count)
        return centers


class GeoFilter:
    def __init__(self, mode: str, countries: Sequence[str], circles: Sequence[GeoCircle]) -> None:
        if mode not in {"exclude", "include"}:
            raise ValueError("Geo filter mode must be 'exclude' or 'include'.")
        self.mode = mode
        self.countries = {c.upper() for c in countries}
        self.circles = list(circles)

    def evaluate(self, lat: Optional[float], lon: Optional[float], country: str) -> Tuple[bool, Optional[str]]:
        if not self.countries and not self.circles:
            return True, None

        country_match = bool(country and country != "??" and country.upper() in self.countries)
        circle_match = False
        if lat is not None and lon is not None:
            for circle in self.circles:
                if haversine_km(lat, lon, circle.lat, circle.lon) <= circle.radius_km:
                    circle_match = True
                    break

        matched = country_match or circle_match

        if self.mode == "exclude":
            keep = not matched
        else:
            keep = matched

        if keep:
            return True, None
        if country_match:
            return False, "geo_country"
        if circle_match:
            return False, "geo_radius"
        return False, "geo_filter"

    def describe(self) -> str:
        parts: List[str] = [f"mode={self.mode}"]
        if self.countries:
            parts.append("countries=" + ",".join(sorted(self.countries)))
        if self.circles:
            parts.append("circles=" + ";".join(f"{c.label}" for c in self.circles))
        return " | ".join(parts)


class DecoderBase:
    name = "base"

    def decode(self, packet: InboundPacket, frequency: str) -> Optional[DecodedPacket]:
        raise NotImplementedError


class GenericJsonDecoder(DecoderBase):
    name = "json"

    def decode(self, packet: InboundPacket, frequency: str) -> Optional[DecodedPacket]:
        text = try_decode_text(packet.payload)
        parsed = maybe_parse_json(text)
        if parsed is None:
            return None
        coords = extract_lat_lon(parsed)
        return DecodedPacket(
            ts=packet.ts,
            topic=packet.topic,
            frequency=frequency,
            decoder=self.name,
            msg_type="JSON",
            summary=summarize(parsed, text),
            detail=compact(str(parsed), 1400),
            source="-",
            node_id=0,
            lat=coords[0] if coords else None,
            lon=coords[1] if coords else None,
            parsed_ok=True,
        )


class TextDecoder(DecoderBase):
    name = "text"

    def decode(self, packet: InboundPacket, frequency: str) -> Optional[DecodedPacket]:
        text = try_decode_text(packet.payload).strip()
        if not text:
            return None
        if any(ch.isalpha() for ch in text):
            return DecodedPacket(
                ts=packet.ts,
                topic=packet.topic,
                frequency=frequency,
                decoder=self.name,
                msg_type="TEXT",
                summary=compact(text, 200),
                detail=compact(text, 1400),
                source="-",
                node_id=0,
                lat=None,
                lon=None,
                parsed_ok=False,
            )
        return None


class MeshtasticDecoder(DecoderBase):
    name = "meshtastic"

    def __init__(
        self,
        key_bytes: Sequence[bytes],
        node_cache_size: int = 50_000,
        channel_keys: Optional[Dict[int, Sequence[bytes]]] = None,
    ) -> None:
        self._keys_lock = threading.Lock()
        self.keys = list(key_bytes)
        self.channel_keys: Dict[int, List[bytes]] = {}
        if channel_keys:
            for channel_idx, keys in channel_keys.items():
                unique: List[bytes] = []
                seen = set()
                for key in keys:
                    if key in seen:
                        continue
                    unique.append(key)
                    seen.add(key)
                if unique:
                    self.channel_keys[int(channel_idx)] = unique
        self.node_geo = NodeGeoCache(max_nodes=node_cache_size)

    def set_keys(self, key_bytes: Sequence[bytes]) -> None:
        with self._keys_lock:
            self.keys = list(key_bytes)

    def set_channel_keys(self, channel_keys: Dict[int, Sequence[bytes]]) -> None:
        merged: Dict[int, List[bytes]] = {}
        for channel_idx, keys in channel_keys.items():
            unique: List[bytes] = []
            seen = set()
            for key in keys:
                if key in seen:
                    continue
                unique.append(key)
                seen.add(key)
            if unique:
                merged[int(channel_idx)] = unique
        with self._keys_lock:
            self.channel_keys = merged

    def key_count(self) -> int:
        with self._keys_lock:
            return len(self.keys)

    def channel_key_summary(self, max_items: int = 8) -> str:
        with self._keys_lock:
            items = sorted((channel_idx, len(keys)) for channel_idx, keys in self.channel_keys.items() if keys)
        if not items:
            return ""
        parts = [f"ch{channel_idx}:{count}" for channel_idx, count in items[:max_items]]
        if len(items) > max_items:
            parts.append(f"+{len(items) - max_items} more")
        return ",".join(parts)

    def channel_keys_snapshot(self) -> Dict[int, List[bytes]]:
        with self._keys_lock:
            return {idx: list(keys) for idx, keys in self.channel_keys.items()}

    def decode(self, packet: InboundPacket, frequency: str) -> Optional[DecodedPacket]:
        if not HAS_MESHTASTIC_PROTO:
            return None

        envelope = mqtt_pb2.ServiceEnvelope()
        try:
            envelope.ParseFromString(packet.payload)
        except Exception:
            return None

        mp = envelope.packet
        from_id = int(getattr(mp, "from", 0))
        to_id = int(getattr(mp, "to", 0))
        channel_idx = int(getattr(mp, "channel", 0))
        channel_id = str(getattr(envelope, "channel_id", "") or "")
        source = format_node_id(from_id)
        packet_dump = proto_dump_text(mp, limit=1800)
        channel_text = f"ch{channel_idx}"
        if channel_id:
            channel_text += f"/{channel_id}"
        target = format_node_id(to_id)

        data = None
        used_decrypt = False
        if mp.HasField("decoded") and (mp.decoded.portnum != 0 or len(mp.decoded.payload) > 0):
            data = mp.decoded
        elif mp.HasField("encrypted"):
            data = self._decrypt(mp, channel_idx)
            used_decrypt = data is not None

        lat: Optional[float] = None
        lon: Optional[float] = None

        if data is None:
            cached = self.node_geo.get(from_id)
            if cached is not None:
                lat, lon = cached
            encrypted_len = 0
            if mp.HasField("encrypted"):
                encrypted_len = len(getattr(mp, "encrypted", b""))
            detail = compact(
                f"ENCRYPTED {channel_text} src={source} dst={target} len={encrypted_len} proto={packet_dump}",
                1800,
            )
            return DecodedPacket(
                ts=packet.ts,
                topic=packet.topic,
                frequency=frequency,
                decoder=self.name,
                msg_type="ENCRYPTED",
                summary="encrypted payload (no valid key)",
                detail=detail,
                source=source,
                node_id=from_id,
                target_id=to_id,
                lat=lat,
                lon=lon,
                parsed_ok=False,
                channel_idx=channel_idx,
                channel_id=channel_id,
            )

        port_name = self._port_name(int(data.portnum))
        summary = port_name
        parsed_ok = True

        if port_name == "TEXT_MESSAGE_APP":
            summary = self._decode_text_payload(data.payload)
        elif port_name == "POSITION_APP":
            lat, lon, summary = self._decode_position_payload(data.payload)
            if "parse error" in summary.lower():
                parsed_ok = False
        elif port_name == "TELEMETRY_APP":
            summary = self._decode_telemetry_payload(data.payload)
            if "parse error" in summary.lower():
                parsed_ok = False
        elif port_name == "NODEINFO_APP":
            summary = self._decode_user_payload(data.payload)
            if "parse error" in summary.lower():
                parsed_ok = False
        else:
            summary = f"{port_name} len={len(data.payload)}"
            parsed_ok = False

        if (lat is None or lon is None) and from_id:
            cached = self.node_geo.get(from_id)
            if cached is not None:
                lat, lon = cached

        if lat is not None and lon is not None and from_id:
            self.node_geo.set(from_id, lat, lon)

        if used_decrypt:
            summary = f"[dec] {summary}"

        detail = compact(
            f"{channel_text} src={source} dst={target} type={port_name} parsed_ok={parsed_ok} "
            f"summary={summary} proto={packet_dump}",
            1800,
        )

        return DecodedPacket(
            ts=packet.ts,
            topic=packet.topic,
            frequency=frequency,
            decoder=self.name,
            msg_type=port_name,
            summary=summary,
            detail=detail,
            source=source,
            node_id=from_id,
            target_id=to_id,
            lat=lat,
            lon=lon,
            parsed_ok=parsed_ok,
            channel_idx=channel_idx,
            channel_id=channel_id,
        )

    @staticmethod
    def _port_name(portnum: int) -> str:
        try:
            return portnums_pb2.PortNum.Name(portnum)
        except Exception:
            return f"PORT_{portnum}"

    @staticmethod
    def _decode_text_payload(payload: bytes) -> str:
        try:
            return compact(payload.decode("utf-8", errors="replace"), 200)
        except Exception:
            return f"TEXT len={len(payload)}"

    @staticmethod
    def _decode_position_payload(payload: bytes) -> Tuple[Optional[float], Optional[float], str]:
        pos = mesh_pb2.Position()
        try:
            pos.ParseFromString(payload)
        except Exception:
            return None, None, "POSITION parse error"

        lat: Optional[float] = None
        lon: Optional[float] = None
        if getattr(pos, "latitude_i", 0) and getattr(pos, "longitude_i", 0):
            lat = pos.latitude_i * 1e-7
            lon = pos.longitude_i * 1e-7

        pieces = []
        if lat is not None and lon is not None:
            pieces.append(f"lat={lat:.5f} lon={lon:.5f}")
        if getattr(pos, "altitude", 0):
            pieces.append(f"alt={pos.altitude}m")
        if getattr(pos, "sats_in_view", 0):
            pieces.append(f"sats={pos.sats_in_view}")

        return lat, lon, "POSITION " + (" ".join(pieces) if pieces else "update")

    @staticmethod
    def _decode_telemetry_payload(payload: bytes) -> str:
        telemetry = telemetry_pb2.Telemetry()
        try:
            telemetry.ParseFromString(payload)
        except Exception:
            return "TELEMETRY parse error"

        if telemetry.HasField("device_metrics"):
            dm = telemetry.device_metrics
            parts = []
            if dm.battery_level:
                parts.append(f"bat={dm.battery_level:.0f}%")
            if dm.voltage:
                parts.append(f"v={dm.voltage:.2f}")
            if dm.channel_utilization:
                parts.append(f"util={dm.channel_utilization:.1f}%")
            if dm.air_util_tx:
                parts.append(f"tx={dm.air_util_tx:.1f}%")
            return "TELEMETRY " + (" ".join(parts) if parts else "device_metrics")
        return "TELEMETRY"

    @staticmethod
    def _decode_user_payload(payload: bytes) -> str:
        user = mesh_pb2.User()
        try:
            user.ParseFromString(payload)
        except Exception:
            return "NODEINFO parse error"

        long_name = getattr(user, "long_name", "")
        short_name = getattr(user, "short_name", "")
        node_id = getattr(user, "id", "")
        parts = [x for x in (long_name, short_name, node_id) if x]
        return "NODEINFO " + (" | ".join(parts) if parts else "update")

    def _decrypt(self, mp: Any, channel_idx: int) -> Optional[Any]:
        if not HAS_CRYPTOGRAPHY:
            return None
        with self._keys_lock:
            keys = list(self.keys)
            channel_keys = list(self.channel_keys.get(channel_idx, []))
        if not keys and not channel_keys:
            return None

        key_candidates: List[bytes] = []
        seen = set()
        for key in channel_keys + keys:
            if key in seen:
                continue
            key_candidates.append(key)
            seen.add(key)

        try:
            packet_id = int(getattr(mp, "id", 0)).to_bytes(8, "little", signed=False)
            from_id = int(getattr(mp, "from", 0)).to_bytes(8, "little", signed=False)
            nonce = packet_id + from_id
            encrypted = bytes(getattr(mp, "encrypted"))
        except Exception:
            return None

        for key in key_candidates:
            try:
                cipher = Cipher(algorithms.AES(key), modes.CTR(nonce), backend=default_backend())
                decryptor = cipher.decryptor()
                decrypted = decryptor.update(encrypted) + decryptor.finalize()
                data = mesh_pb2.Data()
                data.ParseFromString(decrypted)
                if data.portnum != 0 or len(data.payload) > 0:
                    return data
            except Exception:
                continue
        return None


def normalize_meshtastic_key(candidate: str) -> Optional[bytes]:
    raw = candidate.strip()
    if not raw:
        return None

    lowered = raw.lower()
    if lowered in {"default", DEFAULT_MESHTASTIC_KEY_ALIAS.lower()}:
        raw = DEFAULT_MESHTASTIC_KEY_B64
    elif lowered.startswith("simple"):
        try:
            value = int(lowered[6:]) + 1
            if 0 <= value <= 255:
                return DEFAULT_MESHTASTIC_KEY_BYTES[:-1] + bytes([value])
        except Exception:
            return None
    elif lowered in {"none", "0", "aa=="}:
        return None

    if raw.startswith("base64:"):
        raw = raw.split(":", 1)[1].strip()

    padded = raw + ("=" * ((4 - (len(raw) % 4)) % 4))
    padded = padded.replace("-", "+").replace("_", "/")

    try:
        key_bytes = base64.b64decode(padded.encode("ascii"))
    except Exception:
        return None

    if len(key_bytes) == 1:
        b = key_bytes[0]
        if b == 0:
            return None
        if b == 1:
            return DEFAULT_MESHTASTIC_KEY_BYTES
        return DEFAULT_MESHTASTIC_KEY_BYTES[:-1] + bytes([b])

    if len(key_bytes) in {16, 24, 32}:
        return key_bytes

    return None


def parse_meshtastic_channel_set(spec: str) -> Tuple[set[int], List[str]]:
    raw = spec.strip()
    if not raw:
        return set(), []
    lowered = raw.lower()
    if lowered in {"all", "*", "none"}:
        return set(), []

    values: set[int] = set()
    warnings: List[str] = []
    tokens = [x.strip() for x in re.split(r"[,\s;]+", raw) if x.strip()]
    for token in tokens:
        try:
            value = int(token, 10)
        except Exception:
            warnings.append(f"invalid meshtastic channel ignored: {token}")
            continue
        if value < 0 or value > 255:
            warnings.append(f"meshtastic channel out of range ignored: {token}")
            continue
        values.add(value)
    return values, warnings


def parse_meshtastic_channel_key_mapping(spec: str) -> Tuple[Optional[int], List[bytes], Optional[str]]:
    if ":" not in spec:
        return None, [], f"invalid channel key mapping (missing ':'): {spec}"
    left, right = spec.split(":", 1)
    try:
        channel_idx = int(left.strip(), 10)
    except Exception:
        return None, [], f"invalid channel index in mapping: {spec}"
    if channel_idx < 0 or channel_idx > 255:
        return None, [], f"channel index out of range in mapping: {spec}"

    key_tokens = [x.strip() for x in re.split(r"[|,]", right) if x.strip()]
    if not key_tokens:
        return None, [], f"no keys in channel mapping: {spec}"

    keys: List[bytes] = []
    seen = set()
    for token in key_tokens:
        key_bytes = normalize_meshtastic_key(token)
        if key_bytes is None:
            continue
        if key_bytes in seen:
            continue
        seen.add(key_bytes)
        keys.append(key_bytes)

    if not keys:
        return None, [], f"no valid keys in channel mapping: {spec}"
    return channel_idx, keys, None


def load_meshtastic_channel_keys(args: argparse.Namespace) -> Tuple[Dict[int, List[bytes]], List[str]]:
    specs: List[str] = []
    warnings: List[str] = []

    for spec in getattr(args, "meshtastic_channel_key", []):
        if spec and spec.strip():
            specs.append(spec.strip())

    key_file = getattr(args, "meshtastic_channel_key_file", "")
    if key_file:
        try:
            with open(key_file, "r", encoding="utf-8") as f:
                for line in f:
                    row = line.strip()
                    if row and not row.startswith("#"):
                        specs.append(row)
        except Exception:
            warnings.append(f"cannot read meshtastic channel key file: {key_file}")

    mapping: Dict[int, List[bytes]] = {}
    for spec in specs:
        channel_idx, keys, err = parse_meshtastic_channel_key_mapping(spec)
        if err:
            warnings.append(err)
            continue
        assert channel_idx is not None
        merged = mapping.get(channel_idx, [])
        seen = set(merged)
        for key in keys:
            if key in seen:
                continue
            merged.append(key)
            seen.add(key)
        mapping[channel_idx] = merged

    return mapping, warnings


def load_meshtastic_keys(args: argparse.Namespace) -> List[bytes]:
    candidates: List[str] = []
    if not args.no_default_keys:
        candidates.extend([DEFAULT_MESHTASTIC_KEY_ALIAS, DEFAULT_MESHTASTIC_KEY_B64])

    if args.meshtastic_keys:
        candidates.extend([x.strip() for x in args.meshtastic_keys.split(",") if x.strip()])

    if args.meshtastic_key_file:
        try:
            with open(args.meshtastic_key_file, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#"):
                        candidates.append(line)
        except Exception:
            pass

    out: List[bytes] = []
    seen = set()
    for candidate in candidates:
        key_bytes = normalize_meshtastic_key(candidate)
        if not key_bytes:
            continue
        if key_bytes in seen:
            continue
        seen.add(key_bytes)
        out.append(key_bytes)
    return out


def build_meshtastic_key_profiles(args: argparse.Namespace) -> List[Tuple[str, List[bytes]]]:
    profiles: List[Tuple[str, List[bytes]]] = [("none", [])]

    default_key = normalize_meshtastic_key("default")
    if default_key is not None:
        profiles.append(("default", [default_key]))

    all_loaded = load_meshtastic_keys(args)
    if all_loaded:
        profiles.append(("all_loaded", all_loaded))

    custom_seen = set()
    custom_candidates: List[str] = []
    if args.meshtastic_keys:
        custom_candidates.extend([x.strip() for x in args.meshtastic_keys.split(",") if x.strip()])
    if args.meshtastic_key_file:
        try:
            with open(args.meshtastic_key_file, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#"):
                        custom_candidates.append(line)
        except Exception:
            pass

    idx = 1
    for candidate in custom_candidates:
        key_bytes = normalize_meshtastic_key(candidate)
        if key_bytes is None:
            continue
        if key_bytes in custom_seen:
            continue
        custom_seen.add(key_bytes)
        profiles.append((f"custom{idx}", [key_bytes]))
        idx += 1

    unique_profiles: List[Tuple[str, List[bytes]]] = []
    seen_payload = set()
    for label, keys in profiles:
        sig = tuple(keys)
        if sig in seen_payload:
            continue
        seen_payload.add(sig)
        unique_profiles.append((label, keys))
    return unique_profiles


def build_decoders(args: argparse.Namespace) -> Tuple[List[DecoderBase], List[str]]:
    warnings: List[str] = []
    names = [x.strip().lower() for x in args.decoders.split(",") if x.strip()]
    decoders: List[DecoderBase] = []

    for name in names:
        if name == "meshtastic":
            if not HAS_MESHTASTIC_PROTO:
                warnings.append("meshtastic decoder requested but meshtastic protobuf package is missing")
                continue
            if not HAS_CRYPTOGRAPHY:
                warnings.append("meshtastic decryption unavailable (cryptography not installed)")
            keys = load_meshtastic_keys(args)
            channel_keys, channel_key_warnings = load_meshtastic_channel_keys(args)
            warnings.extend(channel_key_warnings)
            decoders.append(
                MeshtasticDecoder(
                    key_bytes=keys,
                    node_cache_size=args.node_cache_size,
                    channel_keys=channel_keys,
                )
            )
        elif name == "json":
            decoders.append(GenericJsonDecoder())
        elif name == "text":
            decoders.append(TextDecoder())
        else:
            warnings.append(f"unknown decoder ignored: {name}")

    if not decoders:
        decoders = [GenericJsonDecoder(), TextDecoder()]
        warnings.append("no valid decoders configured, using json,text")

    return decoders, warnings


def parse_country_radius(spec: str) -> Optional[Tuple[str, float]]:
    if ":" in spec:
        left, right = spec.split(":", 1)
    elif "," in spec:
        left, right = spec.split(",", 1)
    else:
        return None

    code = resolve_country_code(left)
    if code is None:
        return None

    try:
        radius = float(right.strip())
    except ValueError:
        return None
    if radius <= 0:
        return None
    return code, radius


def build_nearby_circle(
    resolver: GeoResolver,
    center_country: str,
    edge_countries: Sequence[str],
) -> Optional[GeoCircle]:
    center_code = resolve_country_code(center_country)
    if center_code is None:
        return None
    center = resolver.country_center(center_code)
    if center is None:
        return None

    max_radius: float = 0.0
    labels: List[str] = []
    for token in edge_countries:
        code = resolve_country_code(token)
        if code is None:
            continue
        labels.append(code)
        radius = resolver.farthest_distance_to_country(center[0], center[1], code)
        if radius is not None and radius > max_radius:
            max_radius = radius

    if max_radius <= 0:
        return None
    label = f"nearby:{center_code}->{'+'.join(labels) if labels else '?'}:{max_radius:.0f}km"
    return GeoCircle(label=label, lat=center[0], lon=center[1], radius_km=max_radius)


def build_geo_filter(args: argparse.Namespace, resolver: GeoResolver) -> Tuple[GeoFilter, List[str]]:
    warnings: List[str] = []

    countries: List[str] = []
    if getattr(args, "continent", ""):
        cont = continent_code(args.continent)
        if cont is None:
            warnings.append(f"unknown continent ignored: {args.continent}")
        else:
            countries.extend(countries_for_continent(cont))
            if not countries:
                warnings.append(f"continent lookup unavailable: {cont}")

    circles: List[GeoCircle] = []
    if getattr(args, "nearby_center_country", "") and getattr(args, "nearby_edge_country", ""):
        edge_tokens = [x.strip() for x in args.nearby_edge_country.split(",") if x.strip()]
        nearby_circle = build_nearby_circle(resolver, args.nearby_center_country, edge_tokens)
        if nearby_circle is None:
            warnings.append(
                f"invalid nearby-country setup: center={args.nearby_center_country} edge={args.nearby_edge_country}"
            )
        else:
            circles.append(nearby_circle)

    if args.countries:
        for token in [x.strip() for x in args.countries.split(",") if x.strip()]:
            code = resolve_country_code(token)
            if code is None:
                warnings.append(f"unknown country ignored: {token}")
                continue
            countries.append(code)

    for spec in args.center_radius:
        circle = parse_center_radius(spec)
        if circle is None:
            warnings.append(f"invalid --center-radius ignored: {spec}")
            continue
        circles.append(circle)

    for spec in args.country_radius:
        parsed = parse_country_radius(spec)
        if parsed is None:
            warnings.append(f"invalid --country-radius ignored: {spec}")
            continue
        code, radius = parsed
        center = resolver.country_center(code)
        if center is None:
            warnings.append(f"cannot find center for country: {code}")
            continue
        circles.append(GeoCircle(label=f"{code}/{radius:.0f}km", lat=center[0], lon=center[1], radius_km=radius))

    return GeoFilter(mode=args.geo_mode, countries=countries, circles=circles), warnings


class KeyboardReader:
    def __init__(self, target_queue: "queue.Queue[str]", stop_event: threading.Event) -> None:
        self.target_queue = target_queue
        self.stop_event = stop_event
        self.thread: Optional[threading.Thread] = None
        self._fd: Optional[int] = None
        self._old_settings: Any = None
        self.enabled = False

    def start(self) -> None:
        if not sys.stdin.isatty():
            return
        try:
            fd = sys.stdin.fileno()
            old = termios.tcgetattr(fd)
            tty.setcbreak(fd)
            self._fd = fd
            self._old_settings = old
            self.enabled = True
        except Exception:
            self.enabled = False
            return

        self.thread = threading.Thread(target=self._loop, daemon=True, name="keyboard-reader")
        self.thread.start()

    def _loop(self) -> None:
        if self._fd is None:
            return
        while not self.stop_event.is_set():
            try:
                ready, _, _ = select.select([self._fd], [], [], 0.1)
                if not ready:
                    continue
                first = os.read(self._fd, 1)
                if not first:
                    continue
                if first == b"\x1b":
                    token = self._read_escape_token()
                    if token:
                        self.target_queue.put_nowait(token)
                    continue
                ch = first.decode("utf-8", errors="ignore")
                if ch:
                    self.target_queue.put_nowait(ch)
            except queue.Full:
                continue
            except Exception:
                continue

    def _read_escape_token(self) -> Optional[str]:
        if self._fd is None:
            return "\x1b"

        seq = b""
        ready, _, _ = select.select([self._fd], [], [], 0.006)
        if not ready:
            return "\x1b"
        seq += os.read(self._fd, 1)
        if seq in {b"[", b"O"}:
            ready2, _, _ = select.select([self._fd], [], [], 0.006)
            if ready2:
                seq += os.read(self._fd, 1)

        mapping = {
            b"[A": "KEY_UP",
            b"[B": "KEY_DOWN",
            b"[C": "KEY_RIGHT",
            b"[D": "KEY_LEFT",
            b"OA": "KEY_UP",
            b"OB": "KEY_DOWN",
            b"OC": "KEY_RIGHT",
            b"OD": "KEY_LEFT",
        }
        token = mapping.get(seq)
        if token:
            return token

        # Not a recognized escape sequence: treat as plain ESC.
        return "\x1b"

    def stop(self) -> None:
        if self._fd is not None and self._old_settings is not None:
            try:
                termios.tcsetattr(self._fd, termios.TCSADRAIN, self._old_settings)
            except Exception:
                pass
        if self.thread is not None:
            self.thread.join(timeout=0.2)


class MQTTTail:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.stop_event = threading.Event()
        self.counters = Counters()
        self.rate_tracker = RateTracker()
        self.state_lock = threading.Lock()

        self.freq_tokens = [x.strip().upper() for x in args.freq_topics.split(",") if x.strip()]
        if not self.freq_tokens:
            raise ValueError("No frequency columns configured.")
        self.subscribe_topics = self._compute_subscribe_topics()
        self.display_mode = args.display_mode

        self.geo = GeoResolver(precision=args.geo_precision)
        geo_filter, geo_warnings = build_geo_filter(args, self.geo)
        self.decoders, decoder_warnings = build_decoders(args)
        self.warnings = geo_warnings + decoder_warnings

        self.geo_filter = geo_filter
        self.geo_mode = self.geo_filter.mode
        self.geo_countries = set(self.geo_filter.countries)
        self.geo_circles = list(self.geo_filter.circles)
        self.geo_profile_label = self._detect_starting_geo_profile()
        self.continent_idx = 0
        self.keep_no_location = args.keep_no_location
        self.drop_undecipherable = args.drop_undecipherable
        self.type_whitelist = {x.strip().upper() for x in args.type_whitelist.split(",") if x.strip()}
        self.type_blacklist = {x.strip().upper() for x in args.type_blacklist.split(",") if x.strip()}
        self.topic_whitelist = {x.strip().upper() for x in args.topic_whitelist.split(",") if x.strip()}
        self.topic_blacklist = {x.strip().upper() for x in args.topic_blacklist.split(",") if x.strip()}
        self.detail_types = {x.strip().upper() for x in args.detail_types.split(",") if x.strip()}
        self.detail_min_interval_sec = max(0.0, args.detail_min_interval_ms / 1000.0)
        self._detail_lock = threading.Lock()
        self._detail_last_emit: Dict[Tuple[str, str], float] = {}
        self.mesh_channel_include, include_warnings = parse_meshtastic_channel_set(args.meshtastic_channel_include)
        self.mesh_channel_exclude, exclude_warnings = parse_meshtastic_channel_set(args.meshtastic_channel_exclude)
        self.watch_node_ids, watch_warnings = parse_mesh_node_id_set(args.watch_devices)
        self.warnings.extend(include_warnings + exclude_warnings)
        self.warnings.extend(watch_warnings)

        self.node_context_cache = NodeContextCache(
            max_nodes=args.node_cache_size,
            persist_file=args.node_cache_file,
            persist_enabled=not args.no_node_cache_persist,
        )
        self.node_context_cache.load()
        self._next_node_cache_flush_ts = time.time() + max(1.0, args.node_cache_flush_interval)
        self._node_cache_flush_interval = max(1.0, args.node_cache_flush_interval)

        self.meshtastic_decoder: Optional[MeshtasticDecoder] = None
        for decoder in self.decoders:
            if isinstance(decoder, MeshtasticDecoder):
                self.meshtastic_decoder = decoder
                break

        self.key_profiles: List[Tuple[str, List[bytes]]] = []
        self.active_key_profile_idx = 0
        if self.meshtastic_decoder is not None:
            self.key_profiles = build_meshtastic_key_profiles(args)
            for idx, (label, _) in enumerate(self.key_profiles):
                if label == "all_loaded":
                    self.active_key_profile_idx = idx
                    break
            else:
                for idx, (_, keys) in enumerate(self.key_profiles):
                    if keys:
                        self.active_key_profile_idx = idx
                        break
            self._apply_key_profile(self.active_key_profile_idx, announce=False)

        self.keyboard_q: "queue.Queue[str]" = queue.Queue(maxsize=2048)
        self.keyboard_reader = KeyboardReader(self.keyboard_q, self.stop_event)
        self.show_help = False
        self.pause_scrolling = False
        self.command_mode = False
        self.command_buffer = ""
        self.profile_selector_open = False
        self.profile_selector_index = 0
        self.profile_entries: List[Tuple[str, str, Callable[[], None]]] = []
        self.geo_selector_open = False
        self.geo_selector_index = 0
        self.geo_selector_continent = "ALL"
        self.geo_selector_codes: List[str] = []
        self.geo_selector_selected: set[str] = set()
        self.geo_selector_mode = self.geo_mode
        self.last_notice = "Press 1 for help"
        self.last_notice_ts = time.time()
        self.settings_dir = Path(args.settings_dir)

        if self.display_mode == "decrypt":
            self.output_columns = ["CLEAR", "DETAIL"]
        else:
            self.output_columns = list(self.freq_tokens)
        self.all_output_columns = list(dict.fromkeys(list(self.freq_tokens) + ["CLEAR", "DETAIL"]))

        self.inbound_q: "queue.Queue[InboundPacket]" = queue.Queue(maxsize=args.inbound_queue)
        self.output_q: Dict[str, "queue.Queue[RenderPacket]"] = {
            col: queue.Queue(maxsize=args.output_queue) for col in self.all_output_columns
        }
        self.history: Dict[str, deque[RenderPacket]] = {
            col: deque(maxlen=args.history) for col in self.all_output_columns
        }
        self.workers: List[threading.Thread] = []

        try:
            self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        except AttributeError:
            self.client = mqtt.Client()

        self.client.username_pw_set(args.username, args.password)
        self.client.reconnect_delay_set(min_delay=1, max_delay=20)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message

    def _detect_starting_geo_profile(self) -> str:
        if not self.geo_countries and not self.geo_circles:
            return "all"
        return "custom"

    def _compute_subscribe_topics(self) -> List[str]:
        raw = [x.strip() for x in self.args.subscribe_topic.split(",") if x.strip()]
        if raw:
            seen = set()
            topics: List[str] = []
            for topic in raw:
                if topic not in seen:
                    topics.append(topic)
                    seen.add(topic)
            return topics
        return [f"msh/{freq}/#" for freq in self.freq_tokens]

    def _set_notice(self, message: str) -> None:
        self.last_notice = message
        self.last_notice_ts = time.time()

    def _apply_geo_filter(self, mode: str, countries: Sequence[str], circles: Sequence[GeoCircle], profile_label: str) -> None:
        with self.state_lock:
            self.geo_mode = mode
            self.geo_countries = {c.upper() for c in countries}
            self.geo_circles = list(circles)
            self.geo_filter = GeoFilter(mode=mode, countries=sorted(self.geo_countries), circles=self.geo_circles)
            self.geo_profile_label = profile_label

    def _apply_geo_profile_all(self) -> None:
        self._apply_geo_filter(mode=self.geo_mode, countries=[], circles=[], profile_label="all")
        self._set_notice("Geo profile: all countries")

    def _apply_geo_profile_nearby(self, center_country: str, edge_countries_csv: str) -> None:
        edges = [x.strip() for x in edge_countries_csv.split(",") if x.strip()]
        circle = build_nearby_circle(self.geo, center_country, edges)
        if circle is None:
            self._set_notice(f"Invalid nearby profile: {center_country}->{edge_countries_csv}")
            return
        self._apply_geo_filter(mode="exclude", countries=[], circles=[circle], profile_label=f"nearby_{center_country}_{edge_countries_csv}")
        self._set_notice(f"Geo profile: exclude nearby {center_country} by {edge_countries_csv}")

    def _apply_geo_profile_continent(self, cont_code: str) -> None:
        countries = countries_for_continent(cont_code)
        if not countries:
            self._set_notice(f"Continent filter unavailable: {cont_code}")
            return
        self._apply_geo_filter(mode="include", countries=countries, circles=[], profile_label=f"include_{cont_code}")
        self._set_notice(f"Geo profile: include continent {cont_code}")

    def _toggle_geo_mode(self) -> None:
        mode = "include" if self.geo_mode == "exclude" else "exclude"
        self._apply_geo_filter(mode=mode, countries=sorted(self.geo_countries), circles=self.geo_circles, profile_label=self.geo_profile_label)
        self._set_notice(f"Geo mode: {mode}")

    def _cycle_continent(self) -> None:
        self.continent_idx = (self.continent_idx + 1) % len(CONTINENT_CYCLE)
        self._apply_geo_profile_continent(CONTINENT_CYCLE[self.continent_idx])

    def _toggle_keep_no_location(self) -> None:
        self.keep_no_location = not self.keep_no_location
        self._set_notice(f"keep_no_location={self.keep_no_location}")

    def _toggle_drop_undecipherable(self) -> None:
        self.drop_undecipherable = not self.drop_undecipherable
        self._set_notice(f"drop_undecipherable={self.drop_undecipherable}")

    @staticmethod
    def _format_channel_set(values: set[int]) -> str:
        if not values:
            return "none"
        return ",".join(str(x) for x in sorted(values))

    def _set_mesh_channel_include(self, text: str) -> None:
        values, warnings = parse_meshtastic_channel_set(text)
        if warnings:
            self._set_notice(warnings[0])
            return
        with self.state_lock:
            self.mesh_channel_include = values
        label = ",".join(str(x) for x in sorted(values)) if values else "all"
        self._set_notice(f"meshtastic channel include={label}")

    def _set_mesh_channel_exclude(self, text: str) -> None:
        values, warnings = parse_meshtastic_channel_set(text)
        if warnings:
            self._set_notice(warnings[0])
            return
        with self.state_lock:
            self.mesh_channel_exclude = values
        self._set_notice(f"meshtastic channel exclude={self._format_channel_set(values)}")

    def _format_watch_nodes(self, values: set[int], limit: int = 8) -> str:
        if not values:
            return "none"
        ordered = sorted(values)
        parts = [format_node_id(v) for v in ordered[:limit]]
        if len(ordered) > limit:
            parts.append(f"+{len(ordered) - limit}")
        return ",".join(parts)

    def _set_watch_nodes(self, text: str) -> None:
        values, warnings = parse_mesh_node_id_set(text)
        if warnings:
            self._set_notice(warnings[0])
            return
        with self.state_lock:
            self.watch_node_ids = values
        self._set_notice(f"watch_devices={self._format_watch_nodes(values)}")

    def _watch_nodes_add(self, text: str) -> None:
        values, warnings = parse_mesh_node_id_set(text)
        if warnings:
            self._set_notice(warnings[0])
            return
        if not values:
            self._set_notice("Use: watch_add !abcd1234,!01234567")
            return
        with self.state_lock:
            self.watch_node_ids.update(values)
            current = set(self.watch_node_ids)
        self._set_notice(f"watch_devices={self._format_watch_nodes(current)}")

    def _watch_nodes_remove(self, text: str) -> None:
        values, warnings = parse_mesh_node_id_set(text)
        if warnings:
            self._set_notice(warnings[0])
            return
        if not values:
            self._set_notice("Use: watch_del !abcd1234")
            return
        with self.state_lock:
            for value in values:
                self.watch_node_ids.discard(value)
            current = set(self.watch_node_ids)
        self._set_notice(f"watch_devices={self._format_watch_nodes(current)}")

    def _set_meshtastic_channel_keys(self, text: str) -> None:
        if self.meshtastic_decoder is None:
            self._set_notice("Meshtastic decoder not enabled")
            return

        raw = text.strip()
        if not raw or raw.lower() in {"none", "clear", "off"}:
            self.meshtastic_decoder.set_channel_keys({})
            self._set_notice("Meshtastic channel keys cleared")
            return

        specs = [x.strip() for x in raw.split(";") if x.strip()]
        mapping: Dict[int, List[bytes]] = {}
        for spec in specs:
            channel_idx, keys, err = parse_meshtastic_channel_key_mapping(spec)
            if err:
                self._set_notice(err)
                return
            assert channel_idx is not None
            merged = mapping.get(channel_idx, [])
            seen = set(merged)
            for key in keys:
                if key in seen:
                    continue
                merged.append(key)
                seen.add(key)
            mapping[channel_idx] = merged

        self.meshtastic_decoder.set_channel_keys(mapping)
        self._set_notice(f"Meshtastic channel keys updated ({len(mapping)} channels)")

    def _countries_for_geo_selector(self, continent: str) -> List[str]:
        cont = continent.strip().upper()
        if cont in {"", "ALL"}:
            return all_country_codes()
        countries = countries_for_continent(cont)
        if countries:
            return countries
        return all_country_codes()

    def _open_geo_selector(self) -> None:
        self.command_mode = False
        self.command_buffer = ""
        self.profile_selector_open = False
        self.profile_entries = []
        with self.state_lock:
            self.geo_selector_selected = set(self.geo_countries)
            self.geo_selector_mode = self.geo_mode
        self.geo_selector_open = True
        self.geo_selector_continent = self.geo_selector_continent if self.geo_selector_continent else "ALL"
        self.geo_selector_codes = self._countries_for_geo_selector(self.geo_selector_continent)
        self.geo_selector_codes.sort()
        self.geo_selector_index = min(self.geo_selector_index, max(0, len(self.geo_selector_codes) - 1))
        self._set_notice("Geo selector: space toggle, a all, n none, i invert, [/] continent, m mode, Enter apply")

    def _close_geo_selector(self, notice: Optional[str] = None) -> None:
        self.geo_selector_open = False
        self.geo_selector_codes = []
        self.geo_selector_index = 0
        if notice:
            self._set_notice(notice)

    def _geo_selector_set_continent(self, continent: str) -> None:
        cont = continent.strip().upper()
        options = ["ALL", *CONTINENT_CYCLE]
        if cont not in options:
            cont = "ALL"
        self.geo_selector_continent = cont
        self.geo_selector_codes = self._countries_for_geo_selector(cont)
        self.geo_selector_codes.sort()
        self.geo_selector_index = min(self.geo_selector_index, max(0, len(self.geo_selector_codes) - 1))
        self._set_notice(f"Geo selector continent={cont}")

    def _geo_selector_cycle_continent(self, step: int) -> None:
        options = ["ALL", *CONTINENT_CYCLE]
        try:
            idx = options.index(self.geo_selector_continent)
        except ValueError:
            idx = 0
        next_idx = (idx + step) % len(options)
        self._geo_selector_set_continent(options[next_idx])

    def _geo_selector_toggle_current(self) -> None:
        if not self.geo_selector_codes:
            return
        idx = max(0, min(self.geo_selector_index, len(self.geo_selector_codes) - 1))
        code = self.geo_selector_codes[idx]
        if code in self.geo_selector_selected:
            self.geo_selector_selected.discard(code)
        else:
            self.geo_selector_selected.add(code)

    def _geo_selector_select_all_visible(self) -> None:
        self.geo_selector_selected.update(self.geo_selector_codes)
        self._set_notice(f"Geo selector selected {len(self.geo_selector_selected)} countries")

    def _geo_selector_select_none_visible(self) -> None:
        for code in self.geo_selector_codes:
            self.geo_selector_selected.discard(code)
        self._set_notice(f"Geo selector selected {len(self.geo_selector_selected)} countries")

    def _geo_selector_invert_visible(self) -> None:
        for code in self.geo_selector_codes:
            if code in self.geo_selector_selected:
                self.geo_selector_selected.discard(code)
            else:
                self.geo_selector_selected.add(code)
        self._set_notice(f"Geo selector selected {len(self.geo_selector_selected)} countries")

    def _geo_selector_toggle_mode(self) -> None:
        self.geo_selector_mode = "include" if self.geo_selector_mode == "exclude" else "exclude"
        self._set_notice(f"Geo selector mode={self.geo_selector_mode}")

    def _apply_geo_selector(self) -> None:
        with self.state_lock:
            circles = list(self.geo_circles)
        self._apply_geo_filter(
            mode=self.geo_selector_mode,
            countries=sorted(self.geo_selector_selected),
            circles=circles,
            profile_label="custom",
        )
        self._close_geo_selector(
            f"Geo countries applied ({len(self.geo_selector_selected)}) mode={self.geo_selector_mode}"
        )

    def _build_geo_selector_panel(self, max_visible: int) -> Panel:
        rows: List[Text] = []
        rows.append(
            Text(
                f"mode={self.geo_selector_mode} | continent={self.geo_selector_continent} | selected={len(self.geo_selector_selected)}",
                style="bold cyan",
            )
        )

        if not self.geo_selector_codes:
            rows.append(Text("No country list available", style="yellow"))
            rows.append(Text("Esc close", style="dim"))
            return Panel(Group(*rows), title="Geo Countries", border_style="cyan")

        total = len(self.geo_selector_codes)
        idx = max(0, min(self.geo_selector_index, total - 1))
        max_visible = max(6, max_visible)
        start = 0
        if total > max_visible:
            start = max(0, min(idx - (max_visible // 2), total - max_visible))
        end = min(total, start + max_visible)

        for i in range(start, end):
            code = self.geo_selector_codes[i]
            checked = code in self.geo_selector_selected
            marker = "[x]" if checked else "[ ]"
            label = country_label(code)
            prefix = "> " if i == idx else "  "
            style = "bold black on cyan" if i == idx else ("green" if checked else "white")
            rows.append(Text(f"{prefix}{marker} {code:<2} {label}", style=style))

        rows.append(Text(f"showing {start + 1}-{end} of {total}", style="dim"))
        rows.append(
            Text(
                "space toggle | a all | n none | i invert | [ or ] or / continent | m mode | Enter apply | Esc close",
                style="dim",
            )
        )
        return Panel(Group(*rows), title="Geo Countries", border_style="cyan")

    def _set_display_mode(self, mode: str) -> None:
        value = mode.strip().lower()
        if value not in {"frequency", "decrypt"}:
            self._set_notice("Use: display frequency|decrypt")
            return
        self.display_mode = value
        if self.display_mode == "decrypt":
            self.output_columns = ["CLEAR", "DETAIL"]
        else:
            self.output_columns = list(self.freq_tokens)
        self._set_notice(f"display_mode={self.display_mode}")

    def _parse_topic_list(self, text: str) -> List[str]:
        raw = text.strip()
        if not raw:
            return []
        lowered = raw.lower()
        if lowered in {"auto", "default"}:
            return [f"msh/{freq}/#" for freq in self.freq_tokens]
        seen = set()
        topics: List[str] = []
        for topic in [x.strip() for x in raw.split(",") if x.strip()]:
            if topic in seen:
                continue
            seen.add(topic)
            topics.append(topic)
        return topics

    def _set_subscribe_topics(self, text: str) -> None:
        topics = self._parse_topic_list(text)
        if not topics:
            self._set_notice("Use: subscribe msh/EU_868/# or subscribe auto")
            return

        old_topics = list(self.subscribe_topics)
        old_set = set(old_topics)
        new_set = set(topics)
        removed = sorted(old_set - new_set)
        added = sorted(new_set - old_set)
        subscribe_errors = 0
        unsubscribe_errors = 0

        for topic in removed:
            try:
                self.client.unsubscribe(topic)
            except Exception:
                unsubscribe_errors += 1

        for topic in added:
            try:
                self.client.subscribe(topic, qos=self.args.qos)
            except Exception:
                subscribe_errors += 1

        self.subscribe_topics = topics
        self.args.subscribe_topic = ",".join(topics)
        if subscribe_errors:
            self.counters.inc("subscribe_errors", subscribe_errors)
        if unsubscribe_errors:
            self.counters.inc("unsubscribe_errors", unsubscribe_errors)

        self._set_notice(
            f"subscribe topics={len(topics)} (added={len(added)} removed={len(removed)} "
            f"sub_err={subscribe_errors} unsub_err={unsubscribe_errors})"
        )

    def _resolve_settings_path(self, name: str) -> Path:
        value = name.strip()
        if not value:
            value = "default"
        path = Path(value)
        if path.suffix.lower() != ".json":
            path = path.with_suffix(".json")
        if not path.is_absolute() and path.parent == Path("."):
            path = self.settings_dir / path.name
        return path

    def _snapshot_settings(self) -> Dict[str, Any]:
        with self.state_lock:
            data: Dict[str, Any] = {
                "version": 1,
                "display_mode": self.display_mode,
                "subscribe_topics": list(self.subscribe_topics),
                "geo_mode": self.geo_mode,
                "geo_countries": sorted(self.geo_countries),
                "geo_circles": [
                    {
                        "label": c.label,
                        "lat": c.lat,
                        "lon": c.lon,
                        "radius_km": c.radius_km,
                    }
                    for c in self.geo_circles
                ],
                "drop_undecipherable": self.drop_undecipherable,
                "keep_no_location": self.keep_no_location,
                "watch_devices": [format_node_id(v) for v in sorted(self.watch_node_ids)],
                "type_whitelist": sorted(self.type_whitelist),
                "type_blacklist": sorted(self.type_blacklist),
                "topic_whitelist": sorted(self.topic_whitelist),
                "topic_blacklist": sorted(self.topic_blacklist),
                "detail_types": sorted(self.detail_types),
                "detail_min_interval_ms": int(self.detail_min_interval_sec * 1000),
                "meshtastic_channel_include": sorted(self.mesh_channel_include),
                "meshtastic_channel_exclude": sorted(self.mesh_channel_exclude),
            }
        if self.meshtastic_decoder is not None:
            channel_keys = self.meshtastic_decoder.channel_keys_snapshot()
            if channel_keys:
                data["meshtastic_channel_keys"] = {
                    str(channel_idx): [base64.b64encode(key).decode("ascii") for key in keys]
                    for channel_idx, keys in channel_keys.items()
                }
        if self.meshtastic_decoder is not None and self.key_profiles:
            label, _ = self.key_profiles[self.active_key_profile_idx]
            data["key_profile"] = label
        return data

    def _save_settings(self, name: str) -> None:
        path = self._resolve_settings_path(name)
        payload = self._snapshot_settings()
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
        except Exception as exc:
            self._set_notice(f"save failed: {exc}")
            return
        self._set_notice(f"settings saved: {path}")

    def _load_settings(self, name: str) -> None:
        path = self._resolve_settings_path(name)
        if not path.exists():
            self._set_notice(f"settings not found: {path}")
            return
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            self._set_notice(f"load failed: {exc}")
            return
        if not isinstance(data, dict):
            self._set_notice("invalid settings format")
            return

        display_mode = str(data.get("display_mode", "")).lower().strip()
        if display_mode in {"frequency", "decrypt"}:
            self._set_display_mode(display_mode)

        subscribe_topics = data.get("subscribe_topics")
        if isinstance(subscribe_topics, list):
            topics = [str(x).strip() for x in subscribe_topics if str(x).strip()]
            if topics:
                self._set_subscribe_topics(",".join(topics))

        if "drop_undecipherable" in data:
            self.drop_undecipherable = bool(data.get("drop_undecipherable"))
        if "keep_no_location" in data:
            self.keep_no_location = bool(data.get("keep_no_location"))

        loaded_watch: set[int] = set()
        raw_watch = data.get("watch_devices", [])
        if isinstance(raw_watch, str):
            watch_tokens = [x.strip() for x in re.split(r"[,\s;]+", raw_watch) if x.strip()]
        elif isinstance(raw_watch, list):
            watch_tokens = [str(x).strip() for x in raw_watch if str(x).strip()]
        else:
            watch_tokens = []
        for token in watch_tokens:
            parsed = parse_mesh_node_id(str(token))
            if parsed is not None:
                loaded_watch.add(parsed)
        with self.state_lock:
            self.watch_node_ids = loaded_watch

        loaded_geo_mode = str(data.get("geo_mode", "")).strip().lower()
        if loaded_geo_mode not in {"include", "exclude"}:
            loaded_geo_mode = self.geo_mode

        loaded_geo_countries: List[str] = []
        for token in data.get("geo_countries", []):
            code = resolve_country_code(str(token))
            if code:
                loaded_geo_countries.append(code)

        loaded_geo_circles: List[GeoCircle] = []
        raw_circles = data.get("geo_circles", [])
        if isinstance(raw_circles, list):
            for item in raw_circles:
                if not isinstance(item, dict):
                    continue
                try:
                    lat = float(item.get("lat"))
                    lon = float(item.get("lon"))
                    radius = float(item.get("radius_km"))
                except Exception:
                    continue
                if radius <= 0:
                    continue
                label = str(item.get("label", f"center({lat:.3f},{lon:.3f})/{radius:.0f}km"))
                loaded_geo_circles.append(GeoCircle(label=label, lat=lat, lon=lon, radius_km=radius))

        self._apply_geo_filter(
            mode=loaded_geo_mode,
            countries=loaded_geo_countries,
            circles=loaded_geo_circles,
            profile_label="custom",
        )

        with self.state_lock:
            self.type_whitelist = {str(x).upper() for x in data.get("type_whitelist", []) if str(x).strip()}
            self.type_blacklist = {str(x).upper() for x in data.get("type_blacklist", []) if str(x).strip()}
            self.topic_whitelist = {str(x).upper() for x in data.get("topic_whitelist", []) if str(x).strip()}
            self.topic_blacklist = {str(x).upper() for x in data.get("topic_blacklist", []) if str(x).strip()}

            include_values = set()
            for x in data.get("meshtastic_channel_include", []):
                try:
                    i = int(x)
                except Exception:
                    continue
                if 0 <= i <= 255:
                    include_values.add(i)
            self.mesh_channel_include = include_values

            exclude_values = set()
            for x in data.get("meshtastic_channel_exclude", []):
                try:
                    i = int(x)
                except Exception:
                    continue
                if 0 <= i <= 255:
                    exclude_values.add(i)
            self.mesh_channel_exclude = exclude_values

        detail_types = data.get("detail_types", [])
        if isinstance(detail_types, list):
            self.detail_types = {str(x).upper() for x in detail_types if str(x).strip()}
        detail_ms = data.get("detail_min_interval_ms")
        try:
            if detail_ms is not None:
                self.detail_min_interval_sec = max(0.0, int(detail_ms) / 1000.0)
        except Exception:
            pass

        if self.meshtastic_decoder is not None:
            ch_keys_obj = data.get("meshtastic_channel_keys")
            if isinstance(ch_keys_obj, dict):
                mapping: Dict[int, List[bytes]] = {}
                for raw_idx, raw_keys in ch_keys_obj.items():
                    try:
                        channel_idx = int(raw_idx)
                    except Exception:
                        continue
                    if channel_idx < 0 or channel_idx > 255:
                        continue
                    if not isinstance(raw_keys, list):
                        continue
                    keys: List[bytes] = []
                    seen = set()
                    for token in raw_keys:
                        key_bytes = normalize_meshtastic_key(str(token))
                        if key_bytes is None or key_bytes in seen:
                            continue
                        seen.add(key_bytes)
                        keys.append(key_bytes)
                    if keys:
                        mapping[channel_idx] = keys
                self.meshtastic_decoder.set_channel_keys(mapping)

            if self.key_profiles:
                key_profile = str(data.get("key_profile", "")).strip().lower()
                if key_profile:
                    for idx, (label, _) in enumerate(self.key_profiles):
                        if label.lower() == key_profile:
                            self._apply_key_profile(idx, announce=False)
                            break

        self._set_notice(f"settings loaded: {path}")

    def _build_profile_entries(self) -> List[Tuple[str, str, Callable[[], None]]]:
        entries: List[Tuple[str, str, Callable[[], None]]] = [
            ("geo_all", "Geo: All countries", self._apply_geo_profile_all),
            ("geo_cont_eu", "Geo: Include continent EU", lambda: self._apply_geo_profile_continent("EU")),
            ("geo_cont_as", "Geo: Include continent AS", lambda: self._apply_geo_profile_continent("AS")),
            ("geo_cont_af", "Geo: Include continent AF", lambda: self._apply_geo_profile_continent("AF")),
            ("geo_cont_na", "Geo: Include continent NA", lambda: self._apply_geo_profile_continent("NA")),
            ("geo_cont_sa", "Geo: Include continent SA", lambda: self._apply_geo_profile_continent("SA")),
            ("geo_cont_oc", "Geo: Include continent OC", lambda: self._apply_geo_profile_continent("OC")),
            ("geo_toggle_mode", "Geo: Toggle mode include/exclude", self._toggle_geo_mode),
            ("geo_selector", "Geo: Open country selector popup", self._open_geo_selector),
            ("ui_display_decrypt", "UI: display decrypt (CLEAR/DETAIL)", lambda: self._set_display_mode("decrypt")),
            ("ui_display_frequency", "UI: display frequency columns", lambda: self._set_display_mode("frequency")),
            ("sub_eu868", "MQTT: subscribe msh/EU_868/#", lambda: self._set_subscribe_topics("msh/EU_868/#")),
            ("sub_auto", "MQTT: subscribe auto by freq", lambda: self._set_subscribe_topics("auto")),
            ("opt_keep_no_loc", "Packets: Toggle keep_no_location", self._toggle_keep_no_location),
            ("opt_drop_enc", "Packets: Toggle drop_undecipherable", self._toggle_drop_undecipherable),
            ("mesh_channel_0", "Mesh: include channel 0 only", lambda: self._set_mesh_channel_include("0")),
            ("mesh_channel_all", "Mesh: clear channel include filter", lambda: self._set_mesh_channel_include("all")),
        ]

        if self.meshtastic_decoder is not None and self.key_profiles:
            entries.append(("keys_cycle", "Keys: Cycle to next profile", self._cycle_key_profile))
            for idx, (label, keys) in enumerate(self.key_profiles):
                entries.append(
                    (
                        f"keys_{label}",
                        f"Keys: Use profile {label} ({len(keys)} loaded)",
                        lambda idx=idx: self._apply_key_profile(idx),
                    )
                )
        return entries

    def _open_profile_selector(self) -> None:
        self.command_mode = False
        self.command_buffer = ""
        self.geo_selector_open = False
        self.geo_selector_codes = []
        self.profile_entries = self._build_profile_entries()
        if not self.profile_entries:
            self._set_notice("No profiles available")
            self.profile_selector_open = False
            return
        self.profile_selector_open = True
        self.profile_selector_index = min(self.profile_selector_index, len(self.profile_entries) - 1)
        self._set_notice("Profiles: j/k move, Enter apply, p/esc close")

    def _close_profile_selector(self, notice: Optional[str] = None) -> None:
        self.profile_selector_open = False
        self.profile_entries = []
        self.profile_selector_index = 0
        if notice:
            self._set_notice(notice)

    def _apply_profile_selector_entry(self) -> None:
        if not self.profile_entries:
            self._close_profile_selector("No profiles available")
            return
        idx = max(0, min(self.profile_selector_index, len(self.profile_entries) - 1))
        _, label, action = self.profile_entries[idx]
        try:
            action()
        except Exception:
            self._set_notice(f"Profile apply failed: {label}")
        self._close_profile_selector()

    def _build_profile_selector_panel(self, max_visible: int) -> Panel:
        rows: List[Text] = []
        if not self.profile_entries:
            rows.append(Text("No profile entries available", style="dim"))
            return Panel(Group(*rows), title="Profiles", border_style="cyan")

        total = len(self.profile_entries)
        idx = max(0, min(self.profile_selector_index, total - 1))
        max_visible = max(4, max_visible)
        start = 0
        if total > max_visible:
            start = max(0, min(idx - (max_visible // 2), total - max_visible))
        end = min(total, start + max_visible)

        for i in range(start, end):
            _, label, _ = self.profile_entries[i]
            prefix = "> " if i == idx else "  "
            style = "bold black on cyan" if i == idx else "white"
            rows.append(Text(f"{prefix}{i + 1:02d}. {label}", style=style))

        rows.append(Text(f"showing {start + 1}-{end} of {total}", style="dim"))
        rows.append(Text("j/k move | Enter apply | p or Esc close", style="dim"))
        return Panel(Group(*rows), title="Profiles", border_style="cyan")

    def _apply_key_profile(self, idx: int, announce: bool = True) -> None:
        if self.meshtastic_decoder is None or not self.key_profiles:
            return
        self.active_key_profile_idx = idx % len(self.key_profiles)
        label, keys = self.key_profiles[self.active_key_profile_idx]
        self.meshtastic_decoder.set_keys(keys)
        if announce:
            self._set_notice(f"Decoder keys: {label} ({len(keys)} keys)")

    def _cycle_key_profile(self) -> None:
        if self.meshtastic_decoder is None or not self.key_profiles:
            self._set_notice("No Meshtastic key profiles available")
            return
        self._apply_key_profile(self.active_key_profile_idx + 1)

    def _set_countries_from_text(self, text: str) -> None:
        tokens = [x.strip() for x in text.split(",") if x.strip()]
        countries: List[str] = []
        for token in tokens:
            code = resolve_country_code(token)
            if code:
                countries.append(code)
        if not countries:
            self._set_notice("No valid countries found")
            return
        self._apply_geo_filter(mode=self.geo_mode, countries=countries, circles=self.geo_circles, profile_label="custom")
        self._set_notice("Geo countries updated")

    def _set_circles_from_text(self, text: str) -> None:
        circles: List[GeoCircle] = []
        parts = [x.strip() for x in text.split(";") if x.strip()]
        for part in parts:
            circle = parse_center_radius(part)
            if circle:
                circles.append(circle)
        if not circles:
            self._set_notice("No valid circles found")
            return
        self._apply_geo_filter(mode=self.geo_mode, countries=sorted(self.geo_countries), circles=circles, profile_label="custom")
        self._set_notice(f"Geo circles updated ({len(circles)})")

    def _execute_command(self, cmd_line: str) -> None:
        line = cmd_line.strip()
        if not line:
            return
        parts = line.split(maxsplit=1)
        cmd = parts[0].lower()
        arg = parts[1] if len(parts) > 1 else ""

        if cmd in {"all", "reset"}:
            self._apply_geo_profile_all()
        elif cmd == "nearby":
            values = [x for x in arg.replace(",", " ").split() if x]
            if len(values) < 2:
                self._set_notice("Use: nearby CENTER EDGE[,EDGE2]")
                return
            center = values[0]
            edge = ",".join(values[1:])
            self._apply_geo_profile_nearby(center, edge)
        elif cmd == "continent":
            code = continent_code(arg)
            if not code:
                self._set_notice("Use: continent EU|AS|AF|NA|SA|OC")
                return
            self._apply_geo_profile_continent(code)
        elif cmd == "countries":
            self._set_countries_from_text(arg)
        elif cmd == "circles":
            self._set_circles_from_text(arg)
        elif cmd == "mode":
            mode = arg.strip().lower()
            if mode not in {"include", "exclude"}:
                self._set_notice("Use: mode include|exclude")
                return
            self._apply_geo_filter(mode=mode, countries=sorted(self.geo_countries), circles=self.geo_circles, profile_label=self.geo_profile_label)
            self._set_notice(f"Geo mode: {mode}")
        elif cmd == "keys":
            if self.meshtastic_decoder is None or not self.key_profiles:
                self._set_notice("No key profiles available")
                return
            selector = arg.strip().lower()
            if selector == "next":
                self._cycle_key_profile()
                return
            for idx, (label, _) in enumerate(self.key_profiles):
                if label.lower() == selector:
                    self._apply_key_profile(idx)
                    return
            self._set_notice("Unknown key profile")
        elif cmd in {"display", "mode_display"}:
            self._set_display_mode(arg)
        elif cmd in {"subscribe", "sub"}:
            self._set_subscribe_topics(arg)
        elif cmd == "save":
            self._save_settings(arg)
        elif cmd == "load":
            self._load_settings(arg)
        elif cmd in {"watch", "watch_devices"}:
            if not arg.strip():
                with self.state_lock:
                    current = set(self.watch_node_ids)
                self._set_notice(f"watch_devices={self._format_watch_nodes(current)}")
                return
            self._set_watch_nodes(arg)
        elif cmd in {"watch_add", "watch+"}:
            self._watch_nodes_add(arg)
        elif cmd in {"watch_del", "watch_remove", "watch-"}:
            self._watch_nodes_remove(arg)
        elif cmd in {"watch_clear", "unwatch", "watch_none"}:
            self._set_watch_nodes("none")
        elif cmd in {"geo_ui", "countries_ui", "geo_popup"}:
            self._open_geo_selector()
        elif cmd in {"channels", "mesh_channels"}:
            value = arg.strip()
            if not value:
                self._set_notice("Use: channels 0,1 or channels all")
                return
            self._set_mesh_channel_include(value)
        elif cmd in {"drop_channels", "mesh_drop_channels"}:
            value = arg.strip()
            if not value:
                self._set_notice("Use: drop_channels 1,2 or drop_channels none")
                return
            self._set_mesh_channel_exclude(value)
        elif cmd in {"channel_keys", "mesh_channel_keys"}:
            value = arg.strip()
            if not value:
                self._set_notice("Use: channel_keys 0:default|simple2;1:base64:...")
                return
            self._set_meshtastic_channel_keys(value)
        elif cmd == "types":
            value = arg.strip()
            if not value or value.lower() == "all":
                with self.state_lock:
                    self.type_whitelist = set()
                    self.type_blacklist = set()
                self._set_notice("Type filters cleared")
                return
            allow = {x.strip().upper() for x in value.split(",") if x.strip()}
            with self.state_lock:
                self.type_whitelist = allow
                self.type_blacklist = set()
            self._set_notice(f"Type whitelist set ({len(allow)})")
        elif cmd == "topics":
            value = arg.strip()
            if not value or value.lower() == "all":
                with self.state_lock:
                    self.topic_whitelist = set()
                    self.topic_blacklist = set()
                self._set_notice("Topic filters cleared")
                return
            allow_topics = {x.strip().upper() for x in value.split(",") if x.strip()}
            with self.state_lock:
                self.topic_whitelist = allow_topics
                self.topic_blacklist = set()
            self._set_notice(f"Topic whitelist set ({len(allow_topics)})")
        elif cmd == "drop_types":
            value = arg.strip()
            if not value or value.lower() == "none":
                with self.state_lock:
                    self.type_blacklist = set()
                self._set_notice("Type blacklist cleared")
                return
            deny = {x.strip().upper() for x in value.split(",") if x.strip()}
            with self.state_lock:
                self.type_blacklist = deny
            self._set_notice(f"Type blacklist set ({len(deny)})")
        elif cmd == "drop_topics":
            value = arg.strip()
            if not value or value.lower() == "none":
                with self.state_lock:
                    self.topic_blacklist = set()
                self._set_notice("Topic blacklist cleared")
                return
            deny_topics = {x.strip().upper() for x in value.split(",") if x.strip()}
            with self.state_lock:
                self.topic_blacklist = deny_topics
            self._set_notice(f"Topic blacklist set ({len(deny_topics)})")
        elif cmd == "detail_types":
            value = arg.strip()
            if not value or value.lower() == "all":
                self.detail_types = set()
                self._set_notice("Detail types cleared (all parsed types)")
                return
            self.detail_types = {x.strip().upper() for x in value.split(",") if x.strip()}
            self._set_notice(f"Detail types set ({len(self.detail_types)})")
        elif cmd == "detail_ms":
            try:
                ms = int(arg.strip())
            except Exception:
                self._set_notice("Use: detail_ms <milliseconds>")
                return
            self.detail_min_interval_sec = max(0.0, ms / 1000.0)
            self._set_notice(f"detail_min_interval_ms={ms}")
        elif cmd == "dropenc":
            value = arg.strip().lower()
            if value in {"on", "1", "true", "yes"}:
                self.drop_undecipherable = True
            elif value in {"off", "0", "false", "no"}:
                self.drop_undecipherable = False
            else:
                self.drop_undecipherable = not self.drop_undecipherable
            self._set_notice(f"drop_undecipherable={self.drop_undecipherable}")
        elif cmd == "help":
            self.show_help = True
            self._set_notice("Help enabled")
        else:
            self._set_notice("Unknown command")

    def _on_keypress(self, ch: str) -> None:
        if self.command_mode:
            if ch in ("\r", "\n"):
                cmd = self.command_buffer
                self.command_buffer = ""
                self.command_mode = False
                self._execute_command(cmd)
                return
            if ch in ("\x1b",):
                self.command_mode = False
                self.command_buffer = ""
                self._set_notice("Command canceled")
                return
            if ch in ("\x7f", "\b"):
                self.command_buffer = self.command_buffer[:-1]
                return
            if ch == "\t":
                return
            if ch.isprintable():
                self.command_buffer += ch
            return

        if self.geo_selector_open:
            if ch in ("c", "C", "\x1b"):
                self._close_geo_selector("Geo selector closed")
                return
            if ch in ("\r", "\n"):
                self._apply_geo_selector()
                return
            if ch in ("j", "J", "KEY_DOWN"):
                if self.geo_selector_codes:
                    self.geo_selector_index = (self.geo_selector_index + 1) % len(self.geo_selector_codes)
                return
            if ch in ("k", "K", "KEY_UP"):
                if self.geo_selector_codes:
                    self.geo_selector_index = (self.geo_selector_index - 1) % len(self.geo_selector_codes)
                return
            if ch in ("g",):
                self.geo_selector_index = 0
                return
            if ch in ("G",) and self.geo_selector_codes:
                self.geo_selector_index = len(self.geo_selector_codes) - 1
                return
            if ch == " ":
                self._geo_selector_toggle_current()
                return
            if ch in ("a", "A"):
                self._geo_selector_select_all_visible()
                return
            if ch in ("n", "N"):
                self._geo_selector_select_none_visible()
                return
            if ch in ("i", "I"):
                self._geo_selector_invert_visible()
                return
            if ch in ("m", "M"):
                self._geo_selector_toggle_mode()
                return
            if ch in ("[", "h", "H", "KEY_LEFT", "\\"):
                self._geo_selector_cycle_continent(-1)
                return
            if ch in ("]", "/", "?", "KEY_RIGHT"):
                self._geo_selector_cycle_continent(1)
                return
            if ch == "1":
                self._geo_selector_set_continent("ALL")
                return
            if ch == "2":
                self._geo_selector_set_continent("EU")
                return
            if ch == "3":
                self._geo_selector_set_continent("AS")
                return
            if ch == "4":
                self._geo_selector_set_continent("AF")
                return
            if ch == "5":
                self._geo_selector_set_continent("NA")
                return
            if ch == "6":
                self._geo_selector_set_continent("SA")
                return
            if ch == "7":
                self._geo_selector_set_continent("OC")
                return
            return

        if self.profile_selector_open:
            if ch in ("p", "P", "\x1b"):
                self._close_profile_selector("Profiles closed")
                return
            if ch in ("\r", "\n"):
                self._apply_profile_selector_entry()
                return
            if ch in ("j", "J", "KEY_DOWN"):
                if self.profile_entries:
                    self.profile_selector_index = (self.profile_selector_index + 1) % len(self.profile_entries)
                return
            if ch in ("k", "K", "KEY_UP"):
                if self.profile_entries:
                    self.profile_selector_index = (self.profile_selector_index - 1) % len(self.profile_entries)
                return
            if ch == "g":
                self.profile_selector_index = 0
                return
            if ch == "G" and self.profile_entries:
                self.profile_selector_index = len(self.profile_entries) - 1
                return
            return

        if ch in ("q", "Q", "0"):
            self.stop_event.set()
            return
        if ch in ("1", "?"):
            self.show_help = not self.show_help
            return
        if ch == "2":
            self._apply_geo_profile_all()
            return
        if ch == "3":
            self._open_geo_selector()
            return
        if ch == "4":
            self._apply_geo_profile_continent("EU")
            return
        if ch == "5":
            self._apply_geo_profile_continent("AS")
            return
        if ch == "6":
            self._toggle_geo_mode()
            return
        if ch == "7":
            self._cycle_key_profile()
            return
        if ch == "8":
            self.pause_scrolling = not self.pause_scrolling
            self._set_notice("Scrolling paused" if self.pause_scrolling else "Scrolling resumed")
            return
        if ch == "9":
            self._cycle_continent()
            return
        if ch in ("c", "C"):
            self._open_geo_selector()
            return
        if ch in ("p", "P"):
            self._open_profile_selector()
            return
        if ch == ":":
            self.command_mode = True
            self.profile_selector_open = False
            self.profile_entries = []
            self.geo_selector_open = False
            self.geo_selector_codes = []
            self.command_buffer = ""
            self._set_notice("Command mode")
            return
        if ch in ("k", "K"):
            self._cycle_key_profile()
            return
        if ch in ("m", "M"):
            self._toggle_geo_mode()
            return
        if ch in ("l", "L"):
            self._toggle_keep_no_location()
            return
        if ch in ("u", "U"):
            self._toggle_drop_undecipherable()
            return
        if ch in ("w", "W"):
            self.command_mode = True
            self.profile_selector_open = False
            self.profile_entries = []
            self.geo_selector_open = False
            self.geo_selector_codes = []
            self.command_buffer = "watch "
            self._set_notice("Command mode: watch devices (!id,!id2)")
            return

    def _drain_keyboard(self) -> None:
        drained = 0
        while drained < 64:
            try:
                ch = self.keyboard_q.get_nowait()
            except queue.Empty:
                break
            self._on_keypress(ch)
            drained += 1

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any = None,
    ) -> None:
        self.counters.inc("connect_ok")
        for topic in self.subscribe_topics:
            try:
                client.subscribe(topic, qos=self.args.qos)
            except Exception:
                self.counters.inc("subscribe_errors")

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        disconnect_flags: Any,
        reason_code: Any,
        properties: Any = None,
    ) -> None:
        self.counters.inc("disconnects")

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        self.counters.inc("rx_total")
        packet = InboundPacket(ts=time.time(), topic=msg.topic, payload=msg.payload)
        try:
            self.inbound_q.put_nowait(packet)
        except queue.Full:
            self.counters.inc("drop_inbound_queue")

    def _decode_packet(self, packet: InboundPacket, frequency: str) -> Optional[DecodedPacket]:
        for decoder in self.decoders:
            try:
                decoded = decoder.decode(packet, frequency)
            except Exception:
                self.counters.inc("decoder_errors")
                continue
            if decoded is not None:
                return decoded
        return None

    def _process_packet(self, packet: InboundPacket) -> Optional[RenderPacket]:
        frequency = detect_frequency(packet.topic, self.freq_tokens)
        if frequency is None:
            self.counters.inc("drop_other_topic")
            return None

        topic_upper = packet.topic.upper()
        if self.topic_whitelist and not any(token in topic_upper for token in self.topic_whitelist):
            self.counters.inc("drop_topic_not_whitelisted")
            return None
        if self.topic_blacklist and any(token in topic_upper for token in self.topic_blacklist):
            self.counters.inc("drop_topic_blacklisted")
            return None

        decoded = self._decode_packet(packet, frequency)
        if decoded is None:
            self.counters.inc("drop_decode_fail")
            return None

        if decoded.decoder == "meshtastic":
            channel_idx = decoded.channel_idx
            with self.state_lock:
                include_channels = set(self.mesh_channel_include)
                exclude_channels = set(self.mesh_channel_exclude)
            if include_channels and channel_idx not in include_channels:
                self.counters.inc("drop_mesh_channel_not_included")
                return None
            if exclude_channels and channel_idx in exclude_channels:
                self.counters.inc("drop_mesh_channel_excluded")
                return None

        with self.state_lock:
            watched_nodes = set(self.watch_node_ids)
        watch_hit_src = decoded.node_id > 0 and decoded.node_id in watched_nodes
        watch_hit_dst = decoded.target_id > 0 and decoded.target_id in watched_nodes
        watch_hit = watch_hit_src or watch_hit_dst
        if watch_hit_src:
            self.counters.inc("watch_src_hits")
        if watch_hit_dst:
            self.counters.inc("watch_dst_hits")
        if watch_hit:
            self.counters.inc("watch_hits")

        if self.drop_undecipherable and decoded.msg_type == "ENCRYPTED" and not watch_hit:
            self.counters.inc("drop_undecryptable")
            return None

        msg_type_upper = decoded.msg_type.upper()
        if msg_type_upper == "POSITION_APP":
            self.counters.inc("decoded_position")
        elif msg_type_upper == "TEXT_MESSAGE_APP":
            self.counters.inc("decoded_text")
        elif msg_type_upper == "NODEINFO_APP":
            self.counters.inc("decoded_nodeinfo")
        elif msg_type_upper == "TELEMETRY_APP":
            self.counters.inc("decoded_telemetry")
        elif msg_type_upper == "ENCRYPTED":
            self.counters.inc("decoded_encrypted")
        else:
            self.counters.inc("decoded_other")

        with self.state_lock:
            allow = set(self.type_whitelist)
            deny = set(self.type_blacklist)
        if allow and msg_type_upper not in allow:
            self.counters.inc("drop_type_not_whitelisted")
            return None
        if deny and msg_type_upper in deny:
            self.counters.inc("drop_type_blacklisted")
            return None

        node_id = decoded.node_id
        lat = decoded.lat
        lon = decoded.lon
        cached_country: Optional[str] = None
        if node_id > 0 and (lat is None or lon is None):
            self.counters.inc("node_cache_lookups")
            ctx = self.node_context_cache.get(node_id)
            if ctx is not None:
                lat = ctx.lat
                lon = ctx.lon
                cached_country = ctx.country
                self.counters.inc("node_cache_hits")
            else:
                self.counters.inc("node_cache_misses")

        if lat is None or lon is None:
            if not self.keep_no_location:
                self.counters.inc("drop_no_location")
                return None
            country = "??"
        else:
            if cached_country and cached_country != "??":
                country = cached_country
            else:
                country = self.geo.country_code(lat, lon)
            if node_id > 0 and country != "??":
                self.node_context_cache.set(node_id=node_id, lat=lat, lon=lon, country=country, ts=decoded.ts)

        with self.state_lock:
            geo_filter = self.geo_filter
        keep, reason = geo_filter.evaluate(lat, lon, country)
        if not keep:
            self.counters.inc(reason or "drop_geo_filter")
            return None

        if msg_type_upper == "POSITION_APP":
            self.counters.inc("accepted_position")
        elif msg_type_upper == "TEXT_MESSAGE_APP":
            self.counters.inc("accepted_text")
        elif msg_type_upper == "NODEINFO_APP":
            self.counters.inc("accepted_nodeinfo")
        elif msg_type_upper == "TELEMETRY_APP":
            self.counters.inc("accepted_telemetry")
        elif msg_type_upper == "ENCRYPTED":
            self.counters.inc("accepted_encrypted")
        else:
            self.counters.inc("accepted_other")

        return RenderPacket(
            ts=decoded.ts,
            topic=decoded.topic,
            frequency=decoded.frequency,
            decoder=decoded.decoder,
            msg_type=decoded.msg_type,
            summary=decoded.summary,
            detail=decoded.detail,
            source=decoded.source,
            node_id=node_id,
            target_id=decoded.target_id,
            country=country,
            lat=lat,
            lon=lon,
            parsed_ok=decoded.parsed_ok,
            channel_idx=decoded.channel_idx,
            channel_id=decoded.channel_id,
            watch_hit=watch_hit,
        )

    def _is_detail_candidate(self, pkt: RenderPacket) -> bool:
        if not pkt.parsed_ok:
            return False
        msg_type = pkt.msg_type.upper()
        if self.detail_types and msg_type not in self.detail_types:
            return False
        key = (pkt.source, msg_type)
        now = time.time()
        with self._detail_lock:
            last = self._detail_last_emit.get(key, 0.0)
            if now - last < self.detail_min_interval_sec:
                return False
            self._detail_last_emit[key] = now
            if len(self._detail_last_emit) > 300_000:
                # Keep this map bounded on very long runs.
                for _ in range(50_000):
                    self._detail_last_emit.pop(next(iter(self._detail_last_emit)))
            return True

    def _output_columns_for(self, pkt: RenderPacket) -> List[str]:
        if self.display_mode == "decrypt":
            if pkt.msg_type == "ENCRYPTED":
                return ["DETAIL"] if pkt.watch_hit else []
            cols = ["CLEAR"]
            if pkt.watch_hit or self._is_detail_candidate(pkt):
                cols.append("DETAIL")
            return cols
        return [pkt.frequency]

    def _worker_loop(self, worker_id: int) -> None:
        while not self.stop_event.is_set():
            try:
                packet = self.inbound_q.get(timeout=0.25)
            except queue.Empty:
                continue

            try:
                processed = self._process_packet(packet)
                if processed is None:
                    continue
                cols = self._output_columns_for(processed)
                if not cols:
                    self.counters.inc("drop_display_mode")
                    continue
                accepted_once = False
                for col in cols:
                    out_q = self.output_q[col]
                    try:
                        out_q.put_nowait(processed)
                        accepted_once = True
                    except queue.Full:
                        self.counters.inc("drop_output_queue")
                if accepted_once:
                    self.counters.inc("accepted")
            except Exception:
                self.counters.inc("worker_errors")
            finally:
                self.inbound_q.task_done()

    def _build_column_panel(self, column_name: str, rows: Sequence[RenderPacket], max_rows: int) -> Panel:
        table = Table(expand=True, box=box.SIMPLE_HEAVY, show_edge=False, pad_edge=False)
        table.add_column("Time", style="bright_black", no_wrap=True)
        table.add_column("Freq", style="bright_black", no_wrap=True)
        table.add_column("Geo", style="cyan", no_wrap=True)
        table.add_column("Src", style="magenta", no_wrap=True)
        table.add_column("Type", style="yellow", no_wrap=True)
        table.add_column("Msg", style="white", overflow="fold")

        for pkt in rows[-max_rows:]:
            geo = "-"
            if pkt.lat is not None and pkt.lon is not None:
                geo = f"{pkt.country} {pkt.lat:.3f},{pkt.lon:.3f}"
            topic_tail = "/".join(pkt.topic.split("/")[-4:])
            if pkt.decoder == "meshtastic" and pkt.channel_idx >= 0:
                channel_text = f"ch{pkt.channel_idx}"
                if pkt.channel_id:
                    channel_text += f"/{pkt.channel_id}"
                msg = f"{channel_text} {topic_tail} | {pkt.summary}"
            else:
                msg = f"{topic_tail} | {pkt.summary}"
            if column_name == "DETAIL":
                detail_payload = pkt.detail if pkt.detail else pkt.summary
                msg = f"{topic_tail} | {detail_payload}"
            src_label = pkt.source
            if pkt.target_id > 0:
                src_label = f"{pkt.source}>{format_node_id(pkt.target_id)}"
            type_label = compact(f"{pkt.decoder}:{pkt.msg_type}", 24)
            if pkt.watch_hit:
                type_label = f"*{type_label}"
            msg_limit = 420 if column_name == "DETAIL" else 110
            table.add_row(
                fmt_time(pkt.ts),
                pkt.frequency,
                geo,
                src_label,
                type_label,
                compact(msg, msg_limit),
                style="bold black on yellow" if pkt.watch_hit else "",
            )

        queued = self.output_q[column_name].qsize()
        title = f"[bold]{column_name}[/bold] [dim](q={queued})[/dim]"
        return Panel(table, title=title, border_style="bright_blue")

    def _build_status_panel(self) -> Panel:
        counts = self.counters.snapshot()
        rates = self.rate_tracker.rates(counts, ("rx_total", "accepted", "drop_inbound_queue"))
        status = Table.grid(expand=True)
        status.add_column(justify="left")
        status.add_column(justify="left")
        status.add_column(justify="left")
        status.add_column(justify="left")

        status.add_row(
            f"[bold cyan]RX[/bold cyan]: {counts.get('rx_total', 0):,} ({rates.get('rx_total', 0.0):,.0f}/s)",
            f"[bold green]Accepted[/bold green]: {counts.get('accepted', 0):,} ({rates.get('accepted', 0.0):,.0f}/s)",
            f"[bold red]Drop geo[/bold red]: {counts.get('geo_country', 0) + counts.get('geo_radius', 0) + counts.get('geo_filter', 0):,}",
            (
                f"[bold yellow]Drop no loc[/bold yellow]: {counts.get('drop_no_location', 0):,} "
                f"| [bold yellow]Drop enc[/bold yellow]: {counts.get('drop_undecryptable', 0):,}"
            ),
        )
        status.add_row(
            f"[dim]InQ: {self.inbound_q.qsize():,}/{self.args.inbound_queue:,}[/dim]",
            f"[dim]Drop InQ: {counts.get('drop_inbound_queue', 0):,} ({rates.get('drop_inbound_queue', 0.0):,.0f}/s)[/dim]",
            f"[dim]Drop OutQ: {counts.get('drop_output_queue', 0):,} | display-skip: {counts.get('drop_display_mode', 0):,}[/dim]",
            (
                f"[dim]Decode fails: {counts.get('drop_decode_fail', 0):,} | "
                f"type-whitelist: {counts.get('drop_type_not_whitelisted', 0):,} | "
                f"type-blacklist: {counts.get('drop_type_blacklisted', 0):,} | "
                f"topic-whitelist: {counts.get('drop_topic_not_whitelisted', 0):,} | "
                f"topic-blacklist: {counts.get('drop_topic_blacklisted', 0):,} | "
                f"mesh-ch-include: {counts.get('drop_mesh_channel_not_included', 0):,} | "
                f"mesh-ch-exclude: {counts.get('drop_mesh_channel_excluded', 0):,} | "
                f"watch-hits: {counts.get('watch_hits', 0):,}[/dim]"
            ),
        )

        with self.state_lock:
            geo_text = self.geo_filter.describe()
            geo_profile = self.geo_profile_label
            geo_mode = self.geo_mode
            type_whitelist = sorted(self.type_whitelist)
            type_blacklist = sorted(self.type_blacklist)
            topic_whitelist = sorted(self.topic_whitelist)
            topic_blacklist = sorted(self.topic_blacklist)
            mesh_channel_include = sorted(self.mesh_channel_include)
            mesh_channel_exclude = sorted(self.mesh_channel_exclude)
            watch_nodes = sorted(self.watch_node_ids)
        subscribe_preview = ",".join(self.subscribe_topics[:3])
        if len(self.subscribe_topics) > 3:
            subscribe_preview += f",+{len(self.subscribe_topics) - 3}"
        cache_lookups = counts.get("node_cache_lookups", 0)
        cache_hits = counts.get("node_cache_hits", 0)
        cache_misses = counts.get("node_cache_misses", 0)
        cache_hit_pct = (100.0 * cache_hits / cache_lookups) if cache_lookups > 0 else 0.0
        lines: List[Text] = [Text(f"geo_profile={geo_profile} | {geo_text}", style="dim")]
        lines.append(Text("decoders=" + ",".join(d.name for d in self.decoders), style="dim"))
        lines.append(Text(f"subscriptions={subscribe_preview}", style="dim"))
        if self.meshtastic_decoder is not None and self.key_profiles:
            label, keys = self.key_profiles[self.active_key_profile_idx]
            lines.append(Text(f"keys={label} ({len(keys)} loaded)", style="dim"))
            channel_key_summary = self.meshtastic_decoder.channel_key_summary()
            if channel_key_summary:
                lines.append(Text(f"channel_keys={channel_key_summary}", style="dim"))
        lines.append(
            Text(
                f"display_mode={self.display_mode} | keep_no_location={self.keep_no_location} | "
                f"drop_undecipherable={self.drop_undecipherable} | mode={geo_mode} | "
                f"cache lookups={cache_lookups:,} hits={cache_hits:,} misses={cache_misses:,} "
                f"hit_rate={cache_hit_pct:.1f}%",
                style="dim",
            )
        )
        lines.append(
            Text(
                f"meshtastic_channels include={','.join(str(x) for x in mesh_channel_include) if mesh_channel_include else 'all'} "
                f"exclude={','.join(str(x) for x in mesh_channel_exclude) if mesh_channel_exclude else 'none'}",
                style="dim",
            )
        )
        lines.append(
            Text(
                f"watch_devices={self._format_watch_nodes(set(watch_nodes))} | "
                f"watch_src_hits={counts.get('watch_src_hits', 0):,} | "
                f"watch_dst_hits={counts.get('watch_dst_hits', 0):,}",
                style="dim",
            )
        )
        lines.append(
            Text(
                "decoded: "
                f"pos={counts.get('decoded_position', 0):,} "
                f"text={counts.get('decoded_text', 0):,} "
                f"node={counts.get('decoded_nodeinfo', 0):,} "
                f"tel={counts.get('decoded_telemetry', 0):,} "
                f"enc={counts.get('decoded_encrypted', 0):,} "
                f"other={counts.get('decoded_other', 0):,}",
                style="dim",
            )
        )
        lines.append(
            Text(
                "accepted: "
                f"pos={counts.get('accepted_position', 0):,} "
                f"text={counts.get('accepted_text', 0):,} "
                f"node={counts.get('accepted_nodeinfo', 0):,} "
                f"tel={counts.get('accepted_telemetry', 0):,} "
                f"enc={counts.get('accepted_encrypted', 0):,} "
                f"other={counts.get('accepted_other', 0):,}",
                style="dim",
            )
        )
        if type_whitelist:
            lines.append(Text("type_whitelist=" + ",".join(type_whitelist), style="dim"))
        if type_blacklist:
            lines.append(Text("type_blacklist=" + ",".join(type_blacklist), style="dim"))
        if topic_whitelist:
            lines.append(Text("topic_whitelist=" + ",".join(topic_whitelist), style="dim"))
        if topic_blacklist:
            lines.append(Text("topic_blacklist=" + ",".join(topic_blacklist), style="dim"))
        if self.display_mode == "decrypt":
            if self.detail_types:
                lines.append(Text("detail_types=" + ",".join(sorted(self.detail_types)), style="dim"))
            lines.append(Text(f"detail_min_interval_ms={int(self.detail_min_interval_sec * 1000)}", style="dim"))
        for warn in self.warnings[:3]:
            lines.append(Text(f"warning: {warn}", style="yellow"))

        return Panel(Group(status, *lines), border_style="bright_black")

    def _build_menu_panel(self) -> Panel:
        menu = Text()
        menu.append("[1]Help ", style="bold cyan")
        menu.append("[2]All ", style="bold green")
        menu.append("[3]GeoSel ", style="bold green")
        menu.append("[4]EU ", style="bold green")
        menu.append("[5]AS ", style="bold green")
        menu.append("[6]Mode ", style="bold green")
        menu.append("[7]Keys ", style="bold green")
        menu.append("[8]Pause ", style="bold green")
        menu.append("[9]CycleCont ", style="bold green")
        menu.append("[C]GeoSel ", style="bold green")
        menu.append("[P]Profiles ", style="bold green")
        menu.append("[L]KeepNoLoc ", style="bold green")
        menu.append("[U]DropEnc ", style="bold green")
        menu.append("[W]Watch ", style="bold magenta")
        menu.append("[0]Quit ", style="bold red")
        menu.append("[:]Cmd", style="bold yellow")

        notice_style = "yellow" if (time.time() - self.last_notice_ts) < 4.0 else "dim"
        notice = Text(self.last_notice, style=notice_style)

        items: List[Any] = [menu, notice]
        if self.command_mode:
            items.append(Text(f":{self.command_buffer}", style="bold white on black"))
        elif self.geo_selector_open:
            items.append(
                Text(
                    "Geo selector: space toggle | a all | n none | i invert | [ or ] or / continent | m include/exclude | Enter apply | Esc close",
                    style="dim",
                )
            )
        elif self.show_help:
            items.append(
                Text(
                    "Commands: countries IR,TR | continent EU | circles 35.6,51.4,600;48.8,2.3,300 | "
                    "mode include|exclude | display decrypt|frequency | subscribe msh/EU_868/# | nearby CENTER EDGE[,EDGE2] | "
                    "types POSITION_APP,TEXT_MESSAGE_APP | "
                    "topics LONGFAST,PKI | drop_types ENCRYPTED,TELEMETRY_APP | drop_topics PKI | "
                    "geo_ui | "
                    "channels 0,1 | drop_channels 2 | channel_keys 0:default|simple2;1:base64:... | "
                    "watch !abcd1234,!01234567 | watch_add !abcd1234 | watch_del !abcd1234 | watch_clear | "
                    "detail_types POSITION_APP,TEXT_MESSAGE_APP | detail_ms 1200 | "
                    "dropenc on|off | keys next|default|none|all_loaded | save myprofile | load myprofile | p profiles menu",
                    style="dim",
                )
            )
        return Panel(Group(*items), border_style="bright_black")

    def _build_view(self, total_height: int) -> Layout:
        with self.state_lock:
            has_type_whitelist = bool(self.type_whitelist)
            has_type_blacklist = bool(self.type_blacklist)
            has_topic_whitelist = bool(self.topic_whitelist)
            has_topic_blacklist = bool(self.topic_blacklist)
        status_lines = 2 + 6  # 2 table rows + baseline text lines
        if self.meshtastic_decoder is not None and self.key_profiles:
            status_lines += 1
        if self.meshtastic_decoder is not None:
            status_lines += 1  # meshtastic_channels line
            if self.meshtastic_decoder.channel_key_summary():
                status_lines += 1
        if has_type_whitelist:
            status_lines += 1
        if has_type_blacklist:
            status_lines += 1
        if has_topic_whitelist:
            status_lines += 1
        if has_topic_blacklist:
            status_lines += 1
        if self.display_mode == "decrypt":
            status_lines += 1  # detail_min_interval_ms
            if self.detail_types:
                status_lines += 1
        status_lines += min(3, len(self.warnings))

        menu_lines = 2 + (1 if (self.command_mode or self.show_help or self.geo_selector_open) else 0)
        selector_lines = 0
        selector_visible = max(6, min(14, total_height - 20))
        if self.profile_selector_open:
            selector_lines = min(len(self.profile_entries), selector_visible) + 2
        if self.geo_selector_open:
            selector_lines = min(len(self.geo_selector_codes), selector_visible) + 3

        # Two panel borders for status/menu, plus optional selector border.
        footer_size = (status_lines + 2) + (menu_lines + 2)
        if self.profile_selector_open or self.geo_selector_open:
            footer_size += selector_lines + 2

        footer_size = min(footer_size, max(10, total_height - 8))
        body_height = max(8, total_height - footer_size)
        max_rows = max(6, body_height - 7)

        columns = Table.grid(expand=True)
        for _ in self.output_columns:
            columns.add_column(ratio=1)

        panels = [
            self._build_column_panel(col, tuple(self.history[col]), max_rows=max_rows)
            for col in self.output_columns
        ]
        columns.add_row(*panels)

        footer_parts: List[Any] = [self._build_status_panel(), self._build_menu_panel()]
        if self.profile_selector_open:
            footer_parts.append(self._build_profile_selector_panel(max_visible=selector_visible))
        if self.geo_selector_open:
            footer_parts.append(self._build_geo_selector_panel(max_visible=selector_visible))
        footer_group = Group(*footer_parts)
        layout = Layout()
        layout.split_column(Layout(columns, ratio=1), Layout(footer_group, size=footer_size))
        return layout

    def _drain_output_queues(self) -> None:
        visible = set(self.output_columns)
        for freq, q in self.output_q.items():
            drained = 0
            while drained < self.args.ui_batch:
                try:
                    msg = q.get_nowait()
                except queue.Empty:
                    break
                if freq in visible and not self.pause_scrolling:
                    self.history[freq].append(msg)
                drained += 1

    def _drain_output_packets(self) -> List[Tuple[str, RenderPacket]]:
        packets: List[Tuple[str, RenderPacket]] = []
        visible = set(self.output_columns)
        for col, q in self.output_q.items():
            drained = 0
            while drained < self.args.ui_batch:
                try:
                    msg = q.get_nowait()
                except queue.Empty:
                    break
                if col in visible:
                    packets.append((col, msg))
                drained += 1
        packets.sort(key=lambda item: item[1].ts)
        return packets

    def _format_plain_line(self, col: str, pkt: RenderPacket) -> str:
        if pkt.lat is None or pkt.lon is None:
            geo = "?? -"
        else:
            geo = f"{pkt.country} {pkt.lat:.5f},{pkt.lon:.5f}"
        topic_tail = "/".join(pkt.topic.split("/")[-4:])
        if pkt.decoder == "meshtastic" and pkt.channel_idx >= 0:
            channel_text = f"ch{pkt.channel_idx}"
            if pkt.channel_id:
                channel_text += f"/{pkt.channel_id}"
            topic_tail = f"{channel_text} {topic_tail}"
        col_part = f"{col:<6}" if self.display_mode == "decrypt" else f"{pkt.frequency:<7}"
        src_label = pkt.source
        if pkt.target_id > 0:
            src_label = f"{pkt.source}>{format_node_id(pkt.target_id)}"
        marker = " WATCH" if pkt.watch_hit else ""
        payload = pkt.summary
        payload_limit = 140
        if col == "DETAIL":
            payload = pkt.detail if pkt.detail else pkt.summary
            payload_limit = 420
        return (
            f"{fmt_time(pkt.ts)} | {col_part} | {geo:<23} | "
            f"{src_label:<19} | {pkt.decoder}:{pkt.msg_type:<20} | "
            f"{topic_tail} | {compact(payload, payload_limit)}{marker}"
        )

    def _headless_status_line(self) -> str:
        counts = self.counters.snapshot()
        rates = self.rate_tracker.rates(counts, ("rx_total", "accepted", "drop_inbound_queue"))
        drop_geo = counts.get("geo_country", 0) + counts.get("geo_radius", 0) + counts.get("geo_filter", 0)
        cache_lookups = counts.get("node_cache_lookups", 0)
        cache_hits = counts.get("node_cache_hits", 0)
        cache_misses = counts.get("node_cache_misses", 0)
        cache_hit_pct = (100.0 * cache_hits / cache_lookups) if cache_lookups > 0 else 0.0
        return (
            f"RX={counts.get('rx_total', 0):,} ({rates.get('rx_total', 0.0):,.0f}/s) "
            f"OK={counts.get('accepted', 0):,} ({rates.get('accepted', 0.0):,.0f}/s) "
            f"DROP_GEO={drop_geo:,} "
            f"DROP_NOLOC={counts.get('drop_no_location', 0):,} "
            f"DROP_ENC={counts.get('drop_undecryptable', 0):,} "
            f"DROP_TYPE={counts.get('drop_type_not_whitelisted', 0) + counts.get('drop_type_blacklisted', 0):,} "
            f"DROP_TOPIC={counts.get('drop_topic_not_whitelisted', 0) + counts.get('drop_topic_blacklisted', 0):,} "
            f"DROP_CH={counts.get('drop_mesh_channel_not_included', 0) + counts.get('drop_mesh_channel_excluded', 0):,} "
            f"DROP_DISPLAY={counts.get('drop_display_mode', 0):,} "
            f"WATCH={counts.get('watch_hits', 0):,} "
            f"WATCH_SRC={counts.get('watch_src_hits', 0):,} "
            f"WATCH_DST={counts.get('watch_dst_hits', 0):,} "
            f"CACHE={cache_hits:,}/{cache_lookups:,} hits ({cache_hit_pct:.1f}%) misses={cache_misses:,} "
            f"TYPES_OK[pos={counts.get('accepted_position', 0):,},text={counts.get('accepted_text', 0):,},node={counts.get('accepted_nodeinfo', 0):,}] "
            f"DROP_INQ={counts.get('drop_inbound_queue', 0):,} "
            f"DROP_OUTQ={counts.get('drop_output_queue', 0):,} "
            f"DECODE_FAIL={counts.get('drop_decode_fail', 0):,}"
        )

    def _run_headless(self) -> None:
        start_ts = time.time()
        next_status = start_ts + max(0.1, self.args.status_interval)
        printed = 0

        while not self.stop_event.is_set():
            self._maybe_flush_node_cache()
            packets = self._drain_output_packets()
            for col, pkt in packets:
                print(self._format_plain_line(col, pkt))
                printed += 1
                if self.args.max_output_lines > 0 and printed >= self.args.max_output_lines:
                    self.stop_event.set()
                    break

            now = time.time()
            if now >= next_status:
                print(f"# {self._headless_status_line()}", file=sys.stderr)
                next_status = now + max(0.1, self.args.status_interval)

            if self.args.max_runtime_sec > 0 and (now - start_ts) >= self.args.max_runtime_sec:
                self.stop_event.set()
                break

            time.sleep(max(0.01, 1.0 / self.args.fps))

    def _maybe_flush_node_cache(self) -> None:
        now = time.time()
        if now >= self._next_node_cache_flush_ts:
            self.node_context_cache.flush(force=False)
            self._next_node_cache_flush_ts = now + self._node_cache_flush_interval

    def run(self) -> None:
        self.client.connect(self.args.host, self.args.port, keepalive=self.args.keepalive)
        self.client.loop_start()

        for i in range(self.args.workers):
            th = threading.Thread(target=self._worker_loop, args=(i,), daemon=True, name=f"worker-{i}")
            th.start()
            self.workers.append(th)

        if self.args.no_ui:
            self._run_headless()
            return

        self.keyboard_reader.start()
        try:
            initial_height = 40
            with Live(self._build_view(initial_height), refresh_per_second=self.args.fps, screen=True) as live:
                while not self.stop_event.is_set():
                    self._maybe_flush_node_cache()
                    self._drain_keyboard()
                    self._drain_output_queues()
                    height = max(24, live.console.size.height)
                    live.update(self._build_view(height))
                    time.sleep(max(0.01, 1.0 / self.args.fps))
        finally:
            self.keyboard_reader.stop()

    def shutdown(self) -> None:
        self.stop_event.set()
        self.keyboard_reader.stop()
        self.node_context_cache.flush(force=True)
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:
            pass
        for th in self.workers:
            th.join(timeout=1.0)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Threaded MQTT sniffer with decoder plugins and geo filtering."
    )

    parser.add_argument("--host", default=DEFAULT_BROKER)
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--username", default=DEFAULT_USERNAME)
    parser.add_argument("--password", default=DEFAULT_PASSWORD)
    parser.add_argument(
        "--subscribe-topic",
        default=DEFAULT_SUBSCRIBE_TOPIC,
        help=(
            "Comma-separated MQTT topics to subscribe. "
            "If empty, auto-uses msh/<freq>/# for each --freq-topics entry."
        ),
    )
    parser.add_argument("--qos", type=int, choices=(0, 1, 2), default=0)
    parser.add_argument("--keepalive", type=int, default=30)

    parser.add_argument(
        "--freq-topics",
        default=DEFAULT_FREQ_COLUMNS,
        help="Comma-separated frequency tokens mapped into columns (e.g. EU_868,EU_433).",
    )

    # Decoder stack
    parser.add_argument(
        "--decoders",
        default="meshtastic,json,text",
        help="Comma-separated decoder order. Example: meshtastic,json,text",
    )
    parser.add_argument(
        "--meshtastic-keys",
        default="",
        help="Comma-separated Meshtastic keys (base64/url-safe/base64:.../AQ==/default).",
    )
    parser.add_argument(
        "--meshtastic-key-file",
        default="",
        help="File path with one Meshtastic key per line.",
    )
    parser.add_argument(
        "--meshtastic-channel-include",
        default="",
        help="Comma-separated Meshtastic protobuf channel indexes to keep (e.g. 0,1).",
    )
    parser.add_argument(
        "--meshtastic-channel-exclude",
        default="",
        help="Comma-separated Meshtastic protobuf channel indexes to drop.",
    )
    parser.add_argument(
        "--meshtastic-channel-key",
        action="append",
        default=[],
        help=(
            "Repeatable channel key mapping: <channel>:<key1>|<key2>. "
            "Example: --meshtastic-channel-key '0:default' --meshtastic-channel-key '1:simple2'"
        ),
    )
    parser.add_argument(
        "--meshtastic-channel-key-file",
        default="",
        help="File path with one channel key mapping per line: <channel>:<key1>,<key2>",
    )
    parser.add_argument(
        "--no-default-keys",
        action="store_true",
        help="Disable built-in common Meshtastic default keys.",
    )
    parser.add_argument(
        "--node-cache-size",
        type=int,
        default=50_000,
        help="Max node->last_position cache entries for geolocating non-position packets.",
    )
    parser.add_argument(
        "--node-cache-file",
        default=".cache/node_context.json",
        help="Path to persistent node context cache file (lat/lon/country per node).",
    )
    parser.add_argument(
        "--node-cache-flush-interval",
        type=float,
        default=15.0,
        help="Seconds between node cache persistence flushes.",
    )
    parser.add_argument(
        "--no-node-cache-persist",
        action="store_true",
        help="Disable persistent node context cache on disk.",
    )

    # Geo filter
    parser.add_argument(
        "--geo-mode",
        choices=("exclude", "include"),
        default="exclude",
        help="exclude: drop matching geographies, include: keep only matching geographies",
    )
    parser.add_argument(
        "--countries",
        default="",
        help="Comma-separated country list (codes or names).",
    )
    parser.add_argument(
        "--continent",
        default="",
        help="Optional continent code/name (EU/AS/AF/NA/SA/OC, europe, asia...).",
    )
    parser.add_argument(
        "--nearby-center-country",
        default="",
        help="Center country for generic nearby geofence (empty = disabled).",
    )
    parser.add_argument(
        "--nearby-edge-country",
        default="",
        help="Edge country/countries for nearby radius derivation (empty = disabled).",
    )
    parser.add_argument(
        "--center-radius",
        action="append",
        default=[],
        help="Repeatable geofence circle: lat,lon,radius_km",
    )
    parser.add_argument(
        "--country-radius",
        action="append",
        default=[],
        help="Repeatable country-centered radius: COUNTRY:radius_km",
    )
    parser.add_argument(
        "--keep-no-location",
        action="store_true",
        help="Keep packets that cannot be geolocated.",
    )
    parser.add_argument(
        "--geo-precision",
        type=int,
        default=2,
        help="Round lat/lon before country lookup to improve cache hit rate.",
    )
    parser.add_argument(
        "--drop-undecipherable",
        action="store_true",
        help="Drop Meshtastic packets that remain encrypted (cannot decrypt).",
    )
    parser.add_argument(
        "--watch-devices",
        default="",
        help="Comma-separated Meshtastic node IDs to highlight (source or target), format: !abcd1234,0xABCD1234.",
    )
    parser.add_argument(
        "--type-whitelist",
        default="",
        help="Comma-separated allowed message types (e.g. POSITION_APP,TEXT_MESSAGE_APP).",
    )
    parser.add_argument(
        "--type-blacklist",
        default="",
        help="Comma-separated dropped message types.",
    )
    parser.add_argument(
        "--detail-types",
        default="TEXT_MESSAGE_APP,NODEINFO_APP,TELEMETRY_APP,MAP_REPORT_APP",
        help="Message types eligible for DETAIL pane in decrypt display mode.",
    )
    parser.add_argument(
        "--detail-min-interval-ms",
        type=int,
        default=1200,
        help="Per-node/type throttle interval for DETAIL pane entries.",
    )
    parser.add_argument(
        "--topic-whitelist",
        default="",
        help="Comma-separated topic substrings to keep (matched against full topic).",
    )
    parser.add_argument(
        "--topic-blacklist",
        default="",
        help="Comma-separated topic substrings to drop.",
    )

    # Throughput and UI
    parser.add_argument("--workers", type=int, default=max(4, (os.cpu_count() or 4) * 2))
    parser.add_argument("--inbound-queue", type=int, default=50_000)
    parser.add_argument("--output-queue", type=int, default=5_000)
    parser.add_argument("--history", type=int, default=120)
    parser.add_argument("--ui-batch", type=int, default=5_000)
    parser.add_argument("--fps", type=int, default=8)
    parser.add_argument(
        "--display-mode",
        choices=("frequency", "decrypt"),
        default="frequency",
        help="frequency: one column per frequency. decrypt: CLEAR/DETAIL columns.",
    )
    parser.add_argument(
        "--no-ui",
        action="store_true",
        help="Disable Rich TUI and print accepted packets as plain lines.",
    )
    parser.add_argument(
        "--settings-dir",
        default=DEFAULT_SETTINGS_DIR,
        help="Directory for UI save/load setting JSON files.",
    )
    parser.add_argument(
        "--status-interval",
        type=float,
        default=2.0,
        help="Headless mode status print interval in seconds.",
    )
    parser.add_argument(
        "--max-runtime-sec",
        type=float,
        default=0.0,
        help="Headless mode: auto-stop after N seconds (0 = disabled).",
    )
    parser.add_argument(
        "--max-output-lines",
        type=int,
        default=0,
        help="Headless mode: auto-stop after printing N lines (0 = disabled).",
    )

    return parser.parse_args()


def main() -> int:
    args = parse_args()
    app = MQTTTail(args)

    def _handle_signal(signum: int, frame: Any) -> None:
        app.shutdown()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    if not HAS_REVERSE_GEOCODER:
        print("WARNING: reverse_geocoder not installed. Country resolution will be limited.")
    if not HAS_PYCOUNTRY_CONVERT:
        print("WARNING: pycountry-convert not installed. Continent filtering in TUI menu is disabled.")
    if "meshtastic" in args.decoders.lower() and not HAS_MESHTASTIC_PROTO:
        print("WARNING: meshtastic protobuf package not installed; meshtastic decoder disabled.")
    if "meshtastic" in args.decoders.lower() and not HAS_CRYPTOGRAPHY:
        print("WARNING: cryptography not installed; meshtastic encrypted payloads cannot be decrypted.")

    try:
        app.run()
    except KeyboardInterrupt:
        pass
    finally:
        app.shutdown()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
