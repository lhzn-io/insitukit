"""A point-in-time archive of upstream observations: every vintage a source publishes is kept.

In situ sources restate history. CO-OPS replaces preliminary readings with verified ones; NDBC replaces its real-time
file with monthly and then yearly quality-controlled files; ERDDAP servers rewrite old records in place (a record's
``time_modified`` can be years after its ``time``). A product built today and rebuilt next year can therefore differ
with no change in its own code. The archive keeps each state of the upstream data that was read, so a product can
name the exact data it was built from and be rebuilt from it.

Data is archived in calendar-month partitions, one per source, station or dataset, product and query. A request reads
whole months and returns the rows in its window. A partition is fetched again when its latest vintage is older than
``max_age`` and not settled; if the rows differ, the new rows become a new vintage and the old one stays. A settled
partition (a past month whose CO-OPS readings are all verified, or whose NDBC rows all come from the yearly
historical file) is not fetched again unless ``max_age=0``.

Layout, under ``root``::

    <source>/archive/<item>/<vintage>/data.csv.gz    the rows, as canonical CSV (gzip, no timestamp)
    <source>/archive/<item>/<vintage>/vintage.json   what was fetched, when, from where, and its SHA-256
    <source>/archive/<item>/checked.json             when the latest vintage was last confirmed upstream
    vintage_sets/<set_id>.json                       the vintages a product used

``item`` is ``<station or host/dataset>/<product and query>/<YYYY-MM>``. A vintage ID is
``<fetched_at as YYYYMMDDTHHMMSSZ>-<SHA-256[:8]>`` of the CSV bytes, so vintages sort by time and two fetches with
different rows never share an ID. Vintage directories are written once (to a temporary directory, then renamed) and
not changed afterward, except ``location`` in ``vintage.json``.

Every frame returned carries ``attrs["vintages"]`` (``{source: {item: vintage}}``) and ``attrs["vintage_set"]``,
the ID of that set as written under ``vintage_sets/``. ``Archive.record`` merges the vintages of several frames into
one set for a product. Passing ``pin=<set_id>`` (or the set itself) to a fetch reads the pinned vintages and makes no
request; an item the set does not name raises ``VintageMissing``.

Offload: ``location`` in ``vintage.json`` is ``"local"`` or the URI the data files were moved to. Moving superseded
vintages to object storage on a cycle is left to an operator tool; reading a vintage whose data is not local raises
``VintageOffloaded`` naming its location.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import math
import os
import re
import shutil
import uuid
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

import pandas as pd

from . import __version__, coops, ndbc

UTC = timezone.utc
SOURCES = ("coops", "ndbc", "erddap")
# Seconds before an unsettled past month is fetched again: CO-OPS verifies within months and NDBC replaces its
# real-time file within weeks, so a day; ERDDAP servers restate old records rarely and without notice, so 30 days.
MAX_AGE = {"coops": 86400.0, "ndbc": 86400.0, "erddap": 30 * 86400.0}
# Seconds before the current (still filling) month is fetched again.
OPEN_MAX_AGE = 3600.0
DATA_FILE = "data.csv.gz"
META_FILE = "vintage.json"
CHECKED_FILE = "checked.json"
SETS_DIR = "vintage_sets"
_VINTAGE = re.compile(r"\d{8}T\d{6}Z-[0-9a-f]{8}")
_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")

VintageSet = dict[str, dict[str, str]]


class VintageError(RuntimeError):
    """A pinned vintage cannot be read."""


class VintageMissing(VintageError):
    """The pinned set does not name the item, or the archive does not hold the vintage it names."""


class VintageOffloaded(VintageError):
    """The vintage's data files are not local; ``location`` says where they went."""

    def __init__(self, message: str, location: str):
        super().__init__(message)
        self.location = location


class TabledapServer(Protocol):
    """What ``Archive.erddap`` uses of an ``insitukit.erddap.Erddap``."""

    base_url: str
    host: str

    def fetch(self, dataset_id: str, start: datetime, end: datetime, columns: list[str], depth: bool = ...,
              depth_range: tuple[float | None, float | None] | None = ..., fmt: str | None = ...) -> pd.DataFrame: ...

    def query_url(self, dataset_id: str, start: datetime, end: datetime, columns: Iterable[str],
                  depth: bool = ..., depth_range: tuple[float | None, float | None] | None = ...,
                  fmt: str | None = ...) -> str: ...


def _utc(ts: datetime | pd.Timestamp) -> pd.Timestamp:
    t = pd.Timestamp(ts)
    return t.tz_localize(UTC) if t.tzinfo is None else t.tz_convert(UTC)


def _iso(ts: datetime | pd.Timestamp) -> str:
    return _utc(ts).strftime("%Y-%m-%dT%H:%M:%SZ")


def _segment(text: str) -> str:
    """``text`` as one safe path segment."""
    return _UNSAFE.sub("_", str(text)).strip("._") or "_"


def _short_hash(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:8]


def months(start: datetime | pd.Timestamp, end: datetime | pd.Timestamp) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """The calendar months (UTC) that overlap ``[start, end)``, each as ``(first instant, first instant of the next)``."""
    t0, t1 = _utc(start), _utc(end)
    out = []
    lo = t0.normalize().replace(day=1)
    while lo < t1:
        hi = lo + pd.offsets.MonthBegin(1)
        out.append((lo, hi))
        lo = hi
    return out


def set_id(vintages: Mapping[str, Mapping[str, str]]) -> str:
    """The ID of a vintage set: SHA-256[:16] of its canonical JSON."""
    canon = json.dumps({s: dict(sorted(v.items())) for s, v in sorted(vintages.items()) if v},
                       sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode()).hexdigest()[:16]


def _kind(series: pd.Series) -> str:
    if isinstance(series.dtype, pd.DatetimeTZDtype) or pd.api.types.is_datetime64_any_dtype(series):
        return "time"
    if pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(series):
        return "float"
    return "str"


def to_csv(df: pd.DataFrame) -> tuple[bytes, dict[str, str]]:
    """Canonical CSV bytes of a frame and the kind of each column (``time``, ``float`` or ``str``): times as
    ``YYYY-MM-DDTHH:MM:SSZ`` in UTC, floats at full precision, missing values empty, rows in the order given."""
    kinds = {str(c): _kind(df[c]) for c in df.columns}
    out = pd.DataFrame(index=df.index)
    for c in df.columns:
        kind = kinds[str(c)]
        if kind == "time":
            out[c] = pd.to_datetime(df[c], utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        elif kind == "float":
            out[c] = df[c].astype(float)
        else:
            out[c] = df[c].astype(object).where(df[c].notna(), None)
    buf = io.StringIO()
    out.to_csv(buf, index=False, lineterminator="\n")
    return buf.getvalue().encode(), kinds


def from_csv(data: bytes, kinds: Mapping[str, str]) -> pd.DataFrame:
    """A frame from ``to_csv`` output and its column kinds."""
    str_cols = [c for c, k in kinds.items() if k != "float"]
    df = pd.read_csv(io.BytesIO(data), dtype={c: object for c in str_cols}, keep_default_na=False,
                     na_values={c: [""] for c in kinds})
    for c, kind in kinds.items():
        if c not in df:
            df[c] = pd.Series(dtype=object)
        if kind == "time":
            df[c] = pd.to_datetime(df[c], utc=True)
        elif kind == "float":
            df[c] = pd.to_numeric(df[c], errors="coerce").astype(float)
        else:
            df[c] = df[c].astype(object).where(df[c].notna(), None)
    return df[list(kinds)]


class Archive:
    """A vintage archive in a local directory. ``max_age`` overrides the default ages of ``MAX_AGE`` per source;
    ``now`` returns the current time (UTC) and exists for tests."""

    def __init__(self, root: str | os.PathLike[str], max_age: Mapping[str, float] | None = None,
                 now: Callable[[], datetime] | None = None):
        self.root = Path(root)
        self.max_age = {**MAX_AGE, **(max_age or {})}
        self._now = now or (lambda: datetime.now(UTC))
        self.fetches = 0

    # Paths and reading.

    def _item_dir(self, source: str, item: str) -> Path:
        if source not in SOURCES:
            raise ValueError(f"unknown source {source!r}; one of {SOURCES}")
        return self.root / source / "archive" / item

    def vintages(self, source: str, item: str) -> list[str]:
        """The vintage IDs held for an item, oldest first."""
        d = self._item_dir(source, item)
        if not d.is_dir():
            return []
        return sorted(p.name for p in d.iterdir() if p.is_dir() and _VINTAGE.fullmatch(p.name))

    def latest(self, source: str, item: str) -> str | None:
        found = self.vintages(source, item)
        return found[-1] if found else None

    def meta(self, source: str, item: str, vintage: str) -> dict[str, Any]:
        path = self._item_dir(source, item) / vintage / META_FILE
        if not path.exists():
            raise VintageMissing(f"{source} {item}: no vintage {vintage} in {self.root}")
        return json.loads(path.read_text())

    def read(self, source: str, item: str, vintage: str) -> pd.DataFrame:
        """The rows of one vintage, with ``attrs["units"]`` and ``attrs["sources"]`` as fetched."""
        meta = self.meta(source, item, vintage)
        if meta.get("location", "local") != "local":
            raise VintageOffloaded(f"{source} {item} {vintage} is offloaded to {meta['location']}", meta["location"])
        data = gzip.decompress((self._item_dir(source, item) / vintage / DATA_FILE).read_bytes())
        if hashlib.sha256(data).hexdigest() != meta["sha256"]:
            raise VintageError(f"{source} {item} {vintage}: checksum does not match vintage.json")
        df = from_csv(data, meta["columns"])
        df.attrs = {"units": meta.get("units") or {}, "sources": meta.get("sources") or []}
        return df

    # Writing.

    def put(self, source: str, item: str, df: pd.DataFrame, upstream_url: str | None, settled: bool,
            extra: Mapping[str, Any] | None = None) -> tuple[str, bool]:
        """Archive ``df`` as the newest state of ``item``: ``(vintage, True)`` when its rows differ from the latest
        vintage (a new vintage is written, the old one kept), ``(latest, False)`` when they are the same."""
        data, kinds = to_csv(df)
        digest = hashlib.sha256(data).hexdigest()
        now = self._now()
        d = self._item_dir(source, item)
        current = self.latest(source, item)
        if current is not None and self.meta(source, item, current)["sha256"] == digest:
            self._checked(d, current, now)
            return current, False
        vintage = f"{now.astimezone(UTC):%Y%m%dT%H%M%SZ}-{digest[:8]}"
        meta = {
            "source": source,
            "item": item,
            "vintage": vintage,
            "delivered_date": None,
            "upstream_url": upstream_url,
            "sha256": digest,
            "bytes": len(data),
            "fetched_at": _iso(now),
            "location": "local",
            "rows": len(df),
            "columns": kinds,
            "settled": settled,
            "units": df.attrs.get("units") or {},
            "sources": list(df.attrs.get("sources") or []),
            "format": "csv.gz",
            "insitukit_version": __version__,
            **(extra or {}),
        }
        d.mkdir(parents=True, exist_ok=True)
        tmp = d / f".tmp-{uuid.uuid4().hex}"
        tmp.mkdir()
        try:
            (tmp / DATA_FILE).write_bytes(gzip.compress(data, mtime=0))
            (tmp / META_FILE).write_text(json.dumps(meta, indent=1, sort_keys=True) + "\n")
            if (d / vintage).exists():  # the same rows written in the same second by another process
                shutil.rmtree(tmp)
            else:
                os.rename(tmp, d / vintage)
        except BaseException:
            shutil.rmtree(tmp, ignore_errors=True)
            raise
        self._checked(d, vintage, now)
        return vintage, True

    @staticmethod
    def _checked(d: Path, vintage: str, now: datetime) -> None:
        tmp = d / f".{CHECKED_FILE}.{uuid.uuid4().hex}"
        tmp.write_text(json.dumps({"vintage": vintage, "checked_at": _iso(now)}) + "\n")
        os.replace(tmp, d / CHECKED_FILE)

    def _checked_at(self, source: str, item: str, vintage: str) -> pd.Timestamp:
        path = self._item_dir(source, item) / CHECKED_FILE
        if path.exists():
            checked = json.loads(path.read_text())
            if checked.get("vintage") == vintage:
                return _utc(pd.Timestamp(checked["checked_at"]))
        return _utc(pd.Timestamp(self.meta(source, item, vintage)["fetched_at"]))

    # Vintage sets.

    def write_set(self, vintages: Mapping[str, Mapping[str, str]]) -> str:
        """Write a vintage set (once; the ID is its content hash) and return its ID."""
        sid = set_id(vintages)
        path = self.root / SETS_DIR / f"{sid}.json"
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            body = {"set_id": sid, "created_at": _iso(self._now()),
                    "vintages": {s: dict(sorted(v.items())) for s, v in sorted(vintages.items()) if v}}
            tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}")
            tmp.write_text(json.dumps(body, indent=1, sort_keys=True) + "\n")
            os.replace(tmp, path)
        return sid

    def load_set(self, sid: str) -> VintageSet:
        path = self.root / SETS_DIR / f"{sid}.json"
        if not path.exists():
            raise VintageMissing(f"no vintage set {sid} in {self.root}")
        return json.loads(path.read_text())["vintages"]

    def record(self, *frames: pd.DataFrame | Mapping[str, Mapping[str, str]]) -> str:
        """One vintage set for a product built from several archive reads: the union of the frames' (or sets')
        vintages, written under ``vintage_sets/``. Returns its ID, for the product to keep."""
        merged: dict[str, dict[str, str]] = {}
        for frame in frames:
            vintages = frame.attrs.get("vintages", {}) if isinstance(frame, pd.DataFrame) else frame
            for source, items in vintages.items():
                for item, vintage in items.items():
                    have = merged.setdefault(source, {}).get(item)
                    if have is not None and have != vintage:
                        raise ValueError(f"{source} {item}: two vintages in one product ({have}, {vintage})")
                    merged[source][item] = vintage
        return self.write_set(merged)

    # The partition loop shared by every source.

    def _partitions(self, source: str, items: list[tuple[str, pd.Timestamp, pd.Timestamp]],
                    fetch: Callable[[pd.Timestamp, pd.Timestamp], tuple[pd.DataFrame, str | None, bool,
                                                                         dict[str, Any]]],
                    start: datetime, end: datetime, max_age: float | None,
                    pin: str | Mapping[str, Mapping[str, str]] | None) -> pd.DataFrame:
        pinned = (self.load_set(pin) if isinstance(pin, str) else pin) if pin is not None else None
        now = _utc(self._now())
        frames: list[pd.DataFrame] = []
        used: dict[str, str] = {}
        units: dict[str, str] = {}
        sources: list[str] = []
        for item, lo, hi in items:
            if pinned is not None:
                vintage = (pinned.get(source) or {}).get(item)
                if vintage is None:
                    raise VintageMissing(f"the pinned set names no {source} vintage for {item}")
            else:
                vintage = self.latest(source, item)
                if vintage is None or self._stale(source, item, vintage, hi, now, max_age):
                    df, url, settled, extra = fetch(lo, hi)
                    self.fetches += 1
                    vintage, _ = self.put(source, item, df, url, settled,
                                          {"window": [_iso(lo), _iso(hi)], **extra})
            df = self.read(source, item, vintage)
            used[item] = vintage
            units = units or df.attrs.get("units") or {}
            sources += [s for s in df.attrs.get("sources") or [] if s not in sources]
            frames.append(df)
        t0, t1 = _utc(start), _utc(end)
        nonempty = [f for f in frames if len(f)]
        if nonempty:
            out = pd.concat(nonempty, ignore_index=True)
        elif frames:
            out = frames[0].iloc[0:0].copy()
        else:
            out = pd.DataFrame({"time": pd.Series(dtype="datetime64[ns, UTC]")})
        if "time" in out and len(out):
            out = out[(out["time"] >= t0) & (out["time"] < t1)].reset_index(drop=True)
        vintages = {source: used}
        out.attrs = {"units": units, "sources": sources, "vintages": vintages,
                     "vintage_set": self.write_set(vintages)}
        return out

    def _stale(self, source: str, item: str, vintage: str, hi: pd.Timestamp, now: pd.Timestamp,
               max_age: float | None) -> bool:
        meta = self.meta(source, item, vintage)
        if max_age is None:
            if meta.get("settled"):
                return False
            max_age = OPEN_MAX_AGE if hi > now else self.max_age[source]
        if math.isinf(max_age):
            return False
        return (now - self._checked_at(source, item, vintage)).total_seconds() >= max_age

    # Sources.

    def coops(self, product: str, station: str, start: datetime, end: datetime, interval: str | None = None,
              datum: str = "MLLW", bin: int | None = None, quality: bool = False, max_age: float | None = None,
              pin: str | Mapping[str, Mapping[str, str]] | None = None) -> pd.DataFrame:
        """``coops.fetch`` through the archive. A past month is settled once every reading in it is verified.

        ``max_age`` (seconds) overrides when an archived month is fetched again: None for the defaults, 0 to fetch
        every month again now, ``math.inf`` never. ``pin`` reads a vintage set instead of the network."""
        query = {"product": product, "interval": interval, "bin": bin,
                 "datum": datum if product in coops.DATUM_PRODUCTS else None}
        tag = "-".join(_segment(str(v)) for v in (product, interval, bin, query["datum"]) if v is not None)
        items = [(f"{_segment(station)}/{tag}/{lo:%Y-%m}", lo, hi) for lo, hi in months(start, end)]
        now = _utc(self._now())

        def fetch(lo: pd.Timestamp, hi: pd.Timestamp) -> tuple[pd.DataFrame, str | None, bool, dict[str, Any]]:
            df = coops.fetch(product, station, lo.to_pydatetime(), hi.to_pydatetime(), interval=interval,
                             datum=datum, bin=bin, quality=True)
            settled = bool(hi <= now and len(df) and "quality" in df and (df["quality"] == "v").all())
            return df, coops.BASE_URL, settled, {"query": {**query, "station": station}}

        out = self._partitions("coops", items, fetch, start, end, max_age, pin)
        if not quality and "quality" in out:
            attrs = out.attrs
            out = out.drop(columns="quality")
            out.attrs = attrs
        return out

    def ndbc(self, station: str, start: datetime, end: datetime, product: str = "stdmet",
             get: ndbc.Getter | None = None, max_age: float | None = None,
             pin: str | Mapping[str, Mapping[str, str]] | None = None) -> pd.DataFrame:
        """``ndbc.fetch`` through the archive. A past month is settled once all its rows come from NDBC's yearly
        historical file. ``get``, ``max_age`` and ``pin`` as in ``ndbc.fetch`` and ``Archive.coops``."""
        if product not in ndbc.PRODUCTS:
            raise ValueError(f"unknown NDBC product {product!r}; one of {ndbc.PRODUCTS}")
        items = [(f"{_segment(station.lower())}/{product}/{lo:%Y-%m}", lo, hi) for lo, hi in months(start, end)]
        now = _utc(self._now())

        def fetch(lo: pd.Timestamp, hi: pd.Timestamp) -> tuple[pd.DataFrame, str | None, bool, dict[str, Any]]:
            df = ndbc.fetch(station, lo.to_pydatetime(), hi.to_pydatetime(), product, get=get)
            sources = list(df.attrs.get("sources") or [])
            settled = bool(hi <= now and sources and all("/data/historical/" in s for s in sources))
            return df, (sources[0] if len(sources) == 1 else ndbc.NDBC_URL), settled, \
                {"query": {"station": station, "product": product}}

        return self._partitions("ndbc", items, fetch, start, end, max_age, pin)

    def erddap(self, server: TabledapServer, dataset_id: str, start: datetime, end: datetime, columns: list[str],
               depth: bool = False, depth_range: tuple[float | None, float | None] | None = None,
               max_age: float | None = None,
               pin: str | Mapping[str, Mapping[str, str]] | None = None) -> pd.DataFrame:
        """``Erddap.fetch`` through the archive. ERDDAP servers can rewrite any record, so no month is settled: an
        archived month is fetched again after ``MAX_AGE["erddap"]`` and becomes a new vintage only if its rows
        changed. The query (columns and depth) is part of the item, as an 8-character hash."""
        query = {"columns": list(columns), "depth": bool(depth or depth_range),
                 "depth_range": list(depth_range) if depth_range else None}
        prefix = f"{_segment(server.host)}/{_segment(dataset_id)}/q{_short_hash(query)}"
        items = [(f"{prefix}/{lo:%Y-%m}", lo, hi) for lo, hi in months(start, end)]

        def fetch(lo: pd.Timestamp, hi: pd.Timestamp) -> tuple[pd.DataFrame, str | None, bool, dict[str, Any]]:
            a, b = lo.to_pydatetime(), hi.to_pydatetime()
            df = server.fetch(dataset_id, a, b, list(columns), depth=depth, depth_range=depth_range)
            url = server.query_url(dataset_id, a, b, list(columns), depth=depth, depth_range=depth_range)
            return df, url, False, {"query": {**query, "server": server.base_url, "dataset_id": dataset_id}}

        return self._partitions("erddap", items, fetch, start, end, max_age, pin)


__all__ = ["Archive", "VintageError", "VintageMissing", "VintageOffloaded", "months", "set_id", "to_csv",
           "from_csv", "MAX_AGE", "OPEN_MAX_AGE"]
