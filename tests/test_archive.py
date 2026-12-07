"""The vintage archive: restated sources keep every vintage, products record and pin their vintages. Offline: the
CO-OPS, NDBC and ERDDAP reads are replaced."""

import gzip
import json
import math
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from insitukit import archive, coops
from insitukit.archive import Archive, VintageMissing, VintageOffloaded

UTC = timezone.utc
NOV = datetime(2026, 11, 1, tzinfo=UTC)
DEC = datetime(2026, 12, 1, tzinfo=UTC)


class Clock:
    def __init__(self, t: datetime):
        self.t = t

    def __call__(self) -> datetime:
        return self.t


def water_level(values, quality):
    def fetch(product, station, start, end, interval=None, datum="MLLW", bin=None, quality=False):
        times = pd.date_range(start, periods=len(values), freq="6min")
        df = pd.DataFrame({"time": times, product: np.array(values, dtype=float)})
        if quality:
            df["quality"] = list(qualities)
        return df[(df["time"] >= pd.Timestamp(start)) & (df["time"] < pd.Timestamp(end))].reset_index(drop=True)

    qualities = quality
    calls = []

    def counted(*args, **kwargs):
        calls.append(args)
        return fetch(*args, **kwargs)

    counted.calls = calls  # type: ignore[attr-defined]
    return counted


def test_months_cover_the_window():
    assert archive.months(datetime(2026, 11, 20, tzinfo=UTC), datetime(2027, 1, 2, tzinfo=UTC)) == [
        (pd.Timestamp("2026-11-01", tz=UTC), pd.Timestamp("2026-12-01", tz=UTC)),
        (pd.Timestamp("2026-12-01", tz=UTC), pd.Timestamp("2027-01-01", tz=UTC)),
        (pd.Timestamp("2027-01-01", tz=UTC), pd.Timestamp("2027-02-01", tz=UTC)),
    ]


def test_csv_round_trip_is_lossless():
    df = pd.DataFrame({"time": pd.to_datetime(["2026-11-01T00:00Z", "2026-11-01T00:06Z"], utc=True),
                       "v": [0.1 + 0.2, np.nan], "quality": pd.Series(["p", None], dtype=object)})
    data, kinds = archive.to_csv(df)
    back = archive.from_csv(data, kinds)
    pd.testing.assert_frame_equal(back, df, check_dtype=False)
    assert back["v"].iloc[0] == 0.1 + 0.2
    assert back["quality"].iloc[1] is None
    assert archive.to_csv(back)[0] == data


def test_restated_coops_month_keeps_both_vintages(tmp_path, monkeypatch):
    clock = Clock(datetime(2026, 12, 7, tzinfo=UTC))
    arc = Archive(tmp_path, now=clock)
    item = "8461490/water_level-MLLW/2026-11"

    monkeypatch.setattr(coops, "fetch", water_level([0.80, 0.81, 0.82], ["p", "p", "p"]))
    first = arc.coops("water_level", "8461490", NOV, DEC)
    assert first["water_level"].tolist() == [0.80, 0.81, 0.82]
    assert "quality" not in first
    old = first.attrs["vintages"]["coops"][item]

    # Within a day the preliminary month is served from the archive.
    clock.t += timedelta(hours=2)
    monkeypatch.setattr(coops, "fetch", water_level([0.79, 0.81, 0.83], ["v", "v", "v"]))
    assert arc.coops("water_level", "8461490", NOV, DEC).attrs["vintages"]["coops"][item] == old

    # After a day it is fetched again; CO-OPS has verified and changed two readings.
    clock.t += timedelta(days=1)
    second = arc.coops("water_level", "8461490", NOV, DEC, quality=True)
    new = second.attrs["vintages"]["coops"][item]
    assert new != old
    assert second["water_level"].tolist() == [0.79, 0.81, 0.83]
    assert second["quality"].tolist() == ["v", "v", "v"]
    assert arc.vintages("coops", item) == [old, new]

    # Both vintages are on disk and readable, each with its own record.
    assert arc.read("coops", item, old)["water_level"].tolist() == [0.80, 0.81, 0.82]
    assert arc.meta("coops", item, old)["settled"] is False
    assert arc.meta("coops", item, new)["settled"] is True
    meta = arc.meta("coops", item, new)
    raw = gzip.decompress((tmp_path / "coops" / "archive" / item / new / "data.csv.gz").read_bytes())
    assert meta["sha256"].startswith(new.split("-")[1])
    assert meta["bytes"] == len(raw)
    assert meta["query"]["station"] == "8461490"
    assert meta["window"] == ["2026-11-01T00:00:00Z", "2026-12-01T00:00:00Z"]


def test_settled_month_is_not_fetched_again(tmp_path, monkeypatch):
    clock = Clock(datetime(2026, 12, 7, tzinfo=UTC))
    arc = Archive(tmp_path, now=clock)
    fake = water_level([0.79, 0.81], ["v", "v"])
    monkeypatch.setattr(coops, "fetch", fake)
    arc.coops("water_level", "8461490", NOV, DEC)
    clock.t += timedelta(days=400)
    arc.coops("water_level", "8461490", NOV, DEC)
    assert len(fake.calls) == 1
    arc.coops("water_level", "8461490", NOV, DEC, max_age=0)
    assert len(fake.calls) == 2


def test_unchanged_refetch_adds_no_vintage(tmp_path):
    clock = Clock(datetime(2026, 12, 7, tzinfo=UTC))
    arc = Archive(tmp_path, now=clock)

    class Server:
        base_url = "https://erddap.example.org/erddap"
        host = "erddap.example.org"
        rows = [12.0, 12.5]

        def fetch(self, dataset_id, start, end, columns, depth=False, depth_range=None, fmt=None):
            df = pd.DataFrame({"time": pd.date_range(start, periods=2, freq="h"), columns[0]: self.rows})
            df.attrs["units"] = {"time": "UTC", columns[0]: "degree_C"}
            return df

        def query_url(self, dataset_id, start, end, columns, depth=False, depth_range=None, fmt=None):
            return f"{self.base_url}/tabledap/{dataset_id}.csv"

    server = Server()
    first = arc.erddap(server, "A01_met", NOV, DEC, ["air_temperature"])
    (item, v1), = first.attrs["vintages"]["erddap"].items()
    assert item.startswith("erddap.example.org/A01_met/q")
    assert first.attrs["units"]["air_temperature"] == "degree_C"

    clock.t += timedelta(days=31)
    arc.erddap(server, "A01_met", NOV, DEC, ["air_temperature"])
    assert arc.vintages("erddap", item) == [v1]
    checked = json.loads((tmp_path / "erddap" / "archive" / item / "checked.json").read_text())
    assert checked == {"vintage": v1, "checked_at": "2027-01-07T00:00:00Z"}

    # The server rewrites an old record: a new vintage, the old one kept.
    clock.t += timedelta(days=31)
    server.rows = [12.0, 12.4]
    third = arc.erddap(server, "A01_met", NOV, DEC, ["air_temperature"])
    v3 = third.attrs["vintages"]["erddap"][item]
    assert arc.vintages("erddap", item) == [v1, v3]


def test_ndbc_real_time_month_is_restated_by_the_yearly_file(tmp_path):
    clock = Clock(datetime(2026, 12, 7, tzinfo=UTC))
    arc = Archive(tmp_path, now=clock)
    header = "#YY  MM DD hh mm WDIR WSPD\n#yr  mo dy hr mn degT m/s\n"
    realtime = header + "2026 11 02 00 00 200  6.0\n2026 11 02 00 10 210  7.0\n"
    historical = header + "2026 11 02 00 00 200  6.1\n2026 11 02 00 10 210  7.0\n"
    files = {"realtime2": realtime}

    def get(url):
        return next((text for key, text in files.items() if key in url), None)

    first = arc.ndbc("44025", NOV, DEC, get=get)
    item = "44025/stdmet/2026-11"
    old = first.attrs["vintages"]["ndbc"][item]
    assert arc.meta("ndbc", item, old)["settled"] is False

    files["historical"] = historical
    clock.t += timedelta(days=2)
    second = arc.ndbc("44025", NOV, DEC, get=get)
    new = second.attrs["vintages"]["ndbc"][item]
    assert arc.vintages("ndbc", item) == [old, new]
    assert second["WSPD"].tolist() == [6.1, 7.0]
    assert arc.meta("ndbc", item, new)["settled"] is True
    assert any("/data/historical/" in s for s in second.attrs["sources"])


def test_product_records_its_vintages_and_rebuilds_from_them(tmp_path, monkeypatch):
    clock = Clock(datetime(2026, 12, 7, tzinfo=UTC))
    arc = Archive(tmp_path, now=clock)
    monkeypatch.setattr(coops, "fetch", water_level([0.80, 0.81], ["p", "p"]))
    level = arc.coops("water_level", "8461490", datetime(2026, 10, 15, tzinfo=UTC), DEC)
    monkeypatch.setattr(coops, "fetch", water_level([5.0, 6.0], [None, None]))
    wind = arc.coops("air_temperature", "8461490", NOV, DEC)

    sid = arc.record(level, wind)
    pinned = arc.load_set(sid)
    assert set(pinned["coops"]) == {"8461490/water_level-MLLW/2026-10", "8461490/water_level-MLLW/2026-11",
                                    "8461490/air_temperature/2026-11"}
    assert (tmp_path / "vintage_sets" / f"{sid}.json").exists()
    assert arc.record(level, wind) == sid  # written once, same ID

    # Upstream restates the month; the latest read changes, the pinned read does not and makes no request.
    clock.t += timedelta(days=2)
    fake = water_level([0.70, 0.71], ["v", "v"])
    monkeypatch.setattr(coops, "fetch", fake)
    latest = arc.coops("water_level", "8461490", datetime(2026, 10, 15, tzinfo=UTC), DEC)
    assert latest["water_level"].tolist()[-2:] == [0.70, 0.71]
    calls = len(fake.calls)
    rebuilt = arc.coops("water_level", "8461490", datetime(2026, 10, 15, tzinfo=UTC), DEC, pin=sid)
    pd.testing.assert_frame_equal(rebuilt, level)
    assert len(fake.calls) == calls
    assert rebuilt.attrs["vintages"]["coops"] == level.attrs["vintages"]["coops"]


def test_pin_without_the_item_or_with_offloaded_data_raises(tmp_path, monkeypatch):
    arc = Archive(tmp_path, now=Clock(datetime(2026, 12, 7, tzinfo=UTC)))
    monkeypatch.setattr(coops, "fetch", water_level([0.80], ["v"]))
    df = arc.coops("water_level", "8461490", NOV, DEC)
    sid = df.attrs["vintage_set"]
    with pytest.raises(VintageMissing):
        arc.coops("water_level", "8461490", datetime(2026, 10, 1, tzinfo=UTC), DEC, pin=sid)
    with pytest.raises(VintageMissing):
        arc.load_set("0" * 16)

    (item, vintage), = df.attrs["vintages"]["coops"].items()
    meta_path = tmp_path / "coops" / "archive" / item / vintage / "vintage.json"
    meta = json.loads(meta_path.read_text())
    meta["location"] = "gs://bucket/insitukit/coops/archive/" + item + "/" + vintage
    meta_path.write_text(json.dumps(meta))
    with pytest.raises(VintageOffloaded) as err:
        arc.coops("water_level", "8461490", NOV, DEC, pin=sid)
    assert err.value.location.startswith("gs://")


def test_never_refetch_reads_the_archive_only(tmp_path, monkeypatch):
    clock = Clock(datetime(2026, 12, 7, tzinfo=UTC))
    arc = Archive(tmp_path, now=clock)
    fake = water_level([0.80], ["p"])
    monkeypatch.setattr(coops, "fetch", fake)
    arc.coops("water_level", "8461490", NOV, DEC)
    clock.t += timedelta(days=30)
    arc.coops("water_level", "8461490", NOV, DEC, max_age=math.inf)
    assert len(fake.calls) == 1
