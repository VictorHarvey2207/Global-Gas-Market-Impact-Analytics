"""Freeze public historical data or a labeled fixture before replaying to the lab."""
import argparse
import csv
import hashlib
import io
import json
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from random import Random
from urllib.request import urlopen

from ingestion import catalog, messify

SERIES = {
    "DHHNGSP": ("eia", "NG.RNGWHHD.D", "USD/MMBtu"),
    "DCOILWTICO": ("eia", "PET.RWTC.D", "USD/bbl"),
    "DCOILBRENTEU": ("eia", "PET.RBRTE.D", "USD/bbl"),
    **{sid: ("fred", sid, "%") for sid in ("DFF", "DGS10", "T10YIE", "UNRATE")},
    "CPIAUCSL": ("fred", "CPIAUCSL", "index"),
    "SP500": ("yfinance", "^GSPC", None),
}
START, END, AS_OF = "2014-01-01", "2025-12-31", "2026-01-01"
STAMP = "2025-12-31T15:00:00"
SEED = 42


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")


def encode(record):
    return json.dumps(record, ensure_ascii=False, separators=(",", ":"))


def fingerprint(payloads):
    hasher = hashlib.sha256()
    for payload in payloads:
        value = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        hasher.update(len(value).to_bytes(8, "big"))
        hasher.update(value)
    return hasher.hexdigest()


def record(source, sid, day, value, unit=None, name=None, stamp=STAMP):
    names = {"eia": catalog.EIA_SERIES, "fred": catalog.FRED_SERIES, "yfinance": catalog.YAHOO_TICKERS}
    return dict(source=source, series_id=sid, indicator=name or names[source][sid], date=str(day),
                value=str(value) if value is not None else None, ingested_at=stamp,
                unit=unit, description=None)


def public_snapshot(root):
    # Capture mechanically reproduced Messify output. Fix its test clock to preserve the payload.
    class FrozenClock(datetime):
        @staticmethod
        def now(tz):
            assert tz == timezone.utc
            return datetime.fromisoformat(STAMP).replace(tzinfo=tz)

    messify.datetime = FrozenClock
    messify.rng = Random(SEED)
    records, sources = [], {}
    downloads = root / "sources"
    downloads.mkdir()

    def fetch(code):
        url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={code}&cosd={START}&coed={END}"
        with urlopen(url, timeout=25) as response:
            return code, url, response.read()

    with ThreadPoolExecutor(max_workers=5) as pool:
        for code, url, content in pool.map(fetch, SERIES):
            (downloads / f"{code}.csv").write_bytes(content)
            reader = csv.reader(io.StringIO(content.decode("utf-8-sig")))
            assert next(reader)[1] == code, code
            source, sid, unit = SERIES[code]
            count = 0
            for day, value in reader:
                if not START <= day <= END or value in ("", "."):
                    continue
                float(value)
                records.extend(messify.messify(record(source, sid, day, value, unit)))
                count += 1
            assert count, code
            sources[code] = dict(url=url, observations=count, sha256=hashlib.sha256(content).hexdigest(),
                                 schema_identity=[source, sid])
    payloads = [encode(r) for r in messify.shuffle_buffer(records)]
    return [payloads], dict(provenance="real public observations + reproducible test Messify",
                            sources=sources, start=START, observation_cutoff=END,
                            as_of=AS_OF, seed=SEED, payload_clock=STAMP)


def fixture(root):
    batches, truth = [[], [], []], []
    def add(batch, row, kind="valid", original=None):
        index = sum(len(b) for b in batches[:batch + 1])
        batches[batch].append(row if isinstance(row, str) else encode(row))
        truth.append(dict(ordinal=index, kind=kind, original=original if original is not None else row))

    def gas(day, price, stamp=STAMP, sid="NG.RNGWHHD.D"):
        return record("eia", sid, day, price, "USD/MMBtu", stamp=stamp)

    # All fixture batch 0 rows precede batch 1. Reference values are kept outside payloads.
    for i in range(38):
        day = date(2025, 10, 1) + timedelta(days=i)
        original = gas(day, 3 + (i % 7) / 10)
        row = dict(original)
        kind = "valid"
        if i in (7, 14, 21, 28):
            factor = {7: 100, 14: .01, 21: -1, 28: 1000}[i]
            row["value"] = str(float(row["value"]) * factor)
            kind = "outlier"
        elif i in (8, 9, 10, 11, 12, 13):
            row.update(source="EIA_api", indicator=" HENRY_HUB_NATURAL_GAS ")
            row["date"] = day.strftime({8:"%m/%d/%Y",9:"%Y/%m/%d",10:"%d-%b-%Y",
                                       11:"%Y%m%d",12:"%d.%m.%Y",13:"%B %d, %Y"}[i])
            row["value"] = f'${float(row["value"]):.2f}%'
            kind = "recoverable"
        add(0, row, kind, original)

    for i, value in enumerate((None, "junk", "NaN", "Infinity", -999, -9999, 999999, "0")):
        add(0, gas(f"2025-09-{i+1:02d}", value), "sentinel" if i >= 4 else "invalid_value")
    add(0, gas("TBD", None), "multiple_errors")
    add(0, "{not-json", "invalid_json", {})
    add(0, dict(gas("2025-09-12", 3), series_id=None), "missing_identifier")
    add(0, dict(gas("2025-09-13", 3), series_id="OTHER"), "unknown_identifier")
    add(0, dict(gas("2025-09-14", 3), unit="EUR"), "unit_mismatch")
    add(0, dict(gas("2025-09-15", 3), ingested_at="bad"), "bad_timestamp")
    for i in range(7):
        add(0, record("fred", "DFF", f"2025-10-{i+1:02d}", 0 if i < 6 else 1, "%"))
    for i in range(7):
        add(0, record("eia", "PET.RWTC.D", f"2025-10-{i+1:02d}", -37 if i == 6 else 25, "USD/bbl"))
    for i in range(6):
        add(0, record("yfinance", "^GSPC", f"2025-10-{i+1:02d}", 1_000_000,
                      name="S&P 500 Volume"))
    shuffled = list(zip(batches[0], truth))
    Random(31).shuffle(shuffled)
    batches[0] = [p for p, _ in shuffled]
    truth = [dict(label, ordinal=i) for i, (_, label) in enumerate(shuffled)]
    # Cross-microbatch business duplicates use the real accepted message from batch 0.
    add(1, gas("2025-10-02", 3.1), "exact_duplicate")
    add(1, gas("2025-10-03", 3.24), "conflicting_duplicate")
    add(1, gas("2025-11-09", 3.44, "2029-02-01T00:00:00"), "clock_advance")
    add(2, gas("2025-11-10", 3.5), "late")
    add(2, gas("2025-10-02", 3.1, "2029-02-01T00:00:01"), "expired_key")
    dump(root / "truth.json", truth)
    return batches, dict(provenance="synthetic labeled fixture", as_of="2026-01-01",
                         observation_cutoff="2025-12-31", seed=31, stress_clock="2029-02-01")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=["real", "fixture"])
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    batches, meta = (public_snapshot if args.kind == "real" else fixture)(args.output)
    all_payloads = [p for batch in batches for p in batch]
    for i, batch in enumerate(batches):
        (args.output / f"batch-{i:03}.ndjson").write_bytes(("\n".join(batch) + "\n").encode("utf-8"))
    counts = Counter()
    for text in all_payloads:
        try:
            row = json.loads(text)
            counts[str(row.get("series_id"))] += 1
        except json.JSONDecodeError:
            counts["invalid_json"] += 1
    dump(args.output / "manifest.json", dict(meta, snapshot_id=args.output.name, encoding="UTF-8",
         count=len(all_payloads), batches=list(map(len, batches)), payload_counts=counts,
         payload_sha256=fingerprint(all_payloads),
         fingerprint_policy="Kafka offset order, uint64 big-endian byte length + payload"))


if __name__ == "__main__":
    main()
