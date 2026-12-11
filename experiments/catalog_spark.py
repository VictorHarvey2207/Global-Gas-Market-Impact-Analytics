"""Catalog enrichment for the Spark lab, derived from the ingestion identifiers."""
from ingestion.catalog import EIA_SERIES, FRED_SERIES, YAHOO_FIELDS, YAHOO_TICKERS, indicator_key

SCHEMA = ("source string, series_id string, measure string, display_name string, catalog_name_key string,"
          " canonical_unit string, native_frequency string, value_kind string, change_kind string, "
          "catalog_aggregation string, sentinel_policy string, outlier_policy string")
RATE_IDS = {"DPRIME","T10YIE","T5YIE","DFF","DGS10","DGS1","UNRATE"}
FREQUENCY = {"CPIAUCSL":"monthly","UNRATE":"monthly","GDP":"quarterly","GASREGW":"weekly"}
FRED_UNITS = {"DCOILWTICO":"USD/bbl","DHHNGSP":"USD/MMBtu","GASREGW":"USD/gal",
              "CPIAUCSL":"index","GDP":"billion USD"}


def catalog_rows():
    rows = []
    def add(source, sid, measure, name, unit, frequency, kind, change):
        sentinel = "negative_codes_only" if kind in ("volume","index","gdp") else "exact_codes"
        rows.append((source, sid, measure, name, indicator_key(name), unit, frequency,
                     kind, change, "mean_of_nonflagged_observations", sentinel, "causal_5"))
    for sid, name in EIA_SERIES.items():
        unit = "USD/MMBtu" if sid.startswith("NG.") else "USD/bbl"
        freq = {"D":"daily","W":"weekly","M":"monthly"}[sid[-1]]
        add("eia",sid,"value",name,unit,freq,"price","pct")
    for sid, name in FRED_SERIES.items():
        kind = {"CPIAUCSL":"index","GDP":"gdp","UNRATE":"unemployment"}.get(
            sid,"rate" if sid in RATE_IDS else "price")
        add("fred",sid,"value",name,"%" if sid in RATE_IDS else FRED_UNITS[sid],
            FREQUENCY.get(sid,"daily"),kind,"diff" if sid in RATE_IDS else "pct")
    for sid, name in YAHOO_TICKERS.items():
        for measure in YAHOO_FIELDS:
            kind = "volume" if measure == "Volume" else "price" if sid.endswith("=F") else "index"
            unit = {"volume":"reported volume","index":"index points"}.get(
                kind, "USD/MMBtu" if sid == "NG=F" else "USD/bbl")
            add("yfinance",sid,measure,name if measure == "Close" else f"{name} {measure}",
                unit,"daily",kind,"pct")
    return rows
