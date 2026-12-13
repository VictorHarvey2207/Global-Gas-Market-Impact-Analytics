from datetime import datetime, timedelta
from io import StringIO

import pandas as pd
import requests

import producer
from catalog import FRED_SERIES


def fetch(recent):
    count = 0

    # a recent download starts 400 days ago (slow series like gdp are published weeks late)
    start = (datetime.now() - timedelta(days=400)).strftime("%Y-%m-%d")
    for series_id, name in FRED_SERIES.items():
        # download the series as a csv file
        try:
            params = {"id": series_id}
            if recent:
                params["cosd"] = start
            response = requests.get("https://fred.stlouisfed.org/graph/fredgraph.csv", params=params, timeout=30)
            response.raise_for_status()
            # read everything as text, so empty values and "." stay as they are
            df = pd.read_csv(StringIO(response.text), dtype=str, keep_default_na=False)
        except requests.RequestException as error:
            print("FRED error for", series_id, error)
            continue

        # the date column has one of two names
        date_column = "DATE"
        if "observation_date" in df.columns:
            date_column = "observation_date"

        if series_id not in df.columns or date_column not in df.columns:
            print("FRED: unexpected answer for", series_id)
            continue

        # send every row as it is, empty values too
        for date, value in zip(df[date_column], df[series_id]):
            producer.publish("fred", name, date, value, series_id=series_id)
            count = count + 1

    print("FRED:", count, "observations")
    return count
