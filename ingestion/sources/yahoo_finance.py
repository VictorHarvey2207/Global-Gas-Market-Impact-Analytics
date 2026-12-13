from datetime import datetime, timedelta

import yfinance as yf

import producer
from catalog import YAHOO_FIELDS, YAHOO_TICKERS


def fetch(recent):
    # download all tickers, the full history or only the last 400 days
    if recent:
        start = (datetime.now() - timedelta(days=400)).strftime("%Y-%m-%d")
        data = yf.download(list(YAHOO_TICKERS), start=start, interval="1d", auto_adjust=False, actions=True, progress=False)
    else:
        data = yf.download(list(YAHOO_TICKERS), period="max", interval="1d", auto_adjust=False, actions=True, progress=False)
    if data.empty:
        print("Yahoo Finance gave no data")
        return 0

    count = 0
    for field in YAHOO_FIELDS:
        if field not in data:
            continue

        # one row per day, days without a price stay empty on purpose
        table = data[field]

        for ticker, name in YAHOO_TICKERS.items():
            if ticker not in table.columns:
                continue

            # the closing price keeps the plain name, the others get the field name added
            label = name
            if field != "Close":
                label = name + " " + field

            for day, value in table[ticker].items():
                producer.publish("yfinance", label, day.date(), value, series_id=ticker)
                count = count + 1

    print("Yahoo Finance:", count, "observations")
    return count
