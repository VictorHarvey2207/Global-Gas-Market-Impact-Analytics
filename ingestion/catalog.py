import re

# eia series id -> name
EIA_SERIES = {
    "PET.RBRTE.D": "Brent Crude Oil",
    "PET.RWTC.D": "Cushing WTI Crude Oil",
    "NG.RNGWHHD.D": "Henry Hub Natural Gas",
    "PET.RBRTE.W": "Brent Crude Oil Weekly",
    "PET.RWTC.W": "Cushing WTI Crude Oil Weekly",
    "NG.RNGWHHD.W": "Henry Hub Natural Gas Weekly",
    "PET.RBRTE.M": "Brent Crude Oil Monthly",
    "PET.RWTC.M": "Cushing WTI Crude Oil Monthly",
    "NG.RNGWHHD.M": "Henry Hub Natural Gas Monthly",
}

# fred series id -> name
FRED_SERIES = {
    "DPRIME": "Bank Prime Loan Rate",            # daily
    "T10YIE": "10-Year Breakeven Inflation",     # daily
    "T5YIE": "5-Year Breakeven Inflation",       # daily
    "DFF": "Federal Funds Rate",                 # daily
    "DGS10": "10-Year Treasury Yield",           # daily
    "DGS1": "1-Year Treasury Yield",             # daily
    "DCOILWTICO": "FRED WTI Crude Oil",          # daily (overlaps EIA)
    "DHHNGSP": "FRED Henry Hub Natural Gas",     # daily (overlaps EIA)
    "GASREGW": "US Regular Gas Price",           # weekly
    "CPIAUCSL": "CPI All Urban Consumers",       # monthly
    "UNRATE": "Unemployment Rate",               # monthly
    "GDP": "Gross Domestic Product",             # quarterly
}

# yahoo ticker -> name, and the fields we take for each ticker
YAHOO_TICKERS = {
    "^DJI": "Dow Jones",
    "^IXIC": "NASDAQ",
    "^GSPC": "S&P 500",
    "^FTSE": "FTSE 100",
    "^GDAXI": "DAX",
    "^N225": "Nikkei 225",
    "CL=F": "WTI Crude Futures",
    "NG=F": "Natural Gas Futures",
}
YAHOO_FIELDS = ("Close", "Adj Close", "Volume")


# a key for a name: only lower case letters and digits, & read as and (every spelling of a name gives the same key)
def indicator_key(name):
    name = name.lower()
    name = name.replace("&", "and")
    return re.sub("[^a-z0-9]", "", name)


# the official name for each key
def indicator_names():
    names = []
    for name in EIA_SERIES.values():
        names.append(name)
    for name in FRED_SERIES.values():
        names.append(name)

    # yahoo has a name per field, the closing price keeps the plain name
    for name in YAHOO_TICKERS.values():
        for field in YAHOO_FIELDS:
            if field == "Close":
                names.append(name)
            else:
                names.append(name + " " + field)

    result = {}
    for name in names:
        result[indicator_key(name)] = name
    return result
