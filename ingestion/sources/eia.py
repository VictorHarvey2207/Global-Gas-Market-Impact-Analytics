import requests

import producer
from catalog import EIA_SERIES


# download the rows of one series, the api gives at most 5000 rows at a time and the newest rows come first
# a recent download is only the newest 300 rows
def download(series_id, recent):
    rows = []
    offset = 0
    size = 5000
    if recent:
        size = 300

    while True:
        response = requests.get("https://api.eia.gov/v2/seriesid/" + series_id, timeout=30,
                                params={"api_key": "pbCjJGMGQMmMBQGLWjNTHQh7Dp9ncPNwjNtt9qLc", "length": size, "offset": offset})
        response.raise_for_status()
        result = response.json()
        if "response" not in result:
            raise ValueError(result)

        page = result["response"]["data"]
        rows.extend(page)
        offset = offset + len(page)

        # the last page has fewer rows than we asked for
        if recent or len(page) < size:
            return rows


def fetch(recent):
    count = 0
    for series_id, name in EIA_SERIES.items():
        try:
            rows = download(series_id, recent)
        except (requests.RequestException, ValueError) as error:
            print("EIA error for", name, error)
            continue

        # send every row as it is, empty values too
        for row in rows:
            producer.publish("eia", name, row.get("period"), row.get("value"), series_id=series_id,
                             unit=row.get("units"), description=row.get("series-description"))
            count = count + 1

    print("EIA:", count, "observations")
    return count
