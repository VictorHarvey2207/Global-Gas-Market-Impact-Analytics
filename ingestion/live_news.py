import io
import json
import re
import time
import zipfile
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

from messify import messify_news

producer = KafkaProducer(bootstrap_servers="kafka:9092",
                         value_serializer=lambda record: json.dumps(record).encode("utf-8"),
                         linger_ms=50)
sent = 0


def send_article(article):
    global sent

    record = {"source": "gdelt"}
    record.update(article)
    record["ingested_at"] = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()

    # add the mess on purpose, then send
    for r in messify_news(record):
        producer.send("live-news", value=r)
        sent = sent + 1


def read_articles(text, stamp):
    # all articles of one file get the time of the file
    published = datetime.strptime(stamp, "%Y%m%d%H%M%S").strftime("%Y-%m-%dT%H:%M:%SZ")

    articles = []
    for line in text.split("\n"):
        fields = line.split("\t")

        # a good line has 27 columns
        if len(fields) != 27:
            continue

        # the headline is inside the last column
        title = None
        match = re.search("<PAGE_TITLE>(.*?)</PAGE_TITLE>", fields[26], re.S)
        if match:
            title = match.group(1).strip()

        # keep only the energy and economy themes
        themes = set()
        for theme in fields[7].split(";"):
            if theme != "" and re.search("^(ENV_|ECON_)|OIL|GAS|ENERGY|INFLATION", theme):
                themes.add(theme.split(",")[0])
        themes = sorted(themes)

        # the tone is the first number of column 16
        tone = fields[15].split(",")[0]
        if tone == "":
            tone = None

        articles.append({"item_id": fields[0], "published": published, "domain": fields[3], "url": fields[4],
                         "title": title, "themes": ";".join(themes), "tone": tone})

    return articles


def load_file(stamp):
    # download one 15 minute file
    url = "https://data.gdeltproject.org/gdeltv2/" + stamp + ".gkg.csv.zip"
    response = requests.get(url, headers={"User-Agent": "market-data-pipeline/1.0"}, timeout=90)
    if response.status_code != 200:
        return None

    # the zip holds one file
    zip_file = zipfile.ZipFile(io.BytesIO(response.content))
    text = zip_file.read(zip_file.namelist()[0]).decode("utf-8", errors="replace")

    # send every article to kafka
    articles = read_articles(text, stamp)
    for article in articles:
        send_article(article)
    producer.flush()

    print(stamp, "sent", len(articles), "articles,", sent, "in total", flush=True)
    return len(articles)


def latest_stamp():
    # the newest file is named in lastupdate.txt
    text = requests.get("https://data.gdeltproject.org/gdeltv2/lastupdate.txt",
                        headers={"User-Agent": "market-data-pipeline/1.0"}, timeout=30).text
    match = re.search("/(\\d{14})\\.gkg\\.csv\\.zip", text)
    if match:
        return match.group(1)
    return None


seen = set()

# check every minute if there is a new file
while True:
    try:
        stamp = latest_stamp()
        if stamp and stamp not in seen:
            if load_file(stamp) is not None:
                seen.add(stamp)
    except requests.RequestException as error:
        print("could not check for news, trying again:", error, flush=True)

    time.sleep(60)
