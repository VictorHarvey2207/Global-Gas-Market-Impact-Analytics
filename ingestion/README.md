# Ingestion

These files get the data and send it to kafka.

- run.py : gets eia, fred and yahoo data and sends it to the kafka topic market-data
  - `python run.py history` gets the full history (run it once)
  - `python run.py daily` gets only the last 400 days (runs every day)
- live_news.py : gets the gdelt news and sends it to the kafka topic live-news, it keeps running
- producer.py : sends the records to kafka
- messify.py : adds mess to the data on purpose (wrong dates, missing values, repeats, wrong numbers)
- catalog.py : the list of all series and their official names
- sources/ : one file for each source (eia.py, fred.py, yahoo_finance.py)

The messy data is on purpose, the professor wants us to clean it. The mess is always the same because the random seed is fixed.

On kubernetes `run.py history` runs as a job and `run.py daily` as a cronjob every day at 06:00 (k8s/50-jobs.yaml). live_news.py runs as a deployment (k8s/40-streams.yaml).

The daily job sends 400 days and not only the new rows because some series are published late (gdp, cpi, weekly data) and the date of a row is not the day it was published. The days we already have are removed in spark.
