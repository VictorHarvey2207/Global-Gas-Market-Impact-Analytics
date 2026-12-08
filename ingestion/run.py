import sys

import producer
from sources import eia, fred, yahoo_finance

# "history" gets everything, "daily" gets only the last 400 days
if len(sys.argv) != 2 or sys.argv[1] not in ["history", "daily"]:
    print("use: python run.py history   or   python run.py daily")
    sys.exit(1)

recent = sys.argv[1] == "daily"
total = 0

# get the data of each source, if one fails the others still run
for name, fetch in [("yahoo_finance", yahoo_finance.fetch), ("fred", fred.fetch), ("eia", eia.fetch)]:
    try:
        total = total + fetch(recent)
    except Exception as error:
        print("source", name, "failed:", error)

# send everything to kafka
producer.send_all()
print("total observations published:", total)
