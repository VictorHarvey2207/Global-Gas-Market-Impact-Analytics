import random
from datetime import datetime, timezone

# same seed every time, so the mess is the same on every run
rng = random.Random(42)


def name_variant(name):
    # change how the name is written
    options = [name.lower(), name.upper(), " " + name, name + " ", name.replace(" ", "_"), name.replace(" ", ""), name.replace("&", "and")]
    return rng.choice(options)


def source_variant(source):
    # change how the source is written
    options = [source.upper(), source.capitalize(), source + "_api", " " + source]
    return rng.choice(options)


def reformat_date(text):
    # only dates like 2024-01-05 can be rewritten
    try:
        d = datetime.strptime(str(text)[:10], "%Y-%m-%d")
    except ValueError:
        return text

    bad_date = rng.choice(["TBD", "", "unknown", "0000-00-00"])
    options = [
        d.strftime("%m/%d/%Y"),
        d.strftime("%m/%d/%Y"),
        d.strftime("%d-%b-%Y"),
        d.strftime("%Y%m%d"),
        d.strftime("%Y/%m/%d"),
        d.strftime("%d.%m.%Y"),
        d.strftime("%B %d, %Y"),
        d.strftime("%Y-%m-%dT%H:%M:%SZ"),
        bad_date,
    ]
    return rng.choice(options)


def change_value(value):
    r = rng.random()

    # 2% missing
    if r < 0.02:
        return None
    r = r - 0.02

    # 1.5% text that is not a number
    if r < 0.015:
        return rng.choice(["N/A", "n/a", "null", "NULL", "", ".", "--", "NaN", "missing"])
    r = r - 0.015

    # 1% fake "no data" number
    if r < 0.01:
        return rng.choice(["-999", "-9999", "0", "999999"])
    r = r - 0.01

    # 0.5% value that is far too big or too small
    if r < 0.005:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return value
        return str(rng.choice([number * 100, number / 100, -abs(number), number * 1000]))
    r = r - 0.005

    # 4% number written in a different way
    if r < 0.04:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return value
        options = [format(number, ",.2f"), " " + str(value) + " ", "$" + format(number, ".2f"), format(number, ".2f") + "%", format(number, "e")]
        return rng.choice(options)

    return value


def messify(record):
    # returns the record, changed, and sometimes a repeat of it
    record = dict(record)

    if rng.random() < 0.05:
        record["indicator"] = name_variant(record["indicator"])

    if rng.random() < 0.03:
        record["source"] = source_variant(record["source"])

    if rng.random() < 0.18:
        record["date"] = reformat_date(record["date"])

    record["value"] = change_value(record["value"])

    result = [record]
    r = rng.random()

    if r < 0.03:
        # exact repeat
        result.append(dict(record))
    elif r < 0.03 + 0.01:
        # repeat with a slightly different value
        repeat = dict(record)
        try:
            number = float(record["value"])
            repeat["value"] = str(round(number * rng.uniform(0.97, 1.03), 4))
        except (TypeError, ValueError):
            pass
        repeat["ingested_at"] = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
        result.append(repeat)

    return result


def shuffle_buffer(buffer):
    # shuffle in groups of 500, so the records arrive out of order
    result = []
    for i in range(0, len(buffer), 500):
        group = buffer[i:i + 500]
        rng.shuffle(group)
        result.extend(group)
    return result


def messify_news(record):
    # news records: a bad time, a missing id, a bad tone, or a repeat
    record = dict(record)
    r = rng.random()

    if r < 0.02:
        record["published"] = rng.choice(["TBD", "", "unknown", "0000-00-00", "yesterday"])
    elif r - 0.02 < 0.01:
        record["item_id"] = None
    elif r - 0.02 - 0.01 < 0.03:
        record["tone"] = rng.choice(["N/A", "n/a", "null", "NULL", "", ".", "--", "NaN", "missing"])

    result = [record]
    if rng.random() < 0.03:
        result.append(dict(record))

    return result
