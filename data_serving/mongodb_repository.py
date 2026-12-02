from configuration.settings import MONGO_URI, MONGO_DATABASE


def connect_database():
    from pymongo import MongoClient
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)[MONGO_DATABASE]


def upsert_rows(mongo_database, collection, rows, key_fields):
    from pymongo import ReplaceOne
    from datetime import date, datetime
    write_batch = []
    for row in rows:
        document = row.asDict(recursive=True)
        for name, value in document.items():
            if isinstance(value, date) and not isinstance(value, datetime):
                document[name] = value.isoformat()
        document['_id'] = '|'.join(str(document[field_name]) for field_name in key_fields)
        write_batch.append(ReplaceOne({'_id':document['_id']},document,upsert=True))
        if len(write_batch) >= 500:
            mongo_database[collection].bulk_write(write_batch,ordered=False)
            write_batch.clear()
    if write_batch:
        mongo_database[collection].bulk_write(write_batch,ordered=False)
