from mongodb_repository import connect_database


db = connect_database()
try:
    db.monthly.create_index([('source', 1), ('series_id', 1), ('month', 1)], name='series_month')
    db.headlines.create_index([('published', -1)], name='published')
    db.news_15m.create_index([('window_start', -1)], name='window_start')
    print('indexes created', flush=True)
finally:
    db.client.close()
