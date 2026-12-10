import os

from pymongo import MongoClient


def connect_database():
    uri = os.getenv('MONGO_URI', 'mongodb://mongodb:27017')
    client = MongoClient(uri, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000,
                         socketTimeoutMS=30000, maxPoolSize=10, retryReads=True)
    return client['market']
