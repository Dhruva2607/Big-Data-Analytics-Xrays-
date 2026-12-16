"""
MongoDB Connection and Health Check Module.
Provides centralized MongoDB client access with graceful error handling.
"""

import sys
from pathlib import Path
try:
    from pymongo import MongoClient
    from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError
    PYMONGO_AVAILABLE = True
except ImportError:
    MongoClient = None
    ConnectionFailure = Exception
    ServerSelectionTimeoutError = Exception
    PYMONGO_AVAILABLE = False

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

def get_mongo_client(uri=None, timeout_ms=3000):
    """
    Establish and return a PyMongo MongoClient instance.
    """
    if not PYMONGO_AVAILABLE:
        raise ImportError("PyMongo is not installed. Please install it via `pip install pymongo`.")
    connection_uri = uri or config.MONGO_URI
    client = MongoClient(connection_uri, serverSelectionTimeoutMS=timeout_ms)
    return client

def check_connection(client=None):
    """
    Verify if MongoDB server is responsive.
    Returns:
        bool: True if connected, False otherwise.
    """
    if not PYMONGO_AVAILABLE:
        return False
    try:
        cli = client or get_mongo_client()
        # Force a server round-trip command
        cli.admin.command('ping')
        return True
    except (ConnectionFailure, ServerSelectionTimeoutError) as e:
        return False
    except Exception as e:
        return False

def get_database(db_name=None, client=None):
    """
    Return the specified or configured MongoDB database.
    """
    cli = client or get_mongo_client()
    database_name = db_name or config.MONGO_DB_NAME
    return cli[database_name]

def get_collection(collection_name=None, db_name=None, client=None):
    """
    Return the target collection instance.
    """
    db = get_database(db_name, client)
    coll_name = collection_name or config.MONGO_COLLECTION_RECORDS
    return db[coll_name]

if __name__ == "__main__":
    is_connected = check_connection()
    if is_connected:
        print(f"[MongoDB] Successfully connected to MongoDB at {config.MONGO_URI}")
        db = get_database()
        print(f"  - Database: {db.name}")
        print(f"  - Existing collections: {db.list_collection_names()}")
    else:
        print(f"[MongoDB] Connection to MongoDB at {config.MONGO_URI} failed.")
        print("  - Note: Start MongoDB using `docker-compose up -d mongodb` or a local service.")
