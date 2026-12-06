"""MongoDB transactions are the source of truth, including cache generations."""
import hashlib
import json
import logging
import os
from datetime import datetime, timezone
import redis
import pymongo
from bson import ObjectId
from fastapi import HTTPException
from pymongo import MongoClient, ReturnDocument
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
from app.models import serialize, etag

log = logging.getLogger(__name__)
DATABASES = ("food_db1", "food_db2", "food_db3")

class Repository:
    def __init__(self):
        self.name = os.getenv("DB_NAME", "food_db1")
        if self.name not in DATABASES:
            raise RuntimeError("DB_NAME trebuie sa fie food_db1, food_db2 sau food_db3")
        self.client = MongoClient(os.getenv("MONGO_URL", "mongodb://localhost:27020/"),
                                  serverSelectionTimeoutMS=2500, connectTimeoutMS=2000,
                                  socketTimeoutMS=10000, retryWrites=True, appname="pad-food")
        self.products = self.client[self.name].products
        self.collections = [self.client[name].products for name in DATABASES]
        self.control = self.client.pad_control
        self.redis = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"),
                                           decode_responses=True, socket_connect_timeout=.25,
                                           socket_timeout=.25)
        self.ttl = int(os.getenv("CACHE_TTL", "60"))

    def close(self):
        self.client.close()
        self.redis.close()

    def transaction(self, callback):
        with pymongo.timeout(15), self.client.start_session() as session:
            return session.with_transaction(callback, read_concern=ReadConcern("snapshot"),
                                             write_concern=WriteConcern("majority", wtimeout=8000),
                                             max_commit_time_ms=8000)

    def initialize(self):
        """Executed by bootstrap, never implicitly during a product request."""
        for db_name, names in [(name, ["products"]) for name in DATABASES] + [
            ("pad_control", ["state", "idempotency", "events", "snapshots"])]:
            database = self.client[db_name]
            existing = database.list_collection_names()
            for name in names:
                if name not in existing:
                    database.create_collection(name, writeConcern={"w": "majority"})
        self.control.state.with_options(write_concern=WriteConcern("majority")).update_one(
            {"_id": "products"}, {"$setOnInsert": {"generation": 0}}, upsert=True)
        self.control.events.create_index([("created_at", -1)])
        self.control.snapshots.create_index([("created_at", -1)])
        for collection in self.collections:
            collection.update_many({"revision": {"$exists": False}}, {"$set": {"revision": 1}})

    def readiness(self):
        # countDocuments scatters to all owning shards, unlike mongos ping.
        count = self.products.count_documents({}, maxTimeMS=1800)
        if self.control.state.find_one({"_id": "products"}, max_time_ms=1800) is None:
            raise HTTPException(503, "Bootstrap MongoDB incomplet")
        try:
            self.redis.ping()
            cache = "up"
        except redis.RedisError:
            cache = "degraded; MongoDB fallback"
        return {"status": "healthy", "database": self.name, "products": count, "redis": cache}

    def list_products(self, offset, limit):
        def read(session):
            state = self.control.state.find_one({"_id": "products"}, session=session)
            if state is None:
                raise HTTPException(503, "Bootstrap MongoDB incomplet")
            generation = state["generation"]
            key = f"pad:products:{self.name}:g{generation}:o{offset}:l{limit}"
            try:
                cached = self.redis.get(key)
                if cached is not None:
                    data = json.loads(cached)
                    if not isinstance(data, list) or any(not isinstance(x, dict) or set(x) != {"id", "name", "quantity", "category"} for x in data):
                        raise ValueError("Invalid cache schema")
                    return data, "HIT", generation, key
            except (redis.RedisError, ValueError, TypeError):
                pass
            data = [serialize(d) for d in self.products.find({}, session=session).sort("_id", 1).skip(offset).limit(limit)]
            return data, "MISS", generation, key
        data, status, generation, key = self.transaction(read)
        if status == "MISS":
            try:
                self.redis.setex(key, self.ttl, json.dumps(data))
            except redis.RedisError:
                status = "BYPASS"
        return data, {"X-Cache": status, "X-Cache-Generation": str(generation), "X-Cache-Key": key}

    def get_product(self, object_id):
        document = self.products.with_options(read_concern=ReadConcern("majority")).find_one({"_id": object_id})
        if document is None:
            raise HTTPException(404, "Produsul nu exista")
        return serialize(document), {"ETag": etag(document)}

    def _advance(self, session, method, before, after):
        state = self.control.state.find_one_and_update({"_id": "products"}, {"$inc": {"generation": 1}},
                    return_document=ReturnDocument.AFTER, session=session)
        if state is None:
            raise HTTPException(503, "Bootstrap MongoDB incomplet")
        self.control.events.insert_one({"_id": ObjectId(), "method": method,
            "product_id": (after or before)["_id"], "before": before, "after": after,
            "generation": state["generation"], "created_at": datetime.now(timezone.utc)}, session=session)
        return state["generation"]

    def create(self, product, idempotency_key=None):
        data = {"_id": ObjectId(), **product.model_dump(), "revision": 1}
        fingerprint = hashlib.sha256(json.dumps(product.model_dump(), sort_keys=True).encode()).hexdigest()
        token = hashlib.sha256(idempotency_key.encode()).hexdigest() if idempotency_key else None
        def write(session):
            if token:
                previous = self.control.idempotency.find_one({"_id": token}, session=session)
                if previous:
                    if previous["fingerprint"] != fingerprint:
                        raise HTTPException(409, "Idempotency-Key reutilizat cu alte date")
                    return previous["document"], previous["generation"], True
            for collection in self.collections:
                collection.insert_one(data.copy(), session=session)
            generation = self._advance(session, "POST", None, data)
            if token:
                self.control.idempotency.insert_one({"_id": token, "fingerprint": fingerprint,
                    "document": data, "generation": generation}, session=session)
            return data, generation, False
        document, generation, replay = self.transaction(write)
        return serialize(document), {"ETag": etag(document), "X-Cache-Generation": str(generation),
                                      "Idempotency-Replayed": str(replay).lower()}

    def change(self, object_id, product, revision, delete=False):
        def write(session):
            originals = [collection.find_one({"_id": object_id}, session=session) for collection in self.collections]
            if not any(originals):
                raise HTTPException(404, "Produsul nu exista")
            if not all(originals) or any(doc != originals[0] for doc in originals[1:]):
                raise HTTPException(409, "Bazele de date nu sunt sincronizate; foloseste verificarea administrativă")
            before = originals[0]
            if revision is not None and before.get("revision", 1) != revision:
                raise HTTPException(412, "ETag depasit; reciteste produsul")
            after = None if delete else {"_id": object_id, **product.model_dump(), "revision": before.get("revision", 1) + 1}
            for collection in self.collections:
                result = (collection.delete_one({"_id": object_id}, session=session) if delete else
                          collection.replace_one({"_id": object_id}, after.copy(), session=session))
                if (result.deleted_count if delete else result.matched_count) != 1:
                    raise HTTPException(409, "Conflict de sincronizare")
            generation = self._advance(session, "DELETE" if delete else "PUT", before, after)
            return after, generation
        document, generation = self.transaction(write)
        return ({"message": "Produs sters din toate cele 3 baze"} if delete else serialize(document)), {
            "X-Cache-Generation": str(generation), **({"ETag": etag(document)} if document else {})}

    def analytics(self):
        return self.transaction(lambda session: list(self.products.aggregate([
            {"$group": {"_id": "$category", "products": {"$sum": 1}, "quantity": {"$sum": "$quantity"}}},
            {"$sort": {"_id": 1}},
            {"$project": {"_id": 0, "category": "$_id", "products": 1, "quantity": 1}}
        ], session=session)))

    def history(self, limit):
        return [{"id": str(d["_id"]), "product_id": str(d["product_id"]), "method": d["method"],
                 "generation": d["generation"], "created_at": d["created_at"].isoformat(),
                 "before": serialize(d["before"]) if d["before"] else None,
                 "after": serialize(d["after"]) if d["after"] else None}
                for d in self.control.events.with_options(read_concern=ReadConcern("majority")).find().sort("created_at", -1).limit(limit)]

    def snapshots(self, limit):
        return [{"id":d["_id"], "generation":d["generation"],
                 "created_at":d["created_at"].isoformat(), "categories":d["categories"],
                 "product_count":len(d["products"])}
                for d in self.control.snapshots.with_options(read_concern=ReadConcern("majority")).find().sort("created_at",-1).limit(limit)]
