"""Idempotent initialization/expansion. Never drops data or removes replica members."""
import os
import time
from pymongo import MongoClient
from pymongo.errors import OperationFailure, PyMongoError
from pymongo.write_concern import WriteConcern
from app.storage import Repository, DATABASES

def wait(operation, timeout=180):
    deadline = time.monotonic() + timeout
    while True:
        try:
            return operation()
        except (PyMongoError, AssertionError, KeyError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)

def configure(name, addresses, config_server=False):
    clients = [MongoClient(f"mongodb://{address}/?directConnection=true", serverSelectionTimeoutMS=2000) for address in addresses]
    for client in clients:
        wait(lambda: client.admin.command("ping"))
    try:
        configuration = clients[0].admin.command("replSetGetConfig")["config"]
    except OperationFailure as error:
        if error.code != 94:
            raise
        configuration = {"_id": name, "members": [{"_id": i, "host": host} for i, host in enumerate(addresses)]}
        if config_server:
            configuration["configsvr"] = True
        clients[0].admin.command("replSetInitiate", configuration)
    else:
        if configuration["_id"] != name:
            raise RuntimeError("Replica set neasteptat")
        for address in addresses:
            primary = wait(lambda: next_primary(clients))
            configuration = primary.admin.command("replSetGetConfig")["config"]
            if address not in [m["host"] for m in configuration["members"]]:
                configuration["members"].append({"_id": max(m["_id"] for m in configuration["members"]) + 1, "host": address})
                configuration["version"] += 1
                primary.admin.command("replSetReconfig", configuration)
                wait(lambda: member_ready(clients, address))
    wait(lambda: all_ready(clients, addresses))
    print("READY", name, addresses, flush=True)
    for client in clients:
        client.close()

def next_primary(clients):
    for client in clients:
        try:
            if client.admin.command("hello").get("isWritablePrimary"):
                return client
        except PyMongoError:
            continue
    raise AssertionError("PRIMARY indisponibil")

def member_ready(clients, address):
    status = next_primary(clients).admin.command("replSetGetStatus")
    assert any(m["name"] == address and m["state"] in (1, 2) for m in status["members"])
    return True

def all_ready(clients, addresses):
    status = next_primary(clients).admin.command("replSetGetStatus")
    assert all(any(m["name"] == a and m["state"] in (1, 2) and m["health"] == 1 for m in status["members"]) for a in addresses)
    return True

def main():
    configure("rs0", [f"mongo{i}:27017" for i in (1, 2, 3)])
    configure("cfgRS", [f"cfg{i}:27019" for i in (1, 2, 3)], True)
    configure("rs1", [f"{name}:27018" for name in ("shard2", "shard2b", "shard2c")])
    configure("rs2", [f"{name}:27018" for name in ("shard3", "shard3b", "shard3c")])
    repository = Repository()
    router = repository.client
    wait(lambda: router.admin.command("ping"))
    present = {s["_id"] for s in router.config.shards.find()}
    for name, hosts in [("rs1", "shard2:27018,shard2b:27018,shard2c:27018"),
                        ("rs2", "shard3:27018,shard3b:27018,shard3c:27018")]:
        if name not in present:
            router.admin.command("addShard", f"{name}/{hosts}")
    repository.initialize()
    for name in DATABASES:
        collection = router[name].products
        collection.create_index([("_id", "hashed")])
        metadata = router.config.collections.find_one({"_id": name + ".products"})
        if metadata is None:
            router.admin.command("shardCollection", name + ".products", key={"_id": "hashed"}, numInitialChunks=2)
        elif metadata.get("key") != {"_id": "hashed"}:
            raise RuntimeError("Shard key incompatibil; migrare manuala necesara")
    for name in DATABASES:
        router[name].command({"collMod":"products", "validator":{"$jsonSchema":{
            "bsonType":"object", "required":["_id","name","quantity","category","revision"],
            "additionalProperties":False, "properties":{
                "_id":{"bsonType":"objectId"},
                "name":{"bsonType":"string","minLength":1,"maxLength":200,"pattern":r"\S"},
                "category":{"bsonType":"string","minLength":1,"maxLength":100,"pattern":r"\S"},
                "quantity":{"bsonType":["int","long"],"minimum":0,"maximum":2147483647},
                "revision":{"bsonType":["int","long"],"minimum":1}}}},
            "validationLevel":"strict", "validationAction":"error", "writeConcern":{"w":"majority"}})
    # Existing documents are validated without deleting or silently rewriting data.
    from app.models import Product
    datasets = []
    for collection in repository.collections:
        documents = list(collection.find().sort("_id", 1))
        for document in documents:
            Product.model_validate({k: document[k] for k in Product.model_fields})
        datasets.append(documents)
    if not datasets[0] == datasets[1] == datasets[2]:
        raise RuntimeError("Bazele difera; bootstrap refuza sa aleaga sau sa stearga date")
    repository.close()
    print("BOOTSTRAP COMPLETE", flush=True)

if __name__ == "__main__":
    main()
