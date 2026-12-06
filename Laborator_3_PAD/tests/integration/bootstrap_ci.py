"""Minimal bootstrap for docker-compose.ci.yml: single-node replica set rs0, no sharding.

Reuses Repository.initialize() (collections, pad_control state, indexes) exactly as the
full scripts/bootstrap.py does, without the shard/replica-set topology steps.
"""
import time
from pymongo.errors import PyMongoError
from app.storage import Repository


def main(timeout=90):
    repository = Repository()
    deadline = time.monotonic() + timeout
    while True:
        try:
            if repository.client.admin.command("hello").get("isWritablePrimary"):
                break
        except PyMongoError:
            pass
        if time.monotonic() >= deadline:
            raise RuntimeError("rs0 nu are PRIMARY")
        time.sleep(1)
    repository.initialize()
    repository.close()
    print("CI BOOTSTRAP COMPLETE", flush=True)


if __name__ == "__main__":
    main()
