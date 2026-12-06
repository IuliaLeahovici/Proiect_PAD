"""Legacy destructive replication replaced by a read-only consistency verifier.
Replication between physical nodes is MongoDB's responsibility; application writes
synchronize the three logical databases in a single transaction.
"""
from app.storage import Repository

def verify(repository):
    def read(session):
        return [list(c.find(session=session).sort("_id", 1)) for c in repository.collections]
    datasets = repository.transaction(read)
    if not datasets[0] == datasets[1] == datasets[2]:
        raise RuntimeError("Bazele logice nu sunt identice. Nu s-au modificat date.")
    print("CONSISTENT", len(datasets[0]), "documents per database")
    return True

if __name__ == "__main__":
    repository = Repository()
    try:
        verify(repository)
    finally:
        repository.close()
