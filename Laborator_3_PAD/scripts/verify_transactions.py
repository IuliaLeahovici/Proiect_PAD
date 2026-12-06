"""A rejected second write must roll back the first; no test product survives."""
from bson import ObjectId
from pymongo.errors import OperationFailure
from app.storage import Repository
repository=Repository()
identity=ObjectId()
document={'_id':identity,'name':'rollback-verification','quantity':1,'category':'Verification','revision':1}
try:
    def operation(session):
        repository.collections[0].insert_one(document.copy(),session=session)
        repository.collections[1].insert_one({**document,'quantity':-1},session=session)
    try:
        repository.transaction(operation)
    except OperationFailure as error:
        assert error.code == 121, error
    else:
        raise AssertionError('MongoDB validator did not reject the second write')
    assert all(c.find_one({'_id':identity}) is None for c in repository.collections)
    print('PASS transaction rollback: rejected second write leaves zero documents in all databases')
finally:
    repository.close()
