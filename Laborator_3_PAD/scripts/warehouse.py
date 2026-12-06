"""An immutable inventory snapshot per committed product generation."""
from datetime import datetime, timezone
from app.storage import Repository
from app.models import serialize

def snapshot(repository):
    def write(session):
        state = repository.control.state.find_one({"_id":"products"}, session=session)
        generation = state['generation']
        products = list(repository.collections[0].find(session=session).sort('_id',1))
        categories = {}
        for product in products:
            row = categories.setdefault(product['category'], {'products':0,'quantity':0})
            row['products'] += 1
            row['quantity'] += product['quantity']
        key = 'generation:' + str(generation)
        repository.control.snapshots.update_one({'_id':key}, {'$setOnInsert': {
            'generation':generation, 'created_at':datetime.now(timezone.utc),
            'products':[serialize(p) for p in products], 'categories':[{'category':k, **v} for k,v in sorted(categories.items())]}}, upsert=True, session=session)
        return key
    return repository.transaction(write)

if __name__ == '__main__':
    repository = Repository()
    try: print('WAREHOUSE SNAPSHOT', snapshot(repository))
    finally: repository.close()
