"""Transactional, idempotent seed. Does not overwrite existing products."""
from app.storage import Repository
from app.models import Product

SAMPLES = [("Lapte",5,"Lactate"),("Branza",3,"Lactate"),("Iaurt",8,"Lactate"),
("Mere",12,"Fructe"),("Banane",7,"Fructe"),("Portocale",9,"Fructe"),
("Rosii",6,"Legume"),("Cartofi",15,"Legume"),("Morcovi",10,"Legume"),
("Paine",4,"Panificatie"),("Orez",5,"Cereale"),("Paste",6,"Cereale"),
("Oua",20,"Altele"),("Unt",3,"Lactate"),("Pui",2,"Carne")]

def seed_database():
    repository = Repository()
    try:
        for name, quantity, category in SAMPLES:
            if repository.collections[0].find_one({"name": name}) is None:
                repository.create(Product(name=name, quantity=quantity, category=category), "seed:v3:" + name)
        from sync_service import verify
        verify(repository)
    finally:
        repository.close()

if __name__ == "__main__":
    seed_database()
