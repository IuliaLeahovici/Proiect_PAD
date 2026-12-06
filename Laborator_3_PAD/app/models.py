import re
from pydantic import BaseModel, ConfigDict, Field, StrictInt

class Product(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(min_length=1, max_length=200)
    quantity: StrictInt = Field(ge=0, le=2_147_483_647)
    category: str = Field(min_length=1, max_length=100)

def etag(document):
    return '"' + str(document.get("revision", 1)) + '"'

def expected_revision(value):
    if value is None:
        return None
    if not re.fullmatch(r'"[1-9][0-9]{0,17}"', value):
        from fastapi import HTTPException
        raise HTTPException(400, 'If-Match trebuie sa contina ETag-ul, de exemplu "1"')
    return int(value[1:-1])

def serialize(document):
    return {"id": str(document["_id"]), **{k: document[k] for k in ("name", "quantity", "category")}}
