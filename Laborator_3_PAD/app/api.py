import logging
import os
from contextlib import asynccontextmanager
from bson import ObjectId
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.concurrency import run_in_threadpool
from pymongo.errors import PyMongoError
from app.formats import negotiate, parse_product, respond
from app.models import Product, expected_revision
from app.scheduler import PriorityScheduler
from app.storage import Repository

logging.basicConfig(level=logging.INFO)

@asynccontextmanager
async def lifespan(app):
    app.state.repository = Repository()
    app.state.scheduler = PriorityScheduler(workers=int(os.getenv("PRIORITY_WORKERS", "4")))
    await app.state.scheduler.start()
    yield
    await app.state.scheduler.close()
    app.state.repository.close()

app = FastAPI(title="PAD Food REST API MCP", version="3.0.0", lifespan=lifespan,
              description="Trei baze logice, tranzactii snapshot/majority, cache versionat si prioritate reala.")
origins = [x.strip() for x in os.getenv("CORS_ORIGINS", "http://localhost:8000,http://localhost:8006").split(",") if x.strip()]
app.add_middleware(CORSMiddleware, allow_origins=origins, allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
                   allow_headers=["Accept", "Content-Type", "X-Priority", "If-Match", "Idempotency-Key"],
                   expose_headers=["ETag", "Location", "X-Cache", "X-Cache-Key", "X-Database", "X-Priority", "X-Cache-Generation"])

@app.middleware("http")
async def negotiation_and_priority(request, call_next):
    try:
        # Browser UI and FastAPI documentation have their own HTML contract.
        request.state.media = "application/json" if request.url.path in ("/ui", "/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect") else negotiate(request.headers.get("accept", ""))
        priority = request.headers.get("x-priority", "normal").lower()
        if priority not in ("high", "normal"):
            raise HTTPException(400, "X-Priority trebuie sa fie high sau normal")
        request.state.priority = priority
    except HTTPException as error:
        return respond(request, {"detail": error.detail}, error.status_code, error=True)
    response = await call_next(request)
    response.headers["X-Priority"] = priority
    response.headers["X-Database"] = os.getenv("DB_NAME", "food_db1")
    return response

@app.exception_handler(StarletteHTTPException)
async def http_error(request, error):
    return respond(request, {"detail": error.detail}, error.status_code, headers=error.headers, error=True)

@app.exception_handler(RequestValidationError)
async def validation_error(request, error):
    return respond(request, {"detail": "Parametri invalidi", "errors": [
        {"field": ".".join(map(str, e["loc"])), "message": e["msg"]} for e in error.errors()]}, 422, error=True)

@app.exception_handler(PyMongoError)
async def database_error(request, error):
    logging.getLogger(__name__).error("MongoDB operation failed: %s", error)
    return respond(request, {"detail": "MongoDB indisponibil sau tranzactie esuata"}, 503,
                   headers={"Retry-After": "2"}, error=True)

async def scheduled(request, operation):
    return await request.app.state.scheduler.submit(request.state.priority, operation)

def oid(value):
    if not ObjectId.is_valid(value):
        raise HTTPException(400, "ID produs invalid")
    return ObjectId(value)

def precondition(request):
    revision = expected_revision(request.headers.get("if-match"))
    if revision is None:
        raise HTTPException(428, "If-Match obligatoriu; foloseste ETag-ul obtinut prin GET")
    return revision

schema = Product.model_json_schema()
body_docs = {"requestBody": {"required": True, "content": {
    "application/json": {"schema": schema},
    "application/xml": {"schema": {"type": "string"}, "example": "<product><name>Lapte</name><quantity>2</quantity><category>Lactate</category></product>"}}}}
responses = {200: {"content": {"application/json": {}, "application/xml": {}}},
             400: {"description": "Date invalide"}, 406: {"description": "Accept nesuportat"},
             412: {"description": "ETag depasit"}, 428: {"description": "If-Match lipseste"},
             503: {"description": "Dependenta indisponibila"}}

@app.get("/")
async def home(request: Request):
    return respond(request, {"message": "PAD Food REST API MC", "formats": ["JSON", "XML"], "explore": "/ui", "docs": "/docs"})

@app.get("/live")
async def live(request: Request):
    return respond(request, {"status": "alive"})

@app.get("/health")
async def health(request: Request):
    return respond(request, await run_in_threadpool(request.app.state.repository.readiness))

@app.get("/scheduler")
async def scheduler(request: Request):
    return respond(request, request.app.state.scheduler.stats())

@app.get("/products", responses=responses)
async def products(request: Request, offset: int = Query(0, ge=0, le=1000000), limit: int = Query(100, ge=1, le=1000)):
    data, headers = await scheduled(request, lambda: request.app.state.repository.list_products(offset, limit))
    return respond(request, data, headers=headers)

@app.get("/products/{product_id}", responses=responses)
async def product(product_id: str, request: Request):
    object_id = oid(product_id)
    data, headers = await scheduled(request, lambda: request.app.state.repository.get_product(object_id))
    return respond(request, data, headers=headers)

@app.post("/products", status_code=201, openapi_extra=body_docs, responses=responses)
async def create(request: Request):
    data = await parse_product(request)
    key = request.headers.get("idempotency-key")
    if key is not None and (not key.strip() or len(key) > 200):
        raise HTTPException(400, "Idempotency-Key trebuie sa aiba 1..200 caractere")
    result, headers = await scheduled(request, lambda: request.app.state.repository.create(data, key))
    return respond(request, result, 201, headers={"Location": "/products/" + result["id"], **headers})

@app.put("/products/{product_id}", openapi_extra=body_docs, responses=responses)
async def update(product_id: str, request: Request):
    object_id, revision = oid(product_id), precondition(request)
    data = await parse_product(request)
    result, headers = await scheduled(request, lambda: request.app.state.repository.change(object_id, data, revision))
    return respond(request, result, headers=headers)

@app.delete("/products/{product_id}", responses=responses)
async def delete(product_id: str, request: Request):
    object_id, revision = oid(product_id), precondition(request)
    result, headers = await scheduled(request, lambda: request.app.state.repository.change(object_id, None, revision, delete=True))
    return respond(request, result, headers=headers)

@app.get("/analytics/summary")
async def summary(request: Request):
    data = await scheduled(request, request.app.state.repository.analytics)
    return respond(request, {"categories": data})

@app.get("/analytics/history")
async def history(request: Request, limit: int = Query(50, ge=1, le=1000)):
    data = await scheduled(request, lambda: request.app.state.repository.history(limit))
    return respond(request, {"events": data})

@app.get("/ui", response_class=HTMLResponse, include_in_schema=False)
async def ui():
    return HTMLResponse('''<!doctype html><html lang="ro"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>PAD Produse</title><style>body{font:16px system-ui;max-width:1000px;margin:40px auto;padding:20px;background:#f5f7fa;color:#18212d}table{border-collapse:collapse;width:100%;background:white}td,th{padding:12px;text-align:left;border-bottom:1px solid #ddd}button,a{margin:8px}#status{padding:12px}</style><h1>Produse MongoDB</h1><p>Explorare prin gateway · <a href="/docs">API</a> · <a href="/analytics/summary">Raport pe categorii</a></p><button id="prev">Anterior</button><button id="next">Urmator</button><button id="refresh">Actualizeaza</button><p id="status" role="status"></p><table><thead><tr><th>ID</th><th>Nume</th><th>Cantitate</th><th>Categorie</th></tr></thead><tbody id="rows"></tbody></table><script>let offset=0;const limit=10;async function load(){try{const r=await fetch(`/products?offset=${offset}&limit=${limit}`,{headers:{Accept:'application/json'}});if(!r.ok)throw Error(`HTTP ${r.status}`);const data=await r.json();document.querySelector('#status').textContent=`Offset ${offset} · ${r.headers.get('X-Database')} · Cache ${r.headers.get('X-Cache')}`;const rows=document.querySelector('#rows');rows.replaceChildren();for(const p of data){const tr=document.createElement('tr');for(const k of ['id','name','quantity','category']){const td=document.createElement('td');td.textContent=p[k];tr.append(td)}rows.append(tr)}document.querySelector('#next').disabled=data.length<limit;document.querySelector('#prev').disabled=offset===0}catch(e){document.querySelector('#status').textContent=e.message}}document.querySelector('#prev').onclick=()=>{offset=Math.max(0,offset-limit);load()};document.querySelector('#next').onclick=()=>{offset+=limit;load()};document.querySelector('#refresh').onclick=load;load()</script></html>''')

@app.get("/analytics/snapshots")
async def snapshots(request: Request, limit: int = Query(50, ge=1, le=1000)):
    data = await scheduled(request, lambda: request.app.state.repository.snapshots(limit))
    return respond(request, {"snapshots": data})
#teste