"""HTTP contract of the Food API, ported from scripts/verify_http.py to pytest."""
import concurrent.futures
import xml.etree.ElementTree as ET


def test_idempotency_key_across_apis(client, apis, product_body, token, created):
    """Same Idempotency-Key sent concurrently to api1/api2/api3 creates exactly one product."""
    key = token + ":idempotency"
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(apis)) as pool:
        results = list(pool.map(
            lambda base: client.post(base + "/products", json=product_body, headers={"Idempotency-Key": key}), apis))
    assert [r.status_code for r in results] == [201] * len(apis), [r.text for r in results]
    ids = {r.json()["id"] for r in results}
    created.extend(ids)
    assert len(ids) == 1, ids
    assert sorted(r.headers["idempotency-replayed"] for r in results) == ["false"] + ["true"] * (len(apis) - 1)

    replay = client.post(apis[0] + "/products", json=product_body, headers={"Idempotency-Key": key})
    assert replay.status_code == 201 and replay.json()["id"] in ids
    assert replay.headers["idempotency-replayed"] == "true"

    conflict = client.post(apis[0] + "/products", json={**product_body, "quantity": 5},
                           headers={"Idempotency-Key": key})
    assert conflict.status_code == 409


def test_revision_conflict(client, apis, product, product_body):
    """Stale or wrong If-Match is rejected with 412; concurrent PUTs cannot both win."""
    _, path = product
    etag = client.get(apis[0] + path).headers["etag"]
    assert etag == '"1"'

    wrong = client.put(apis[0] + path, json=product_body, headers={"If-Match": '"999"'})
    assert wrong.status_code == 412

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(
            lambda base: client.put(base + path, json={**product_body, "quantity": 8}, headers={"If-Match": etag}),
            apis[:2]))
    assert sorted(r.status_code for r in results) == [200, 412]

    stale = client.put(apis[2] + path, json=product_body, headers={"If-Match": etag})
    assert stale.status_code == 412
    assert client.get(apis[2] + path).headers["etag"] == '"2"'


def test_strict_validation(client, apis, product, product_body):
    """Strict request contract: 406 for unsupported Accept, 428 without If-Match, 4xx for bad bodies."""
    base = apis[0]
    _, path = product
    assert client.get(base + "/health", headers={"Accept": "image/png"}).status_code == 406
    assert client.get(base + path, headers={"Accept": "image/png"}).status_code == 406
    assert client.put(base + path, json=product_body).status_code == 428
    assert client.delete(base + path).status_code == 428
    assert client.put(base + path, json=product_body, headers={"If-Match": "1"}).status_code == 400

    assert client.get(base + "/health", headers={"X-Priority": "urgent"}).status_code == 400
    assert client.get(base + "/products?offset=-1").status_code == 422
    assert client.get(base + "/products?limit=1001").status_code == 422
    for invalid in ({**product_body, "quantity": True}, {**product_body, "name": " "},
                    {**product_body, "quantity": "2"}, {**product_body, "extra": 1}):
        assert client.post(base + "/products", json=invalid).status_code == 422, invalid
    assert client.post(base + "/products", content=b"x", headers={"Content-Type": "text/plain"}).status_code == 415


def test_xml_negotiation(client, apis, product, token):
    """XML in and out: GET/PUT as XML, q=0 honoured, errors rendered in the negotiated format."""
    base = apis[0]
    _, path = product
    response = client.get(base + path, headers={"Accept": "application/xml"})
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/xml")
    assert ET.fromstring(response.content).findtext("name") == token

    preferred = client.get(base + path, headers={"Accept": "application/json;q=1,application/xml;q=0"})
    assert preferred.headers["content-type"].startswith("application/json")
    fallback = client.get(base + path, headers={"Accept": "application/json;q=0,*/*;q=0.5"})
    assert fallback.headers["content-type"].startswith("application/xml")

    missing = client.get(base + "/products/000000000000000000000000", headers={"Accept": "application/xml"})
    assert missing.status_code == 404
    assert missing.headers["content-type"].startswith("application/xml")
    assert ET.fromstring(missing.content).tag == "error"

    xml = f"<product><name>{token}</name><quantity>9</quantity><category>Verification</category></product>"
    updated = client.put(base + path, content=xml.encode(), headers={
        "If-Match": response.headers["etag"], "Content-Type": "application/xml", "Accept": "application/xml"})
    assert updated.status_code == 200
    assert ET.fromstring(updated.content).findtext("quantity") == "9"


def test_synchronization_between_apis(client, apis, product_body, created):
    """A write through any API is visible through all three logical databases."""
    response = client.post(apis[0] + "/products", json=product_body)
    assert response.status_code == 201
    product_id = response.json()["id"]
    created.append(product_id)
    path = "/products/" + product_id
    databases = set()
    for base in apis:
        read = client.get(base + path)
        assert read.status_code == 200 and read.json()["quantity"] == 4, base
        databases.add(read.headers["x-database"])
    assert databases == {"food_db1", "food_db2", "food_db3"}

    etag = client.get(apis[1] + path).headers["etag"]
    assert client.put(apis[1] + path, json={**product_body, "quantity": 9}, headers={"If-Match": etag}).status_code == 200
    for base in apis:
        assert client.get(base + path).json()["quantity"] == 9, base

    generation = int(client.get(apis[0] + "/products?offset=0&limit=2").headers["x-cache-generation"])
    etag = client.get(apis[2] + path).headers["etag"]
    assert client.delete(apis[2] + path, headers={"If-Match": etag}).status_code == 200
    for base in apis:
        assert client.get(base + path).status_code == 404, base
        listing = client.get(base + "/products?offset=0&limit=2")
        assert int(listing.headers["x-cache-generation"]) > generation, base
