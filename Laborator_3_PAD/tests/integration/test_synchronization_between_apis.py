"""HTTP contract of the Food API, ported from scripts/verify_http.py to pytest."""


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
