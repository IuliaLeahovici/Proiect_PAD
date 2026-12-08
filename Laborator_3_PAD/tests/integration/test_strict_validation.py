"""HTTP contract of the Food API, ported from scripts/verify_http.py to pytest."""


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
