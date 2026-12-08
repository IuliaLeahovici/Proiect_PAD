"""HTTP contract of the Food API, ported from scripts/verify_http.py to pytest."""
import concurrent.futures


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
