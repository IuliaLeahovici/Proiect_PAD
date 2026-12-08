"""HTTP contract of the Food API, ported from scripts/verify_http.py to pytest."""
import concurrent.futures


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
