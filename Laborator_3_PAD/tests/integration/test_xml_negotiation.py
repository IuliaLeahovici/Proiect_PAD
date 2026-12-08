"""HTTP contract of the Food API, ported from scripts/verify_http.py to pytest."""
import xml.etree.ElementTree as ET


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
