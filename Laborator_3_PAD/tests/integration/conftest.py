"""Fixtures for HTTP integration tests against docker-compose.ci.yml.

API_URLS overrides the three backends (default: the ports published by
docker-compose.ci.yml). Each test creates uniquely named products and deletes
only those, so the suite is also safe against a non-empty database.
"""
import os
import time
import uuid
import httpx
import pytest

API_URLS = [u.rstrip("/") for u in os.getenv(
    "API_URLS", "http://localhost:18001,http://localhost:18002,http://localhost:18003").split(",")]
READY_TIMEOUT = float(os.getenv("API_READY_TIMEOUT", "60"))


def _wait_ready(client, base):
    deadline = time.monotonic() + READY_TIMEOUT
    last = None
    while time.monotonic() < deadline:
        try:
            response = client.get(base + "/health")
            if response.status_code == 200:
                return
            last = f"HTTP {response.status_code}: {response.text[:200]}"
        except httpx.HTTPError as error:
            last = repr(error)
        time.sleep(1)
    pytest.fail(f"{base} nu e pregatit dupa {READY_TIMEOUT}s ({last}). "
                "Porneste stack-ul: docker compose -f docker-compose.ci.yml up -d --build --wait",
                pytrace=False)


@pytest.fixture(scope="session")
def client():
    with httpx.Client(timeout=25, headers={"Accept": "application/json"}) as c:
        for base in API_URLS:
            _wait_ready(c, base)
        yield c


@pytest.fixture(scope="session")
def apis():
    return API_URLS


@pytest.fixture
def token():
    return "pytest-" + uuid.uuid4().hex


@pytest.fixture
def product_body(token):
    return {"name": token, "quantity": 4, "category": "Verification"}


@pytest.fixture
def created(client, apis):
    """Registers product ids for cleanup; yields a list the test appends to."""
    ids = []
    yield ids
    for product_id in ids:
        response = client.get(f"{apis[0]}/products/{product_id}")
        if response.status_code == 200:
            client.delete(f"{apis[0]}/products/{product_id}", headers={"If-Match": response.headers["etag"]})


@pytest.fixture
def product(client, apis, product_body, created):
    """A fresh product created through api1; returns (id, path)."""
    response = client.post(apis[0] + "/products", json=product_body)
    assert response.status_code == 201, response.text
    product_id = response.json()["id"]
    created.append(product_id)
    return product_id, "/products/" + product_id
