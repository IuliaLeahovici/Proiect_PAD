import unittest
import pytest
from fastapi import HTTPException
from app.formats import parse_product
from tests.unit._helpers import Request

pytestmark = pytest.mark.unit

class Formats(unittest.IsolatedAsyncioTestCase):
    async def test_strict_validation(self):
        for body in [b'{"name":" ","quantity":2,"category":"A"}', b'{"name":"A","quantity":true,"category":"A"}',
                     b'{"name":"A","quantity":"2","category":"A"}', b'{"name":"A","quantity":2,"category":"A","extra":1}',
                     b'{"name":"A","name":"B","quantity":2,"category":"A"}']:
            with self.assertRaises(HTTPException):
                await parse_product(Request(body, "application/json"))
        with self.assertRaises(HTTPException) as error:
            await parse_product(Request(b'x'*16385, "application/json"))
        self.assertEqual(error.exception.status_code, 413)

if __name__ == '__main__': unittest.main()
