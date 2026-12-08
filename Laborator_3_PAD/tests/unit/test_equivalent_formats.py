import unittest
import pytest
from app.formats import parse_product
from tests.unit._helpers import Request

pytestmark = pytest.mark.unit

class Formats(unittest.IsolatedAsyncioTestCase):
    async def test_equivalent_formats(self):
        j = await parse_product(Request(b'{"name":" Lapte ","quantity":2,"category":" Lactate "}', "application/json; charset=utf-8"))
        x = await parse_product(Request(b'<product><name>Lapte</name><quantity>2</quantity><category>Lactate</category></product>', "application/xml"))
        self.assertEqual(j, x)

if __name__ == '__main__': unittest.main()
