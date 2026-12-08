import unittest
import pytest
from fastapi import HTTPException
from app.formats import parse_product
from tests.unit._helpers import Request

pytestmark = pytest.mark.unit

class Formats(unittest.IsolatedAsyncioTestCase):
    async def test_exact_mime_and_xml_structure(self):
        for body, media in [(b'{}', 'application/json-evil'),
            (b'<product><name>A</name><name>B</name><quantity>2</quantity><category>A</category></product>', 'application/xml'),
            (b'<product x="1"><name>A</name><quantity>2</quantity><category>A</category></product>', 'text/xml')]:
            with self.assertRaises(HTTPException):
                await parse_product(Request(body, media))

if __name__ == '__main__': unittest.main()
