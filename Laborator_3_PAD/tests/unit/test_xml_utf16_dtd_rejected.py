import unittest
import pytest
from fastapi import HTTPException
from app.formats import parse_product
from tests.unit._helpers import Request

pytestmark = pytest.mark.unit

class Formats(unittest.IsolatedAsyncioTestCase):
    async def test_xml_utf16_dtd_rejected(self):
        body = '<?xml version="1.0" encoding="UTF-16"?><!DOCTYPE product [<!ENTITY e "Test">]><product><name>&e;</name><quantity>2</quantity><category>A</category></product>'.encode('utf-16')
        with self.assertRaises(HTTPException) as error:
            await parse_product(Request(body, "application/xml"))
        self.assertEqual(error.exception.status_code, 400)

if __name__ == '__main__': unittest.main()
