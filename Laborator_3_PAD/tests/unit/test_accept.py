import unittest
import pytest
from fastapi import HTTPException
from app.formats import negotiate

pytestmark = pytest.mark.unit

class Formats(unittest.TestCase):
    def test_accept(self):
        self.assertEqual(negotiate("application/json;q=1, application/xml;q=0"), "application/json")
        self.assertEqual(negotiate("application/json;q=0,*/*;q=.5"), "application/xml")
        self.assertEqual(negotiate("text/xml"), "text/xml")
        with self.assertRaises(HTTPException) as error:
            negotiate("image/png")
        self.assertEqual(error.exception.status_code, 406)

if __name__ == '__main__': unittest.main()
