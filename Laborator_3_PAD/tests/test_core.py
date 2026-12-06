import asyncio
import threading
import unittest
import pytest
from types import SimpleNamespace
from fastapi import HTTPException
from app.formats import negotiate, parse_product
from app.scheduler import PriorityScheduler

pytestmark = pytest.mark.unit

class Request:
    def __init__(self, body, media):
        self.body = body
        self.headers = {"content-type": media}
    async def stream(self):
        yield self.body

class Formats(unittest.IsolatedAsyncioTestCase):
    def test_accept(self):
        self.assertEqual(negotiate("application/json;q=1, application/xml;q=0"), "application/json")
        self.assertEqual(negotiate("application/json;q=0,*/*;q=.5"), "application/xml")
        self.assertEqual(negotiate("text/xml"), "text/xml")
        with self.assertRaises(HTTPException) as error:
            negotiate("image/png")
        self.assertEqual(error.exception.status_code, 406)
    async def test_equivalent_formats(self):
        j = await parse_product(Request(b'{"name":" Lapte ","quantity":2,"category":" Lactate "}', "application/json; charset=utf-8"))
        x = await parse_product(Request(b'<product><name>Lapte</name><quantity>2</quantity><category>Lactate</category></product>', "application/xml"))
        self.assertEqual(j, x)
    async def test_xml_utf16_dtd_rejected(self):
        body = '<?xml version="1.0" encoding="UTF-16"?><!DOCTYPE product [<!ENTITY e "Test">]><product><name>&e;</name><quantity>2</quantity><category>A</category></product>'.encode('utf-16')
        with self.assertRaises(HTTPException) as error:
            await parse_product(Request(body, "application/xml"))
        self.assertEqual(error.exception.status_code, 400)
    async def test_strict_validation(self):
        for body in [b'{"name":" ","quantity":2,"category":"A"}', b'{"name":"A","quantity":true,"category":"A"}',
                     b'{"name":"A","quantity":"2","category":"A"}', b'{"name":"A","quantity":2,"category":"A","extra":1}',
                     b'{"name":"A","name":"B","quantity":2,"category":"A"}']:
            with self.assertRaises(HTTPException):
                await parse_product(Request(body, "application/json"))
        with self.assertRaises(HTTPException) as error:
            await parse_product(Request(b'x'*16385, "application/json"))
        self.assertEqual(error.exception.status_code, 413)
    async def test_exact_mime_and_xml_structure(self):
        for body, media in [(b'{}', 'application/json-evil'),
            (b'<product><name>A</name><name>B</name><quantity>2</quantity><category>A</category></product>', 'application/xml'),
            (b'<product x="1"><name>A</name><quantity>2</quantity><category>A</category></product>', 'text/xml')]:
            with self.assertRaises(HTTPException):
                await parse_product(Request(body, media))

class Scheduling(unittest.IsolatedAsyncioTestCase):
    async def test_high_priority_and_no_starvation(self):
        scheduler = PriorityScheduler(workers=1, high_burst=2)
        await scheduler.start()
        gate, started = threading.Event(), threading.Event()
        order = []
        def blocking():
            started.set()
            gate.wait(5)
        blocker = asyncio.create_task(scheduler.submit('normal', blocking))
        for _ in range(100):
            if started.is_set(): break
            await asyncio.sleep(.01)
        normal = asyncio.create_task(scheduler.submit('normal', lambda: order.append('normal')))
        highs = [asyncio.create_task(scheduler.submit('high', lambda: order.append('high'))) for _ in range(4)]
        await asyncio.sleep(.02)
        gate.set()
        await asyncio.gather(blocker, normal, *highs)
        await scheduler.close()
        self.assertEqual(order[:3], ['high', 'high', 'normal'])
        self.assertEqual(len(order), 5)

if __name__ == '__main__': unittest.main()
