"""End-to-end tests create uniquely named products and delete only those products."""
import concurrent.futures
import json
import os
import uuid
import urllib.request
import urllib.error
import xml.etree.ElementTree as ET

BASE = os.getenv('BASE_URL', 'http://localhost:8000').rstrip('/')
BACKENDS = os.getenv('API_URLS', 'http://localhost:8001,http://localhost:8002,http://localhost:8003').split(',')

def request(method, path, data=None, headers=None, base=BASE):
    h = {'Accept': 'application/json', **(headers or {})}
    body = data
    if isinstance(data, dict):
        body = json.dumps(data).encode()
        h.setdefault('Content-Type', 'application/json')
    try:
        response = urllib.request.urlopen(urllib.request.Request(base+path, data=body, headers=h, method=method), timeout=25)
    except urllib.error.HTTPError as e:
        response = e
    with response:
        raw = response.read()
        return response.status, dict((k.lower(),v) for k,v in response.headers.items()), raw

def check(condition, title):
    if not condition: raise AssertionError(title)
    print('PASS', title, flush=True)

def main():
    token = 'verify-' + uuid.uuid4().hex
    body = {'name': token, 'quantity': 4, 'category': 'Verification'}
    product_id = None
    try:
        for base in BACKENDS:
            check(request('GET','/health',base=base)[0] == 200, 'health '+base)
        check(request('GET','/products?offset=-1')[0] == 422, 'negative offset')
        check(request('GET','/products?limit=1001')[0] == 422, 'maximum limit')
        check(request('POST','/products',{**body,'quantity':True})[0] == 422, 'boolean quantity rejected')
        check(request('POST','/products',{**body,'name':' '})[0] == 422, 'blank name rejected')
        check(request('GET','/health',headers={'Accept':'image/png'})[0] == 406, 'unsupported Accept')
        check(request('GET','/health',headers={'X-Priority':'urgent'})[0] == 400, 'invalid priority')
        key = token + ':idempotency'
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(lambda base: request('POST','/products',body,{'Idempotency-Key':key},base), BACKENDS))
        check(all(r[0] == 201 for r in results), 'concurrent POST accepted')
        ids = {json.loads(r[2])['id'] for r in results}
        check(len(ids) == 1, 'idempotency across three APIs')
        product_id = ids.pop()
        path = '/products/'+product_id
        for base in BACKENDS:
            code, headers, raw = request('GET',path,base=base)
            check(code == 200 and json.loads(raw)['quantity'] == 4, 'POST synchronization '+base)
        check(request('POST','/products',{**body,'quantity':5},{'Idempotency-Key':key})[0] == 409, 'idempotency body conflict')
        code, headers, raw = request('GET',path,headers={'Accept':'application/xml'})
        check(code == 200 and ET.fromstring(raw).findtext('name') == token, 'XML GET')
        check(request('GET',path,headers={'Accept':'application/json;q=1,application/xml;q=0'})[1]['content-type'].startswith('application/json'), 'Accept q=0')
        check(request('GET','/products/000000000000000000000000',headers={'Accept':'application/xml'})[1]['content-type'].startswith('application/xml'), 'XML errors')
        check(request('PUT',path,body)[0] == 428, 'If-Match required')
        revision = request('GET',path)[1]['etag']
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda base: request('PUT',path,{**body,'quantity':8},{'If-Match':revision},base), BACKENDS[:2]))
        check(sorted(r[0] for r in results) == [200,412], 'concurrent PUT prevents lost update')
        revision = request('GET',path)[1]['etag']
        xml = f'<product><name>{token}</name><quantity>9</quantity><category>Verification</category></product>'.encode()
        check(request('PUT',path,xml,{'If-Match':revision,'Content-Type':'application/xml','Accept':'application/xml'})[0] == 200, 'XML PUT')
        for base in BACKENDS:
            check(json.loads(request('GET',path,base=base)[2])['quantity'] == 9, 'PUT synchronization '+base)
        for base in BACKENDS:
            code, first, raw = request('GET','/products?offset=0&limit=2',base=base)
            code, second, raw = request('GET','/products?offset=0&limit=2',base=base)
            check(code == 200 and len(json.loads(raw)) <= 2 and second['x-cache'] == 'HIT', 'pagination/cache HIT '+base)
        before = request('GET','/products?offset=0&limit=2')[1]['x-cache-generation']
        revision = request('GET',path)[1]['etag']
        check(request('DELETE',path,headers={'If-Match':revision})[0] == 200, 'DELETE')
        for base in BACKENDS:
            check(request('GET',path,base=base)[0] == 404, 'DELETE synchronization '+base)
            code, h, raw = request('GET','/products?offset=0&limit=2',base=base)
            check(int(h['x-cache-generation']) > int(before), 'cache generation after DELETE '+base)
        product_id = None
        check(request('GET','/analytics/summary')[0] == 200, 'analytics summary')
        check(request('GET','/analytics/history')[0] == 200, 'transactional history')
        check(request('GET','/ui')[0] == 200, 'data explorer UI')
        print('ALL HTTP TESTS PASSED', flush=True)
    finally:
        if product_id:
            code, h, raw = request('GET','/products/'+product_id)
            if code == 200:
                request('DELETE','/products/'+product_id,headers={'If-Match':h['etag']})

if __name__ == '__main__': main()
