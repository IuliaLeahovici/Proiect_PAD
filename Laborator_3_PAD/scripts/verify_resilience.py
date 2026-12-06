"""Explicit opt-in controlled failures; every stopped service is restored in finally."""
import argparse
import json
import subprocess
import time
import uuid
from pathlib import Path
from scripts.verify_http import request, check
ROOT=Path(__file__).resolve().parent.parent

def docker(*args):
    return subprocess.run(['docker',*args],cwd=ROOT,check=True,capture_output=True,text=True).stdout

def stopped(service, test):
    name='laborator_3_pad-'+service+'-1'
    print('STOP',service,flush=True)
    try:
        docker('stop','--time','15',name)
        test()
    finally:
        docker('start',name)
        eventually(lambda: recovered(service), seconds=90)
        print('RESTORED AND VERIFIED',service,flush=True)

def recovered(service):
    info=json.loads(docker('inspect','laborator_3_pad-'+service+'-1'))[0]['State']
    if not info.get('Running'):
        return False
    if 'Health' in info and info['Health']['Status']!='healthy':
        return False
    if service=='redis':
        return docker('exec','laborator_3_pad-redis-1','redis-cli','PING').strip()=='PONG'
    if service=='api1':
        return request('GET','/health',base='http://localhost:8001')[0]==200
    if service=='mongos':
        code='from pymongo import MongoClient; c=MongoClient("mongodb://mongos:27017/",serverSelectionTimeoutMS=2000); print(c.admin.command("ping")["ok"])'
    else:
        replica='rs0' if service.startswith('mongo') else 'rs1' if service.startswith('shard2') else 'rs2'
        hosts={'rs0':'mongo1:27017,mongo2:27017,mongo3:27017',
               'rs1':'shard2:27018,shard2b:27018,shard2c:27018',
               'rs2':'shard3:27018,shard3b:27018,shard3c:27018'}[replica]
        code=f'from pymongo import MongoClient; c=MongoClient("mongodb://{hosts}/?replicaSet={replica}",serverSelectionTimeoutMS=2000); s=c.admin.command("replSetGetStatus"); assert len(s["members"])==3 and all(m["health"]==1 and m["state"] in (1,2) for m in s["members"]); print(1.0)'
    return docker('exec','laborator_3_pad-api2-1','python','-B','-c',code).strip()=='1.0'

def eventually(test, seconds=45):
    deadline=time.monotonic()+seconds
    while True:
        try:
            result=test()
            if result:return result
        except Exception:
            pass
        if time.monotonic()>=deadline:raise AssertionError('Recovery deadline exceeded')
        time.sleep(.5)

def healthy():return request('GET','/health')[0]==200

def primary(name):
    hosts={'rs0':'mongo1:27017,mongo2:27017,mongo3:27017',
           'rs1':'shard2:27018,shard2b:27018,shard2c:27018',
           'rs2':'shard3:27018,shard3b:27018,shard3c:27018'}[name]
    code=f'from pymongo import MongoClient; c=MongoClient("mongodb://{hosts}/?replicaSet={name}",serverSelectionTimeoutMS=2500); print(c.admin.command("hello")["primary"])'
    return docker('exec','laborator_3_pad-api2-1','python','-B','-c',code).strip().split(':')[0]

def main():
    check(healthy(),'initial health')
    def api_test():
        eventually(lambda: len(json.loads(request('GET','/api/http/services',base='http://localhost:8080')[2])[0:])>0)
        time.sleep(6)
        seen=set()
        for _ in range(12):
            code,h,body=request('GET','/health')
            check(code==200,'gateway while api1 is stopped')
            seen.add(json.loads(body)['database'])
        check(seen=={'food_db2','food_db3'},'discovery removes api1; shared middleware remains')
    stopped('api1',api_test)
    eventually(healthy)
    for replica in ['rs0','rs1','rs2']:
        old=primary(replica)
        def election():
            new=eventually(lambda: (p if (p:=primary(replica))!=old else None))
            check(new!=old,replica+' elected '+new+' after losing '+old)
            eventually(healthy)
            check(healthy(),'active data accessible during '+replica+' failover')
        stopped(old,election)
        eventually(healthy)
    stopped('mongos',lambda: check(eventually(healthy),'second mongos router handles traffic'))
    eventually(healthy)
    # A cache entry is persisted before Redis is stopped; generation advances while unavailable.
    token='redis-fallback-'+uuid.uuid4().hex
    code,h,body=request('POST','/products',{'name':token,'quantity':1,'category':'Verification'})
    check(code==201,'Redis test product created')
    product_id=json.loads(body)['id']; path='/products/'+product_id
    try:
        request('GET','/products?limit=1000',base='http://localhost:8001')
        before=request('GET','/products?limit=1000',base='http://localhost:8001')[1]['x-cache-generation']
        def redis_test():
            revision=request('GET',path)[1]['etag']
            check(request('PUT',path,{'name':token,'quantity':2,'category':'Verification'},{'If-Match':revision})[0]==200,'write while Redis is offline')
            code,h,body=request('GET','/products?limit=1000',base='http://localhost:8001')
            check(code==200 and h['x-cache']=='BYPASS','MongoDB fallback without Redis')
            check(next(d for d in json.loads(body) if d['id']==product_id)['quantity']==2,'fresh data while Redis is offline')
        stopped('redis',redis_test)
        eventually(healthy)
        code,h,body=request('GET','/products?limit=1000',base='http://localhost:8001')
        check(int(h['x-cache-generation'])>int(before),'cache generation survives Redis outage')
        check(next(d for d in json.loads(body) if d['id']==product_id)['quantity']==2,'old Redis data cannot reappear')
    finally:
        code,h,body=request('GET',path)
        if code==200:request('DELETE',path,headers={'If-Match':h['etag']})
    print('ALL RESILIENCE TESTS PASSED',flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute',action='store_true',required=True,help='temporarily stop services; automatically restore them')
    parser.parse_args()
    main()
