"""Controlled failure fixture; never changes production API/backends."""
import subprocess
import time
import urllib.request
import urllib.error
from pathlib import Path
root=Path(__file__).resolve().parent.parent
command=['docker','compose','-p','pad-breaker-test','-f',str(root/'tests/circuit-compose.yml')]
def get(port):
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{port}/',timeout=2) as r:return r.status
    except urllib.error.HTTPError as e:return e.code
    except OSError:return 0
try:
    subprocess.run(command+['up','-d'],check=True)
    for _ in range(50):
        if get(18080)==503:break
        time.sleep(.1)
    for _ in range(20):get(18080)
    time.sleep(.2)
    subprocess.run(command+['exec','-T','fault','python','-c','from pathlib import Path; Path("/tmp/failing").unlink()'],check=True)
    assert get(18081)==200, 'Fixture did not recover'
    assert get(18080)==503, 'Circuit did not remain open while backend was healthy'
    print('PASS circuit OPEN verified independently of backend',flush=True)
    for _ in range(100):
        if get(18080)==200:break
        time.sleep(.1)
    else:raise AssertionError('Circuit did not recover')
    time.sleep(2.2)
    assert all(get(18080)==200 for _ in range(10))
    print('PASS circuit recovered and CLOSED',flush=True)
finally:
    subprocess.run(command+['down'],check=True)
