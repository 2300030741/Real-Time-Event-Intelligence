import time
import requests

deadline=time.monotonic()+600
while time.monotonic()<deadline:
    try:
        status=requests.get('http://localhost:8000/status',timeout=10).json()
        if status.get('healthy'):
            response=requests.post('http://localhost:8000/sql',json={'sql':'SELECT 1'},timeout=130)
            if response.ok and response.json().get('engine')=='Apache Spark SQL':
                print('Streaming queries and native Spark SQL are ready.',flush=True)
                break
    except requests.RequestException:pass
    print('Waiting for Kafka, Spark executors and streaming queries…',flush=True)
    time.sleep(10)
else:raise TimeoutError('Stack did not become ready in 10 minutes')
