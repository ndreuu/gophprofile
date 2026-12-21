import argparse
import concurrent.futures
import json
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from smoke import png


def retry_until(check, timeout, goal):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(3)
    raise RuntimeError(f'timed out waiting for {goal}')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--url', required=True)
    parser.add_argument('--host', required=True)
    parser.add_argument('--prometheus', required=True)
    parser.add_argument('--namespace', default='gophprofile')
    args = parser.parse_args()
    user_id = 'scale-' + uuid.uuid4().hex[:12]

    def request(method, path, data=None, headers=None):
        request_headers = {'Host': args.host, 'X-User-ID': user_id}
        request_headers.update(headers or {})
        req = urllib.request.Request(args.url + path, data=data, method=method, headers=request_headers)
        with urllib.request.urlopen(req, timeout=15) as response:
            return response.read()

    def kubernetes(resource):
        return json.loads(subprocess.check_output(
            ['kubectl', '-n', args.namespace, 'get', resource, '-o', 'json'], timeout=10,
        ))

    def counts():
        expr = (
            'sum by(pod) (gophprofile_http_requests_total'
            f'{{namespace="{args.namespace}",service="gophprofile-metrics",'
            'route="/api/v1/users/{userID}/avatar",method="GET",status="200"})'
        )
        url = args.prometheus + '/api/v1/query?' + urllib.parse.urlencode({'query': expr})
        with urllib.request.urlopen(url, timeout=10) as response:
            return {item['metric']['pod']: float(item['value'][1])
                    for item in json.load(response)['data']['result']}

    minimum = kubernetes('hpa/gophprofile-server')['spec']['minReplicas']
    boundary = uuid.uuid4().hex
    payload = (
        f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="scale.png"\r\n'
        'Content-Type: image/png\r\n\r\n'
    ).encode() + png(800, 600) + f'\r\n--{boundary}--\r\n'.encode()
    uploaded = json.loads(request('POST', '/api/v1/avatars', payload, {
        'Content-Type': f'multipart/form-data; boundary={boundary}',
    }))
    avatar_path = '/api/v1/avatars/' + uploaded['id']
    workload_path = '/api/v1/users/' + user_id + '/avatar?format=webp'
    stop = threading.Event()

    def generate_traffic():
        successes = 0
        while not stop.is_set():
            try:
                content = request('GET', workload_path)
                if content[:4] != b'RIFF' or content[8:12] != b'WEBP':
                    raise RuntimeError('expected a WebP response through Ingress')
                successes += 1
            except urllib.error.HTTPError as error:
                if error.code not in (429, 502, 503, 504):
                    raise
                stop.wait(0.2)
            except TimeoutError:
                stop.wait(0.2)
        return successes

    def scaled():
        hpa = kubernetes('hpa/gophprofile-server')['status']
        deployment = kubernetes('deployment/gophprofile-server')['status']
        desired = hpa.get('desiredReplicas', 0)
        ready = deployment.get('readyReplicas', 0)
        return (desired, ready) if desired > minimum and ready > minimum else None

    try:
        retry_until(
            lambda: json.loads(request('GET', avatar_path + '/metadata'))['status'] == 'completed',
            45, 'worker to process the test avatar',
        )
        baseline = counts()

        def distributed():
            replicas = [pod for pod, count in counts().items() if count > baseline.get(pod, 0)]
            return replicas if len(replicas) >= 2 else None

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            loads = [pool.submit(generate_traffic) for _ in range(8)]
            try:
                pods = retry_until(distributed, 90, 'Ingress traffic on multiple server pods')
                print(f'Ingress handled requests on {len(pods)} server pods', flush=True)
                desired, ready = retry_until(scaled, 150, 'HPA scaling beyond its minimum')
                print(f'HPA scaled from {minimum} to {desired} desired replicas and {ready} ready replicas', flush=True)
            finally:
                stop.set()
            assert sum(load.result() for load in loads) > 0, 'no successful load requests'
    finally:
        request('DELETE', avatar_path)


if __name__ == '__main__':
    main()
