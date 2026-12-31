"Gateway status and the public OpenAPI document."
from pathlib import Path
import os, tomllib, httpx

_version = tomllib.loads((Path(__file__).parents[1]/'Cargo.toml').read_text())['package']['version']


def test_status(gateway, files_root):
    r = httpx.get(f'{gateway}/')
    assert r.status_code == 200 and r.json() == dict(version=_version, cwd=str(files_root.resolve()))


def test_openapi(gateway):
    doc = httpx.get(f'{gateway}/openapi.json').json()
    assert doc['openapi'].startswith('3.1')
    assert set(doc['paths']) == {
        '/api/contents', '/api/contents/{path}',
        '/api/sessions', '/api/sessions/{sid}',
        '/api/kernels', '/api/kernels/{kid}', '/api/kernels/{kid}/interrupt', '/api/kernels/{kid}/restart', '/api/kernels/{kid}/channels',
        '/api/kernelspecs', '/api/kernelspecs/{name}', '/api/terminals', '/api/terminals/{name}', '/terminals/websocket/{name}'}
    ids = [op.get('operationId') for ms in doc['paths'].values() for op in ms.values()]
    assert len(ids) == len(set(ids)), 'operationIds are unique'
    get_kernels = doc['paths']['/api/kernels']['get']
    assert get_kernels['operationId'] == 'kernels.list_kernels'
    assert 'parameters' not in get_kernels
    kid = [p for p in doc['paths']['/api/kernels/{kid}']['get']['parameters'] if p['in'] == 'path']
    assert kid[0]['name'] == 'kid' and kid[0]['required']
    ok = get_kernels['responses']['2XX']['content']['application/json']['schema']
    assert ok['items']['$ref'] == '#/components/schemas/KernelModel'
    km = doc['components']['schemas']['KernelModel']['properties']
    assert {'id', 'name', 'language', 'execution_state', 'unresponsive', 'execution_lost', 'connections', 'pid', 'path'} <= set(km)
    assert 'summary' not in get_kernels and 'description' not in km['id']
    err = get_kernels['responses']['default']['content']['application/json']['schema']
    assert err['$ref'] == '#/components/schemas/ErrMsg'
    body = doc['paths']['/api/kernels']['post']['requestBody']['content']['application/json']['schema']
    assert body['$ref'] == '#/components/schemas/CreateKernelBody'
    assert 'username' not in doc['components']['schemas']['CreateKernelBody']['properties']
    assert 'username' not in doc['components']['schemas']['TermCreateBody']['properties']
    assert {'name', 'path', 'alive', 'last_activity'} <= set(doc['components']['schemas']['TermModel']['properties'])


def test_port_file(tmp_path):
    "`--port 0 --port-file PATH` binds an ephemeral port and writes it atomically."
    import subprocess, time
    pf = tmp_path/'port'
    proc = subprocess.Popen(['jupygate', '--port', '0', '--port-file', str(pf), '--root', str(tmp_path)])
    try:
        deadline = time.monotonic() + 5
        while not pf.exists() and time.monotonic() < deadline: time.sleep(0.02)
        port = int(pf.read_text().strip())
        assert port > 0
        assert httpx.get(f'http://127.0.0.1:{port}/', timeout=5).status_code == 200
    finally:
        proc.terminate()
        proc.wait(timeout=10)

    bad = subprocess.run(['jupygate', '--port', '0', '--root', str(tmp_path)],
        env={**os.environ, 'JUPYGATE_TOKEN': 'retired'}, capture_output=True, text=True, timeout=10)
    assert bad.returncode != 0 and '--token-file' in bad.stderr
    empty_tok = tmp_path/'empty_tok'
    empty_tok.write_text('   \n')
    for extra in (['--token', ''], ['--token', '  '], ['--token-file', str(empty_tok)]):
        r = subprocess.run(['jupygate', '--port', '0', '--root', str(tmp_path), *extra], capture_output=True, text=True, timeout=10)
        assert r.returncode == 2 and 'empty' in r.stderr
    for bad_cull in ('-5', 'nan', 'inf'):
        r = subprocess.run(['jupygate', '--port', '0', '--root', str(tmp_path), '--cull-idle', bad_cull], capture_output=True, text=True, timeout=10)
        assert r.returncode == 2 and 'non-negative' in r.stderr


def test_unix_socket(tmp_path):
    "`--unix-socket PATH` serves HTTP/WS over a 0600 UDS, enforces auth and trust-loopback, sets JUPYGATE_URL, and unlinks on shutdown."
    import stat, subprocess, tempfile, time
    from urllib.parse import quote
    from jupywire.session import Session, to_frame
    from websockets.sync.client import unix_connect
    from helpers import _exec, _recv_until
    tok = tmp_path/'tok'; tok.write_text('secret\n')
    def _wait(proc, c):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            assert proc.poll() is None, f'exited early: {proc.returncode}'
            try: return c.get('/')
            except httpx.ConnectError: time.sleep(0.02)
        raise TimeoutError('gateway did not start')
    with tempfile.TemporaryDirectory(dir='/tmp', prefix='jg') as td:
        sock = Path(td)/'rg.sock'
        with httpx.Client(transport=httpx.HTTPTransport(uds=str(sock)), base_url='http://localhost', timeout=5) as c:
            proc = subprocess.Popen(['jupygate', '--unix-socket', str(sock), '--token-file', str(tok), '--root', str(tmp_path)])
            try:
                assert _wait(proc, c).status_code == 403
                assert stat.S_IMODE(sock.stat().st_mode) == 0o600
                assert c.get('/', headers={'Authorization': 'Bearer secret'}).status_code == 200
            finally: proc.terminate(); proc.wait(timeout=10)
            assert not sock.exists()
            proc = subprocess.Popen(['jupygate', '--unix-socket', str(sock), '--token-file', str(tok), '--trust-loopback', '--root', str(tmp_path)])
            try:
                assert _wait(proc, c).status_code == 200
                kid = c.post('/api/kernels', timeout=90).json()['id']
                ses = Session()
                with unix_connect(str(sock), f'ws://localhost/api/kernels/{kid}/channels?session_id={ses.session}') as ws:
                    ws.send(to_frame(_exec(ses, "import os; print(os.environ['JUPYGATE_URL'])")))
                    m = _recv_until(ws, lambda m: m['header']['msg_type'] == 'stream')
                assert m['content']['text'].strip() == f"http+unix://{quote(str(sock), safe='')}"
            finally: proc.terminate(); proc.wait(timeout=10)
            assert not sock.exists()
