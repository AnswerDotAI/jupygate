"Terminal sessions: UTF-8 framing, path bindings, scrollback/resize, and process lifetime."
import json, time, httpx
from pathlib import Path
from websockets.sync.client import connect as ws_connect


def test_utf8_and_framing(gateway):
    "Split UTF-8 sequences reassemble cleanly, invalid bytes become U+FFFD, escape sequences stay intact, and exit sends disconnect."
    with httpx.Client(base_url=gateway, timeout=30) as http:
        cmd = r"read line; printf '\342\202'; sleep 0.05; printf '\254\377\200A\033]x'"
        model = http.post('/api/terminals', json=dict(argv=['sh', '-c', cmd])).json()
        assert http.get(f"/terminals/websocket/{model['name']}", headers={'Origin': 'http://attacker.test',
            'Connection': 'Upgrade', 'Upgrade': 'websocket', 'Sec-WebSocket-Key': 'dGhlIHNhbXBsZSBub25jZQ==',
            'Sec-WebSocket-Version': '13'}).status_code == 403
        assert '€\ufffd\ufffdA\x1b]x' in _terminal(gateway, model['name'])
        big = http.post('/api/terminals', json=dict(argv=['sh', '-c', 'stty -echo; sleep 0.05; head -c 16384 | wc -c'])).json()
        assert '16384' in _terminal(gateway, big['name'], ('a'*63 + '\n')*256)


def _terminal(gateway, name, command='', expected=None, size=None):
    "Send a line and collect terminal output until the expected text or a clean exit."
    with ws_connect(f"{gateway.replace('http', 'ws')}/terminals/websocket/{name}") as ws:
        assert json.loads(ws.recv(timeout=10)) == ['setup', {'name': name}]
        if size: ws.send(json.dumps(['set_size', *size, 0, 0]))
        ws.send(json.dumps(['stdin', command + '\n']))
        buf = ''
        while expected is None or expected not in buf:
            msg = json.loads(ws.recv(timeout=10))
            if msg[0] == 'stdout': buf += msg[1]
            elif msg[0] == 'disconnect':
                assert expected is None and msg == ['disconnect', 1, 0]
                break
        return buf


def _exited(http, name):
    "Wait for terminal `name` to be removed after exit."
    for _ in range(100):
        if http.get(f'/api/terminals/{name}').status_code == 404: return
        time.sleep(0.01)
    raise AssertionError(f'terminal {name} is still registered')


def test_terminal_lifecycle(gateway, files_root):
    "Named terminals reuse by name; free terminals get unique names, support cwd, scrollback replay, resize, rc cleanup, and disappear on exit without reusing auto names."
    (files_root/'proj').mkdir(exist_ok=True)
    (files_root/'other').mkdir(exist_ok=True)
    with httpx.Client(base_url=gateway, timeout=30) as http:
        a = http.post('/api/terminals', json=dict(name='projterm', cwd='proj')).json()
        free = [http.post('/api/terminals', json=dict(cwd='other')).json() for _ in range(2)]
        try:
            _terminal(gateway, a['name'], 'pwd', str((files_root/'proj').resolve()))
            assert http.post('/api/terminals', json=dict(name='projterm', cwd='proj')).json()['name'] == a['name']
            assert free[0]['name'] != free[1]['name'] and free[0]['path'] is None
            _terminal(gateway, free[0]['name'], 'pwd', str((files_root/'other').resolve()))
            # Scrollback replay and set_size resize.
            _terminal(gateway, free[0]['name'], 'echo SCROLL"BACK_TOKEN"', 'SCROLLBACK_TOKEN')
            buf = _terminal(gateway, free[0]['name'], 'stty size', '33 99', size=(33, 99))
            assert 'SCROLLBACK_TOKEN' in buf
            done = http.post('/api/terminals', json=dict(argv=['true'])).json()
            _exited(http, done['name'])
            later = http.post('/api/terminals', json=dict(argv=['true'])).json()
            assert later['name'] != done['name'] and http.get(f"/api/terminals/{done['name']}").status_code == 404
            _exited(http, later['name'])
            # Deleting a kernel in standalone jupygate does not kill terminals.
            kid = http.post('/api/kernels', json=dict(path='proj/d.ipynb'), timeout=90).json()['id']
            assert http.delete(f'/api/kernels/{kid}', timeout=30).status_code == 204
            assert http.get(f"/api/terminals/{a['name']}").status_code == 200
            # An rc temp dir is removed automatically once the terminal exits.
            argv = ['sh', '-c', 'read line; . "$STARTUP"']
            opts = dict(argv=argv, appendenv=dict(STARTUP='{rcfile}', RCDIR='{rcdir}'), rc='echo "RC=$RCDIR"')
            rct = http.post('/api/terminals', json=opts).json()
            buf = _terminal(gateway, rct['name'])
            rcdir = next(l.removeprefix('RC=') for l in buf.splitlines() if l.startswith('RC='))
            _exited(http, rct['name'])
            assert not Path(rcdir).exists(), f'rc temp dir leaked: {rcdir}'
            # Bound path reuse, `?path=` filtering, and canonical-path validation.
            bound = http.post('/api/terminals', json=dict(path='proj/d.ipynb')).json()
            try:
                assert bound['path'] == 'proj/d.ipynb'
                assert http.post('/api/terminals', json=dict(path='proj/d.ipynb')).json()['name'] == bound['name']
                assert [m['name'] for m in http.get('/api/terminals', params=dict(path='proj/d.ipynb')).json()] == [bound['name']]
                assert len(http.get('/api/terminals', params=dict(path='')).json()) >= 2
                empty_p = http.post('/api/terminals', json=dict(argv=['true'], path='')).json()
                assert empty_p['path'] is None
                _exited(http, empty_p['name'])
                for bad in ('/proj/d.ipynb', './proj/d.ipynb', '../escape'):
                    assert http.post('/api/terminals', json=dict(path=bad, cwd='proj')).status_code == 400
                    assert http.get('/api/terminals', params=dict(path=bad)).status_code == 400
            finally: http.delete(f"/api/terminals/{bound['name']}")
        finally:
            http.delete(f"/api/terminals/{a['name']}")
            for m in free: http.delete(f"/api/terminals/{m['name']}")
