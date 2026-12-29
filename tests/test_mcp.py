"MCP's protocol and lifecycle stories: session-local selection, execution, kernel lifecycles, startup, and creation provenance."
import ast, asyncio, concurrent.futures, time
from contextlib import closing

import httpx
from jupywire.route import JmsgQueues

from helpers import client, gated_kernel, _new_kernel

_version = '2025-11-25'


class _Mcp:
    def __init__(self, base, **defaults):
        self.url, self.sid = f'{base}/mcp', None
        params = dict(protocolVersion=_version, capabilities={}, clientInfo=dict(name='test', version='1'))
        if defaults: params['jupygate'] = defaults
        r, res = self.rpc('initialize', params)
        assert res.get('jupygate') is True
        self.sid = r.headers['mcp-session-id']
        assert self.post(dict(jsonrpc='2.0', method='notifications/initialized')).status_code == 202

    def post(self, msg):
        headers = {'Accept': 'application/json, text/event-stream'}
        if self.sid: headers['Mcp-Session-Id'] = self.sid
        if msg['method'] != 'initialize': headers['MCP-Protocol-Version'] = _version
        return httpx.post(self.url, json=msg, headers=headers, timeout=90)

    def rpc(self, method, params=None):
        msg = dict(jsonrpc='2.0', id=1, method=method)
        if params is not None: msg['params'] = params
        r = self.post(msg)
        assert r.status_code == 200, r.text
        body = r.json()
        assert body['id'] == 1 and 'error' not in body, body
        return r, body['result']

    def call(self, name, error=False, **arguments):
        _, result = self.rpc('tools/call', dict(name=name, arguments=arguments))
        assert result['isError'] == error, result
        return ''.join(c['text'] for c in result['content'] if c['type']=='text')

    def exec(self, code): return self.call('exec', code=code)
    def close(self): assert httpx.delete(self.url, headers={'Mcp-Session-Id': self.sid}, timeout=30).status_code == 204


def _kernels(base): return {m['id'] for m in httpx.get(f'{base}/api/kernels', timeout=10).json()}


async def test_mcp_session_story(gateway):
    "MCP refuses malformed requests, tracks per-session selection independently, supports use_kernel by ID/prefix."
    assert httpx.post(f'{gateway}/mcp', json=[], timeout=10).status_code == 400
    req = dict(jsonrpc='2.0', id=1, method='tools/list')
    assert httpx.post(f'{gateway}/mcp', json=req, timeout=10).status_code == 400
    assert httpx.post(f'{gateway}/mcp', json=req, headers={'Mcp-Session-Id': 'unknown'}, timeout=10).status_code == 404
    init = dict(jsonrpc='2.0', id=1, method='initialize', params=dict(protocolVersion=_version))
    assert httpx.post(f'{gateway}/mcp', json=init, headers={'Origin': 'http://attacker.test'}, timeout=10).status_code == 403
    bad_cull = dict(jsonrpc='2.0', id=1, method='initialize', params=dict(protocolVersion=_version, jupygate=dict(cull_idle=-1)))
    assert httpx.post(f'{gateway}/mcp', json=bad_cull, timeout=10).json()['error']['code'] == -32602

    with closing(_Mcp(gateway)) as s1, closing(_Mcp(gateway)) as s2:
        assert httpx.post(f'{gateway}/mcp', json=req, headers={'Mcp-Session-Id': s1.sid, 'MCP-Protocol-Version': '2025-03-26'}, timeout=10).status_code == 400
        _, listed = s1.rpc('tools/list')
        assert [t['name'] for t in listed['tools']] == ['list_kernels', 'create', 'use_kernel', 'delete_kernel', 'exec', 'restart', 'interrupt']
        create_props = next(t for t in listed['tools'] if t['name'] == 'create')['inputSchema']['properties']
        exec_props = next(t for t in listed['tools'] if t['name'] == 'exec')['inputSchema']['properties']
        assert 'cwd' in create_props and 'dlgname' not in create_props and 'dlgname' not in exec_props
        bad_args = dict(jsonrpc='2.0', id=1, method='tools/call', params=dict(name='list_kernels', arguments='bad'))
        assert s1.post(bad_args).json()['error']['code'] == -32602

        created = s1.call('create', kernel='py')
        assert created.startswith('created kernel ')
        kid_a = created.split()[2]
        assert httpx.get(f'{gateway}/api/kernels/{kid_a}', timeout=10).json()['connections'] == 1
        out = s1.exec("x = 40\nprint('hello')\nx + 2")
        assert '<stdout>\nhello\n</stdout>' in out and '<execute_result>\n42\n</execute_result>' in out
        assert s1.exec('%%bash\nprintf shell') == 'shell'
        assert s1.exec("'a\\nb'") == 'a\nb'
        assert s1.exec("from IPython.display import Markdown\nMarkdown('**md**')") == '**md**'
        out = s1.exec("from IPython.display import display\ndisplay({'text/plain': 'full-doc'}, raw=True, metadata={'full': True})")
        assert out == '𝍁full-doc𝍁'
        mixed = s1.exec("""print('start')
display({'text/plain': 'full-doc'}, raw=True, metadata={'full': True})
print('end')""")
        before, doc, after = mixed.split('𝍁')
        assert 'start' in before and 'full-doc' in doc and 'end' in after
        png = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII='
        _, result = s1.rpc('tools/call', dict(name='exec', arguments=dict(code=f"from IPython.display import display\ndisplay({{'image/png': {png!r}}}, raw=True)")))
        assert [c['mimeType'] for c in result['content'] if c['type'] == 'image'] == ['image/png']
        # Initializing a known session again keeps its current kernel.
        r, _ = s1.rpc('initialize', dict(protocolVersion=_version, capabilities={}, clientInfo=dict(name='test', version='2')))
        assert r.headers['mcp-session-id'] == s1.sid
        assert s1.exec('x') == '40', 'reinitializing a known MCP session lost its current kernel'

        for session, expected in ((s1, 'py'), (s2, None)):
            _, listing = session.rpc('tools/call', dict(name='list_kernels'))
            assert listing['_meta']['current_kernel'] == expected
        _, missing = s2.rpc('tools/call', dict(name='exec', arguments=dict(code='1')))
        assert missing['isError'] and missing['_meta']['no_current_kernel']
        assert s2.call('use_kernel', error=True, kernel='')
        assert s2.call('use_kernel', kernel=kid_a[:12]).startswith(f'current kernel {kid_a}')
        line = next(l for l in s1.call('list_kernels').splitlines() if l.startswith(kid_a))
        assert 'idle' in line and 'connections=2' in line
        assert s2.exec('x') == '40'
        kid_b = s2.call('create', kernel='py').split()[2]
        models = {m['id']: m for m in httpx.get(f'{gateway}/api/kernels', timeout=10).json()}
        assert (models[kid_a]['connections'], models[kid_b]['connections']) == (1, 1)
        assert s2.exec('x = 99\nx') == '99'
        assert s1.exec('x') == '40', 'the other MCP session changed this session current pointer'
        async with client(gateway, kid_a): assert httpx.get(f'{gateway}/api/kernels/{kid_a}', timeout=10).json()['connections'] == 2


def test_mcp_attached_kernel(gateway):
    "Only newly created kernels get MCP startup and launcher settings."
    existing = _new_kernel(gateway)
    try:
        with closing(_Mcp(gateway, startup='boot = 41')) as s3:
            assert s3.call('use_kernel', kernel=existing).startswith(f'current kernel {existing}')
            code = "import os\nprint(os.environ.get('JUPYGATE_LAUNCHER', 'unset'))"
            assert s3.exec(code) == 'unset\n'
            # Restarting an attached kernel does not inject this MCP session's startup.py.
            assert s3.call('restart').startswith(f'restarted kernel {existing}')
            assert 'NameError' in s3.exec('boot')
            assert s3.call('create', kernel='py').startswith('created kernel ')
            assert s3.exec(code) == 'mcp\n'
            assert s3.call('restart').startswith('restarted kernel ')
            assert s3.exec(code) == 'mcp\n'
            assert s3.exec('boot') == '41'
    finally:
        if existing: httpx.delete(f'{gateway}/api/kernels/{existing}', timeout=30)


def test_mcp_kernel_lifecycle_story(gateway, tmp_path):
    "`exec` needs a current kernel. Session defaults apply to kernels created by the session; MCP restart reruns startup on owned kernels while plain REST restart does not; autoclose stops only owned kernels."
    startup = "import os\nboot = 41\nprint('booted')"
    with closing(_Mcp(gateway)) as s1:
        for name, args in [('exec', dict(code='1')), ('create', {})]: s1.call(name, error=True, **args)
        out = s1.call('create', kernel='py')
        assert out.startswith('created kernel ') and 'kernel=py language=python' in out
        kid = out.split()[2]
        assert s1.exec('x = 7; x') == '7'
        assert s1.exec('x') == '7'
        line = next(l for l in s1.call('list_kernels').splitlines() if l.startswith(kid))
        assert line.endswith('<- current')
    assert kid not in _kernels(gateway), 'kernel outlived its session'
    with closing(_Mcp(gateway)) as s3:
        with closing(_Mcp(gateway)) as s2:
            kid = s2.call('create', kernel='py').split()[2]
            s3.call('use_kernel', kernel=kid)
        assert kid not in _kernels(gateway), 'a selected kernel outlived its creating session'

    kept, work = None, str(tmp_path.resolve())
    try:
        with closing(_Mcp(gateway, cwd=work, env={'JG_PROBE': 'hi'}, startup=startup, cull_idle=1800)) as s:
            out = s.call('create', kernel='py')
            assert out.startswith('created kernel ') and '\nbooted' in out, 'create header and startup output share a line'
            assert s.exec('boot + 1') == '42'
            auto_kid = out.split()[2]
            assert ast.literal_eval(s.exec("os.getcwd(), os.environ['JG_PROBE']")) == (work, 'hi')
            s.exec('y = 5')
            assert '\nbooted' in s.call('restart'), 'restart header and startup output share a line'
            assert s.exec('boot') == '41', 'MCP restart did not re-run startup'
            assert 'NameError' in s.exec('y')

            kept = s.call('create', kernel='py', autoclose=False).split()[2]
            # Plain REST restart is stock Jupyter (does not replay MCP startup).
            assert httpx.post(f'{gateway}/api/kernels/{kept}/restart', timeout=30).status_code == 200
            assert 'NameError' in s.exec('boot')
            with closing(_Mcp(gateway)) as s_att:
                s_att.call('use_kernel', kernel=auto_kid)
            assert _kernels(gateway) >= {auto_kid, kept}, 'closing an attaching session stopped a kernel it did not make'

        before = _kernels(gateway)
        with closing(_Mcp(gateway, startup='raise ValueError("boom")')) as s_bad:
            assert 'boom' in s_bad.call('create', error=True, kernel='py')
            assert _kernels(gateway) == before, 'a failed startup left its kernel behind'

        # Startup that fails on a restart leaves the kernel running, and the error doesn't say otherwise.
        with closing(_Mcp(gateway, startup=f"from pathlib import Path\nmark = Path({str(tmp_path/'mark')!r})\nmark.touch(exist_ok=False)")) as s_once:
            s_once.call('create', kernel='py')
            error = s_once.call('restart', error=True)
            assert error.startswith('startup failed') and 'stopped' not in error
            assert s_once.exec('mark.exists()') == 'True'

        with closing(_Mcp(gateway, startup=startup, quiet=True)) as s4:
            out = s4.call('create', kernel='py')
            assert out.startswith('created kernel ') and 'booted' not in out
            assert s4.exec('boot') == '41'
        alive = _kernels(gateway)
        assert kept in alive, 'autoclose=False kernel was stopped'
        assert auto_kid not in alive, 'an autoclose kernel outlived its session'
    finally:
        if kept: httpx.delete(f'{gateway}/api/kernels/{kept}', timeout=30)


def test_mcp_large_output(gateway):
    "A full result over the default 64 MiB frame cap and streaming stdout spam both stay within the 1 MiB text ceiling while keeping the tail."
    with closing(_Mcp(gateway)) as s:
        s.call('create', kernel='py')
        out = s.exec("from IPython.display import display\ndisplay({'text/plain': 'x'*((64<<20)+1)}, raw=True, metadata={'full': True})")
        assert out.startswith('𝍁[') and out.endswith('𝍁') and 'x'*1024 in out and len(out.encode()) < (1<<20)+100
        stream_out = s.exec("for i in range(4000): print(f'{i:04d} ' + 'y'*512)")
        assert stream_out.startswith('[') and 'bytes of output removed]' in stream_out and '3999 ' in stream_out and len(stream_out.encode()) <= (1<<20)

async def test_mcp_cancellation_and_interrupt(gateway, kernels_dir):
    "Cancelling a queued request leaves the running cell alone. Cancelling the running request, or calling `interrupt`, stops its cell. Cancelling `create` during boot returns promptly without leaking the kernel or changing session state."
    loop = 'import asyncio\nwhile True: await asyncio.sleep(0.02)'
    with closing(_Mcp(gateway)) as s:
        kid = s.call('create', kernel='py').split()[2]
        s.exec('saved = 42')
        async with client(gateway, kid) as kc:
            iopub = JmsgQueues(kc, queues=('iopub',))
            def started(): return iopub.jmsg_for('execute_input', pred=lambda m: m['content']['code'] == loop, queue='iopub')
            req = dict(jsonrpc='2.0', id='loop', method='tools/call', params=dict(name='exec', arguments=dict(code=loop)))
            with concurrent.futures.ThreadPoolExecutor() as pool:
                pending = pool.submit(s.post, req)
                await started()
                queued = pool.submit(s.post, dict(req, id='queued', params=dict(name='exec', arguments=dict(code='saved = 0'))))
                time.sleep(0.05)
                assert not queued.done(), 'same-kernel MCP executions were not serialized'
                cancel = dict(jsonrpc='2.0', method='notifications/cancelled', params=dict(requestId='queued'))
                assert s.post(cancel).status_code == 202
                assert queued.result(timeout=5).status_code == 202
                assert not pending.done(), 'cancelling a queued request interrupted the active request'
                cancel['params']['requestId'] = 'loop'
                assert s.post(cancel).status_code == 202
                assert pending.result(timeout=5).status_code == 202
                assert s.exec('saved') == '42'
                pending = pool.submit(s.exec, loop)
                await started()
                s.call('interrupt')
                assert 'KeyboardInterrupt' in pending.result(timeout=5)
                # Cancelling an MCP request while a WebSocket cell runs must not interrupt the WebSocket cell.
                ws_code = "import asyncio\nawait asyncio.sleep(0.35)\nws_done = 99"
                ws_mid = kc.execute(ws_code)
                await iopub.jmsg_for('status', pred=lambda m: m['parent_header'].get('msg_id') == ws_mid and m['content'].get('execution_state') == 'busy', queue='iopub')
                queued_ws = pool.submit(s.post, dict(req, id='behind-ws', params=dict(name='exec', arguments=dict(code='saved = -1'))))
                time.sleep(0.05)
                assert s.post(dict(jsonrpc='2.0', method='notifications/cancelled', params=dict(requestId='behind-ws'))).status_code == 202
                assert queued_ws.result(timeout=5).status_code == 202
                await iopub.jmsg_for('status', pred=lambda m: m['parent_header'].get('msg_id') == ws_mid and m['content'].get('execution_state') == 'idle', queue='iopub')
                # Cancelling MCP `create` during kernel boot returns promptly without leaking the kernel or changing session state.
                async with gated_kernel(kernels_dir, 'gated_mcp') as boot_started:
                    before = _kernels(gateway)
                    boot = pool.submit(s.post, dict(req, id='boot', params=dict(name='create', arguments=dict(kernel='gated_mcp'))))
                    hold = await asyncio.wait_for(boot_started, 10)
                    try:
                        assert s.post(dict(cancel, params=dict(requestId='boot'))).status_code == 202
                        assert boot.result(timeout=5).status_code == 202
                    finally: hold.close()
                    assert _kernels(gateway) == before
                    assert any(l.startswith(kid) and l.endswith('<- current') for l in s.call('list_kernels').splitlines())
        assert s.exec('(ws_done, saved)') == '(99, 42)'


def test_mcp_cwd_override(gateway, tmp_path):
    "A `cwd` argument overrides the session default `cwd` for kernels created by that call and survives restart, without altering session defaults."
    d_default = (tmp_path / 'default').resolve()
    d_create = (tmp_path / 'create').resolve()
    d_other = (tmp_path / 'other').resolve()
    for d in (d_default, d_create, d_other): d.mkdir()
    with closing(_Mcp(gateway, cwd=str(d_default))) as s:
        s.call('create', kernel='py', cwd=str(d_create))
        assert s.exec('import os; os.getcwd()') == str(d_create)
        assert s.call('restart', cwd=str(d_other)).startswith('restarted kernel ')
        assert s.exec('import os; os.getcwd()') == str(d_create)
        s.call('create', kernel='py', cwd='')
        assert s.exec('import os; os.getcwd()') == str(d_default)
        assert s.call('list_kernels', cwd=str(d_create))
        assert 'cwd must be a string' in s.call('create', error=True, kernel='py', cwd=123)
