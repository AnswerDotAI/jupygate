r"""Standalone Jupyter server (contents, sessions, kernels, kernelspecs, terminals) and Streamable HTTP MCP gateway as one binary. Read before configuring, starting, or debugging jupygate or its managed Python environment.

### Running and auth

- defaults: `127.0.0.1:8787`, no auth, `--root` = cwd; `--port 0 --port-file PATH` binds ephemeral port, writes port atomically once listening; `--unix-socket PATH` binds `0600` UDS (no `--host`/`--port`/`--port-file`/`--tls`; `JUPYGATE_URL=http+unix://<encoded-abs-path>`; unlinks on shutdown)
- auth: `--token T` or `--token-file PATH` (omits token from argv); accepts `Authorization: Bearer T`, `Authorization: token T`, `?token=T`; `--trust-loopback` exempts real TCP loopback and UDS peers (never behind untrusted local proxy; forwarded headers ignored)
- transport & lifetime: `--tls` serves self-signed HTTPS/WSS (`jupyasyncclient`: `verify=False`); `--exit-with-parent` exits with starter; `--cull-idle SECONDS` culls idle kernels; `jupyasyncclient.start_gateway(('jupygate',))` launches managed background gateway with `--exit-with-parent`
- `jupygate service {install,status,restart,stop,start,uninstall}` (launchd/systemd): `install` registers and starts with server and managed-env flags. Gateway sets up Python at startup after sourcing any `--env-file`. Setup errors: check service logs

### Managed Python environments

- `--myenv`: skip setup. Otherwise use `VIRTUAL_ENV`, `CONDA_PREFIX` or the binary's own venv unchanged unless `--env-dir`, `JUPYGATE_ENV_DIR` or `--base` selects a managed venv
- managed venv: `--env-dir DIR` > `JUPYGATE_ENV_DIR` > `$XDG_DATA_HOME/jupygate/env` (default `~/.local/share/jupygate/env`)
- first standalone start: find uv or download to `$XDG_DATA_HOME/jupygate/bin`; create a Python >=3.12 venv with `--system-site-packages` (uv prefers system Python, else uses uv-managed Python). Install `pip`, `ipymini`, `fastcore`, `pyskills`, `aidialog`, `exhash`, `rgapi`, `fastgit`, `ptymini`
- later starts: retry an interrupted first install or reuse packages and pins across binary upgrades. `jupygate setup [--env-dir DIR]` refreshes in place, keeps unrelated packages, prints path and exits
- never clear a directory or recreate an existing venv. Broken Python: restore the interpreter or start with a fresh `--env-dir` and reinstall user additions there
- image build: `jupygate setup --system [--protect PKG,...]` installs into system Python; `--protect` also pins named preinstalled packages
- image startup: `jupygate --base /usr/local --env-dir DIR` creates or reuses a writable venv offline, inheriting image packages and using `/usr/local/share/jupygate/constraints.txt`
- managed env applied once before Tokio: kernels and terminals inherit `VIRTUAL_ENV`, venv-first `PATH`, `PYTHONNOUSERSITE=1`, unset `PIP_USER`, `PIP_CONSTRAINT` and `UV_CONSTRAINT` pinning kernel dependencies. Use `pip install` to reuse inherited packages
- local MCP `create`: merge caller exports and non-venv `PATH` entries, keep gateway Python, venv and constraints

### APIs and MCP

- stock Jupyter REST/WS: `/api/contents`, `/api/sessions` (path-to-kernel reuse/rename), `/api/kernels` (direct creates always independent; `path` sets cwd; reconnect has no replay buffer; `execution_lost` needs restart, heartbeat `unresponsive` is observational), `/api/kernelspecs`, `/api/terminals` (terminado framing, independent of kernel deletion)
- `/mcp` (`POST`/`DELETE`): Streamable HTTP JSON-RPC (`list_kernels`, `create`, `use_kernel`, `delete_kernel`, `exec`, `restart`, `interrupt`); `initialize` returns `"jupygate": true` and accepts `/params/jupygate` defaults (`cwd`, `env`, `startup`, `quiet`); `autoclose` defaults true on `create`, never claimed by `use_kernel`; MCP-spawned kernels get `JUPYGATE_LAUNCHER=mcp`; `exec` wraps `metadata.full: true` outputs in `𝍁…𝍁` and caps combined text at 1 MiB
- introspection: `GET /` returns `{"version", "cwd"}`; `GET /openapi.json` returns OpenAPI 3.1 schema
"""
