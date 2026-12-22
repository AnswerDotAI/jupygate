# jupygate

A standalone Jupyter server (contents, sessions, kernels, kernelspecs, terminals) with a thin MCP layer, distributed as a single static binary and reusable Rust library crate.

## Installation

Prebuilt wheels cover Linux x86-64, Linux ARM64, and Apple Silicon macOS:

```bash
pip install jupygate
```

Standalone binaries (`jupygate-linux-x86_64`, `jupygate-linux-arm64`, `jupygate-macos-arm64`) are also attached to each GitHub Release. Installing from the source distribution on other platforms requires a Rust toolchain.

## Running

```bash
jupygate [--host H] [--port N] [--port-file PATH] [--unix-socket PATH] [--token T | --token-file PATH] [--trust-loopback] [--root DIR] [--tls] [--cull-idle SECONDS] [--exit-with-parent] [--myenv | [--base PREFIX] [--env-dir DIR]]
jupygate setup [--env-dir DIR | --system [--protect PKG,...]]
```

Defaults are `127.0.0.1`, port `8787`, no authentication, and the current working directory as `--root`. Pass `--port 0 --port-file PATH` to bind an ephemeral port and write the bound port number atomically to `PATH` once listening, or `--unix-socket PATH` to listen on a `0600` Unix domain socket (mutually exclusive with `--host`, `--port`, `--port-file`, and `--tls`; sets `JUPYGATE_URL` to `http+unix://<percent-encoded-path>` and removes the socket on shutdown). When a token is configured, clients authenticate with `Authorization: Bearer T`, `Authorization: token T`, or `?token=T`. `--trust-loopback` lets loopback TCP and Unix socket peers omit the token. `--tls` serves HTTPS and WSS with a self-signed certificate generated at startup. `--exit-with-parent` shuts the gateway down once its parent process exits.

## Managed Python environments

Run `jupygate` in an activated venv or Conda environment to use its packages unchanged. If the binary lives in a venv and none is active, the gateway uses that venv. Pass `--myenv` to skip Python setup entirely.

Otherwise Jupygate manages `$XDG_DATA_HOME/jupygate/env` (default `~/.local/share/jupygate/env`). Use `--env-dir DIR` or `JUPYGATE_ENV_DIR` to manage a particular directory even inside an active environment.

On first use Jupygate finds or downloads uv. To create the venv, uv prefers a system Python 3.12 or newer and falls back to a uv-managed Python. The venv inherits the selected interpreter's site-packages. Jupygate installs `pip`, `ipymini` and the default toolkit in the venv without modifying the host.

Kernels and terminals share the venv. Use `pip install` to add packages. Pip recognises inherited packages. Both pip and uv use the gateway's constraints file. For example, installing a library that requires a conflicting version of `fastcore` fails rather than replacing the version used by the kernel.

Replacing the binary doesn't update the venv. Run `jupygate setup` to refresh the kernel packages and their pins in place, for example when a new binary needs a newer `ipymini`. Use the same `--env-dir` if you specified one. Unrelated packages stay installed.

Jupygate never clears or recreates an existing venv. It retries an interrupted first package install. If the venv's Python breaks, restore the interpreter or start Jupygate with `--env-dir` pointing to a new directory. Reinstall your own packages in the new venv.

### Prepared images

Install the kernel stack in the image's system Python at build time. For example, with Python under `/usr/local` and PyTorch already installed, pin that PyTorch build too:

```bash
jupygate setup --system --protect torch
```

At runtime, point Jupygate at the prepared prefix and a writable directory on the data volume:

```bash
jupygate --base /usr/local --env-dir /data/.jupygate-env
```

The gateway creates the venv with pip offline on first use. It inherits the image's packages and uses `/usr/local/share/jupygate/constraints.txt`. User installs persist on the volume.

## Running as a service

`jupygate service install` registers and starts a user service via launchd on macOS or systemd on Linux. It accepts the server's environment options. The gateway prepares Python when the service starts, after sourcing any `--env-file`. Look in the service logs for setup errors.

```bash
jupygate service install --root ~/git --workdir ~/git
jupygate service status
jupygate service restart
jupygate service stop
jupygate service start
jupygate service uninstall
```

## APIs

- Contents: `GET/POST /api/contents`, `GET/PUT/POST/PATCH/DELETE /api/contents/{path}` (stock Jupyter file, notebook, and directory models).
- Sessions: `GET/POST /api/sessions`, `GET/PATCH/DELETE /api/sessions/{sid}` (standard Jupyter path-to-kernel session reuse and rename tracking).
- Kernels: `GET/POST /api/kernels`, `GET/DELETE /api/kernels/{kid}`, `POST /api/kernels/{kid}/interrupt`, `POST /api/kernels/{kid}/restart`, `WS /api/kernels/{kid}/channels`. Direct kernel creates are always independent; an optional `path` sets the default working directory. A WebSocket reconnect starts a fresh event stream with no detached-session replay buffer. Internal kernel-channel loss requires a restart.
- Kernelspecs: `GET /api/kernelspecs`, `GET /api/kernelspecs/{name}` (matching `jupyter kernelspec list` search order).
- Terminals: `GET/POST /api/terminals`, `GET/DELETE /api/terminals/{name}`, `WS /terminals/websocket/{name}` (Jupyter terminado JSON-array framing). Terminal lifetimes are independent of kernel deletions.
- MCP: `POST /mcp` and `DELETE /mcp` (Streamable HTTP JSON-RPC with `list_kernels`, `create`, `use_kernel`, `delete_kernel`, `exec`, `restart`, `interrupt`, `/params/jupygate` session defaults, and `"jupygate": true` in the `initialize` result). `list_kernels` returns the current kernel's implementation name (e.g. `py`) in `_meta.current_kernel`, or `null` if the session has no current kernel. If no kernel is selected, `exec` returns `_meta.no_current_kernel: true` without running the cell.
  `exec` encloses each output with `metadata.full: true` in `𝍁…𝍁`. Session compaction can preserve that text and still shorten other outputs from the same execution. The 1 MiB text limit applies to the combined reply before it leaves the gateway.
- Contract: `GET /` returns `{"version", "cwd"}` and `GET /openapi.json` returns the public OpenAPI 3.1 schema.
