# Jupygate development

## Architecture and layout

`jupygate` is a Rust library and binary crate at the repository root. `src/main.rs` calls `jupygate::main`.

- `src/bootstrap.rs`: shared managed-venv bootstrap and startup environment setup, parameterized by `EnvSpec` for both `jupygate` and `rustygate`.
- `src/gateway.rs`, `src/mux_core.rs`, `src/channels.rs`, `src/proc.rs`, `src/session.rs`: kernel process management, ZMQ channel I/O, multiplexer, heartbeat/lifecycle tracking, idle culling, and shared gateway routes parameterized over `KernelBackend`.
- `src/kernelspec.rs`: kernelspec discovery matching `jupyter kernelspec list` plus `bootstrap::managed_py()` precedence (bare-Python resolution lives in `kernmini`).
- `src/contents.rs` and `src/sessions.rs`: stock Jupyter `/api/contents` and `/api/sessions`, plus pure-disk helpers (`atomic_write`, `checked_path`, `copy_disk`, `delete_disk`, `unique_path`) reused by `rustygate`.
- `src/term.rs` and `src/mcp.rs`: PTY terminal registry and Streamable HTTP `/mcp` server parameterized over `TermBackend` and `McpBackend`.
- `src/server.rs`, `src/service.rs`, `src/paths.rs`, `src/api.rs`, `src/openapi.rs`: shared CLI lifecycle (`Server`, `ServerCtx`, `BootstrapOpts`), `service` and `setup` subcommand dispatch, TCP/TLS and `--unix-socket` (`0600` UDS, `JUPYGATE_URL=http+unix://...`) listeners, auth, launchd/systemd installation, and OpenAPI schema generation. Remote `jupygate` and `rustygate` deployments rely on built-in `--tls` (self-signed HTTPS/WSS via `axum-server`/`rcgen`/`rustls`) directly without requiring an external reverse proxy.

The package builds as a universal Maturin wheel (`bindings = "bin"`, `python-source = "python"`, `py3-none-<platform>`) bundling the `jupygate` binary and `python/jupygate/{__init__.py,skill.py}` (with no `pyskills` entry point), standalone GitHub Release binaries (`jupygate-linux-x86_64`, `jupygate-linux-arm64`, `jupygate-macos-arm64`), and a crates.io library crate. `[tool.fastship] lib-path = "python/jupygate"` lets `doc(jupygate)`, `doc(jupygate.skill)`, `ship-llms`, and `ship-docs` (`_docs/llms.txt`) read from that single Python package.

## Managed environment

`src/bootstrap.rs` implements Python setup for both gateways. Each gateway supplies an `EnvSpec` with its name, environment variable, minimum Python version and top-level requirements. `bootstrap::init_cli()` activates the environment before Tokio starts. Kernels and terminals inherit `VIRTUAL_ENV`, `PATH` (venv first) and `PYTHONNOUSERSITE=1`, with `PIP_USER` unset. In managed environments `PIP_CONSTRAINT` and `UV_CONSTRAINT` point to the same file.

For a new standalone venv, `uv --python-preference system venv` selects a compatible system Python if available, otherwise a uv-managed interpreter. Both use `--system-site-packages`. The gateway never clears an existing venv. If the interpreter breaks, restore it or select a new directory with `--env-dir`.

The sibling lock serializes setup. The ownership marker in `<venv>/.jupygate-constraints.txt` lets the next start retry an interrupted first package install without taking over an unrelated directory. Setup compiles requirements with `uv pip compile`, installs them and publishes the pins only on success. Ordinary starts reuse the pins. Explicit `jupygate setup` refreshes packages in place without imposing the previous pins on the new resolution.

For images, `setup --system` installs into system Python. `--protect` adds pins for packages already present without requesting their installation. `--base PREFIX` uses `PREFIX/bin/python3` and `PREFIX/share/jupygate/constraints.txt` to activate an inheriting venv without resolving packages. Ship the gateway binary and its prepared base together.

`service install` registers and starts the service. The gateway selects and prepares Python at startup in the service's environment, after any `--env-file` has been sourced. The service installer and bootstrap use `kernmini::resolve_program` for executable lookup. It preserves symlinks so an invocation through a venv's `bin` keeps that prefix.

## Building and testing

- `cargo develop`: builds the `dev` profile (`[tool.fastws] dev-profile = "dev"`) and installs `jupygate` into the workspace `.venv`. CI wheels use `--profile dist`.
- `cargo test`: runs Rust integration tests under `tests/` (`test = false` on `[lib]` and `[[bin]]`). Run the slow real-`uv` lifecycle test with `cargo test --test bootstrap -- --ignored`.
- `pytest -q`: runs the Python test suite in parallel (`-n auto --dist loadfile`; pass `-n0` with `-s` or a debugger).
- `cargo spec`: runs `examples/spec.rs` to regenerate `openapi.json` and, when `../jupyasyncclient` is present, `jupyasyncclient/jg_spec.py`. Pass `cargo spec -- --local` to update only `openapi.json`.
