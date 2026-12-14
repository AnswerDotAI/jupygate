"""Standalone Jupyter server (contents, sessions, kernels, kernelspecs, terminals) and Streamable HTTP MCP gateway as one binary.

Run `jupygate` to serve or `jupygate service install` to register and start a launchd/systemd user service. The gateway prepares its managed Python environment on first use. Run `jupygate setup` to create or refresh it without serving. Pass `--myenv` to skip Python setup.
"""
