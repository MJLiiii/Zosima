# Zosima

A general agent for NixOS, written in Rust. The design is in [docs/](docs/README.md).

It is not finished. For now it does one task at a time in a terminal, **with your full access, and
no check in code stops it**.

## Use

It needs CLIProxyAPI with an account or API key for a model, a PostgreSQL database named `zosima`, and the
gateway's key in `~/.config/zosima/gateway-key`. Start it in the folder it should work in:

```bash
nix run ~/Projects/Zosima -- run "what is in this folder?"
```

The model is `deepseek-v4-pro`. Choose another with `--model`, for example
`run --model deepseek-flash "..."`.

Ctrl-C stops it. Continue a task with its number:

```bash
nix run ~/Projects/Zosima -- run --continue 1 "now also do this"
```

## Develop

```bash
nix develop -c cargo test
```

`nix build` also runs the tests. `src/agent.rs` is the loop, `src/gateway.rs` the requests to the
model, `src/history.rs` the database, `src/tools.rs` the tools, and `src/system.md` the
instructions to the model.
