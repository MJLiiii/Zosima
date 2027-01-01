# Zosima

A general agent for NixOS, written in Rust. The design is in [docs/](docs/README.md).

It works in a terminal, on Discord and on Telegram, **with your full access, and no check in code
stops it**.

## Use

It needs CLIProxyAPI with an account or API key for a model, a PostgreSQL database named `zosima`,
and the gateway's key in `~/.config/zosima/gateway-key`. Start it in the folder it should work in:

```bash
nix run ~/Projects/Zosima -- run "what is in this folder?"
```

The model is `deepseek-flash`, which is always the newest flash version of DeepSeek. Choose another with `--model`, for example
`run --model deepseek-v4-pro "..."`. With several names, like `--model one,two`, the next model goes on
with the task when one does not work. The setting `ZOSIMA_MODEL` does the same for all new tasks.

With `run --sandbox`, it sees only the current folder and the internet.

Ctrl-C stops it, and its helpers. Continue a task with its number:

```bash
nix run ~/Projects/Zosima -- run --continue 1 "now also do this"
```

## Discord

Each task gets its own thread, so this is better for several tasks at the same time.
[docs/platforms.md](docs/platforms.md#setting-up-discord) says how to set it up. Then set
`ZOSIMA_PLATFORMS=discord`, or `discord,telegram` for both.

## Telegram

1. In Telegram, open `@BotFather`, send `/newbot`, and choose a name. It gives you a token.
2. Save the token in `~/.config/zosima/telegram-token`. The command does not show what you paste:

   ```bash
   (umask 077; read -rsp "Token: " token && printf %s "$token" > ~/.config/zosima/telegram-token && echo)
   ```

3. Start the service (`zosima serve`), and send your bot any message. The bot ignores you, but the
   log shows the number of your account: `journalctl -u zosima | grep ignored`.
4. Save that number in `~/.config/zosima/telegram-user` and restart the service. Only this account
   can use the bot.

Then write what you want done. `/new` starts another task on Telegram, `/tasks` lists them, `/stop`
stops one, and `/help` shows the commands. `/model` shows and chooses the model, and `/wake` lists
or cancels planned wake-ups. "Remind me tomorrow at 9" and "do this every Monday" work too. Zosima
keeps notes in `~/Notes`, and looks at the machine once a day (`ZOSIMA_DAILY`). `/rollback` goes
back to the system before the last change. Run `zosima --help` for all subcommands (`tasks`, `send`,
`wake`) and settings (`ZOSIMA_CONTEXT`, `ZOSIMA_DAILY`, `ZOSIMA_MODEL`, `ZOSIMA_PLATFORMS`).

## System changes

`zosima switch SYSTEM` tries a built NixOS system, for example `./result`. It checks SSH, `sudo`,
Telegram, Zosima, PostgreSQL and the model gateway, and goes back if one of them breaks. Then keep
the system with `--keep`, or go back with `--back`. After 15 minutes without a decision, it goes back.

The unit of the service needs `NotifyAccess=main`, because the check reads its status.

## Develop

```bash
nix develop -c cargo test
```

`nix build` also runs the tests. In `src/`:

- `agent.rs`: the loop
- `gateway.rs`: the requests to the model
- `history.rs`: the database
- `tools.rs`: the tools
- `serve.rs`: the service, which runs the tasks
- `platforms/`: the chat platforms. Each one is a plugin in its own file, and `mod.rs` has their interface
- `switch.rs`: trying a new system, and going back
- `prompts/*.md`: the instructions to the model. The steps for changing the system are in
  `docs/changing.md`, which it reads only when it needs them.

`zosima switch` is tested in virtual machines, for example
`nix build .#checks.x86_64-linux.keep -L`. The tests are in `nix/vm/`.

The Nix build skips the tests of the sandbox's network, because it has no network device. `cargo
test` runs them. It has no systemd either, so there the commands run without a memory limit.
