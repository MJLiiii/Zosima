# Zosima design

Status: the design is agreed and the backup is active. All six steps of the plan are done and live
on `ms02`: terminal loop, context and helpers with sandbox, Telegram service, safe system changes,
self-modification, and notes/wake-ups/daily look. Last updated 2026-12-29.

Zosima is a general agent that runs on `ms02`. You message it on Telegram, and it
does the task with full access to the machine. It is one Rust program with a small
set of general tools. It has no special code for special tasks.

The main idea: **NixOS is the toolbox and the undo button.**

- Toolbox: Zosima can run almost any program with `nix shell nixpkgs#<name>`,
  without installing it. So it needs few built-in tools.
- Undo button: every system change makes a new generation. If the new one is
  unhealthy, the old one is activated again.

The undo button covers the system configuration. It does **not** cover your files,
databases, or messages already sent. Most of the risks come from that gap.

## Read in this order

1. [decisions.md](decisions.md): what we decided and why
2. [architecture.md](architecture.md): the parts of the program
3. [nixos.md](nixos.md): how Zosima changes the system, and itself
4. [changing.md](changing.md): the exact steps for this, which the model reads before each change
5. `risks.md`: what can go wrong, worst first (only on `ms02`, not in Git)
6. [backup.md](backup.md): nightly backup on `ms02`, needed first
7. [detailed-design.md](detailed-design.md): how Zosima behaves, topic by topic
8. [plan.md](plan.md): build order, and how we know each step works
9. [platforms.md](platforms.md): chat platforms as plugins, and the plan for Discord
