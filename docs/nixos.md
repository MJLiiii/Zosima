# Changing NixOS safely

## One path for every change

A new package, a new service and a new Zosima version all follow these steps.

1. **Lock.** Only one system change at a time.
2. **Check your checkout.** If `~/Nixdotfiles` has uncommitted or unpushed work, stop
   and tell you. Otherwise the switch could remove changes you are still testing.
3. **Edit in a separate Git worktree**, based on the latest `origin/main`.
   Your own checkout is not touched.
4. **Build.** Format, evaluate, then build. If it fails, fix it and try again. Nothing on
   the running system has changed yet.
5. **Compare.** Save the list of changed packages and services for the report.
6. **Try it.** `zosima switch` activates the new system with `test`. This makes it
   active but does **not** make it the default for the next boot.
7. **Check health** (below).
8. **Healthy:** make it the boot default, commit, push `main`, and update your checkout.
   **Unhealthy:** activate the old system again and send you the error.

Step 6 is the important one. If the machine freezes or is restarted during the check, it
boots the old, working system.

This is why Zosima does not call `./rebuild switch`. That script sets the boot default
immediately and has no health check. You can keep using it yourself.

### Shared files

`modules/common.nix` and most of `home/` also affect the macbook. Before pushing, Zosima
checks that the macbook configuration still evaluates. I confirmed that this works on
`ms02`. It finds most mistakes, but it does not build the macbook system.

### Weekly updates

The GitHub job merges a new `flake.lock` every week after evaluating it, not building it.
Zosima must apply such an update as its own change first. If it is mixed with another
change and something breaks, the cause is unclear.

## Health check

**Checked by code.** If one of these fails, the old system comes back. The model cannot
overrule this.

- `sshd` is running, port 22 is allowed, and your SSH keys are still there
- The network route and DNS work
- Zosima has started, opened PostgreSQL, and reached Telegram and CLIProxyAPI

**Judged by the model.** Code gives it the list of services that failed after the change but
worked before. The model can also run its own checks. It fixes the problem, keeps the change and
reports the failure to you, or rolls back. If it does not confirm the new system within
15 minutes, code rolls back.

This keeps two ways into the machine: SSH and Telegram. It cannot fully prove that SSH
works from outside, because the check runs on `ms02` itself.

A new kernel only starts after a reboot, so this check does not test it. Zosima tells you
when a reboot is needed, and asks before it reboots.

## Zosima changing itself

1. Change the code in `~/Projects/Zosima`, run the tests, commit and push.
2. Update the `zosima` input in `~/Nixdotfiles`.
3. Follow the same path as above.

`zosima switch` always runs from the **old** version during the change. So a broken new
version cannot break its own rescue.

The GitHub job must be able to download the Zosima repository. A local path or a private
repository without a token would make the weekly update fail for both machines.

## What NixOS gives us

| Feature | Use in Zosima |
| --- | --- |
| Generations | Undo a system change |
| `test` activation | Try a change without making it permanent |
| `nix shell` | Any tool, no installation |
| `flake.lock` | Same versions every time |
| Build before activation | A build error never touches the running system |
| systemd settings in Nix | Memory limits, restart rules and schedules, all in Git |
| NixOS VM tests | Test Zosima's rollback in a virtual machine. `/dev/kvm` is available. |

## What NixOS does not undo

- Files in `/home`, `/var` and `/srv`
- Database contents and database upgrades
- Pushed commits, sent messages and spent money

These need backups or a question to you first.
