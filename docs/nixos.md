# Changing NixOS safely

## One path for every change

A new package, a new service and a new Zosima version all follow these steps. The model does
all of them except the trial, which is code. The exact commands are in [changing.md](changing.md). The
model reads that file before each change, because its normal instructions only have the main rules.

1. **Check your checkout.** If `~/Nixdotfiles` has uncommitted or unpushed work, stop
   and tell you. Otherwise the switch could remove changes you are still testing.
2. **Edit in a separate Git worktree**, based on the latest `origin/main`.
   Your own checkout is not touched.
3. **Build and compare.** If the build fails, fix it and try again. Nothing on the running
   system has changed yet.
4. **Try it** with `zosima switch ./result` (below).
5. **Decide.** The model tests its change, and then keeps the system or goes back.
6. **Kept:** commit, push `main`, and update your checkout.

Zosima does not use `./rebuild switch`. That script sets the boot default
immediately and has no health check. You can keep using it yourself.

## The trial: `zosima switch`

It gets a finished system and knows nothing about Git or your repository.

| Command | Use |
| --- | --- |
| `zosima switch ./result` | Start the new system and check it |
| `zosima switch --keep` | Check it again, and make it the boot default |
| `zosima switch --back` | Return to the old system |
| `zosima switch --previous` | Go to the system before this one, like `/rollback` |

- The work is done by the **guard**: a separate systemd unit of root, `zosima-switch`, that uses the
  programs of the old system. So the change can restart Zosima, or break it.
- Only one guard can run, so there is only one system change at a time.
- The new system is active, but **not** the default for the next boot. If the machine freezes or
  loses power during the trial, it boots the old, working system.
- The guard goes back when a check fails for 90 seconds, or when nobody decides in 15 minutes.
  Then it tells you on every chat platform, directly, without PostgreSQL and without the model.
- **Last resort:** if SSH and all chat platforms are still dead after going back, the guard restarts
  the machine once. You agreed to this on 2026-12-22, and to several platforms on 2027-01-01.

## `/rollback`

- During a trial, it ends the trial.
- Otherwise it goes to the system before this one, with the same checks. If you could not reach the
  machine with that one, it returns to the present system and tells you.
- It skips systems that you have already undone. The guard notes them in `/var/lib/zosima-undone`,
  so this also works after a restart and without PostgreSQL.
- It is not in the bot's menu, so that a wrong touch does not send it. Type it.
- It does not change `~/Nixdotfiles`. The next change would bring back what you undid, so Zosima
  undoes it there first.

### Shared files

`modules/common.nix` and most of `home/` also affect the macbook. Before pushing, Zosima
checks that the macbook configuration still evaluates. I confirmed that this works on
`ms02`. It finds most mistakes, but it does not build the macbook system.

### Weekly updates

The GitHub job merges a new `flake.lock` every week after evaluating it, not building it.
Zosima must apply such an update as its own change first. If it is mixed with another
change and something breaks, the cause is unclear.

## Health check

**Checked by code.** If one of these fails, the old system comes back. The model must not
overrule this.

- SSH answers, tested through the firewall from a small separate network
- At least one of the SSH keys from before is still there
- You can log in, and `sudo` works
- Each chat platform that is on answers, so the network, DNS and the token work
- Zosima has started, has PostgreSQL and its chat platforms, and does not start again and again
- CLIProxyAPI answers. Whether DeepSeek works is not checked: that is not the fault of a change.

A check that failed already before the change does not count. Otherwise Zosima could not repair a
broken system. The guard tells you which checks it skips. When a chat platform did not work, only this
platform is skipped: the rest of Zosima and the other platforms still count. You agreed to this on
2027-01-02.

**A change that needs a check to fail**, such as closing port 22, is left to you. The model must not
try it. It explains what you would lose, and how you can apply it yourself.

**Judged by the model.** Code gives it the list of services that failed after the change but
worked before. The model can also run its own checks. It fixes the problem, keeps the change and
reports the failure to you, or rolls back.

This keeps your ways into the machine: SSH and each chat platform. It cannot fully prove that SSH
works from outside, because the check runs on `ms02` itself.

A new kernel only starts after a reboot, so this check does not test it. Zosima tells you
when a reboot is needed, and asks before it reboots.

## Zosima changing itself

It is a system change like any other, with the same guard. The only new thing is where the change
comes from. So the program needed no new code, only a few new steps in [changing.md](changing.md).

1. Work in its own copy (worktree) of `~/Projects/Zosima`, so your files there are not touched.
2. Change the code, the tests and the docs. Commit, but do not push. Run all tests with
   `nix/test.sh`, also those in virtual machines. (`nix flake check` needs more than 11 GB of memory.
   It once used up the memory of `ms02`.)
3. Build the system from this local copy, and try it with `zosima switch`.
4. The service restarts, and **the new version continues the same task**. It checks the change and
   keeps it.
5. Only then: push Zosima, update the `zosima` input in `~/Nixdotfiles`, and push that too. The
   system built from GitHub must be exactly the one that runs. (Checked on 2026-12-23: it is.)

So a change that does not work is never published.

What happens when the new version is bad:

| Problem | Result |
| --- | --- |
| It fails a test | It is not tried |
| It crashes at start | The guard goes back. The old version continues the task and tells you |
| It starts, but cannot do a task | Nobody confirms it, so the guard goes back after 15 minutes |
| It works, but you do not like it | `/rollback` |
| The guard itself is broken | Not noticed at once, see below |

Decided by you on 2026-12-23:

- **It asks you first** before it changes the guard, the tests of the guard, or its own safety rules.
  It shows you the change. Everything else in its code it may change alone.
- **It pushes without asking**, after the change runs and is kept. The repository is public, so it
  first looks for keys and personal details in the change. Then it sends you a short summary.
- Both are instructions to the model, not blocks in the code, like all such rules.

Also important:

- **The guard** always runs from the **old** version during a change. So a broken new version cannot
  break its own rescue. But a mistake in the new guard shows only at the next change. The tests in
  virtual machines are the protection against that.
- **The database** is not undone. So a new version may only add to the tables, never remove or
  rename. Then the old version still works after going back.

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
