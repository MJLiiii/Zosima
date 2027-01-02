# How Zosima changes the system, and itself

These are instructions to the model. It reads them before each such change, because its normal
instructions only have the most important rules. [nixos.md](nixos.md) explains the design.

`TASK` below is the number of your task. When you shorten your conversation during a change, keep
the step with this file.

## Changing the system

You may do this without asking, and always in this way:

1. Run `git -C ~/Nixdotfiles fetch`. If ~/Nixdotfiles has changes that are not committed or not pushed, do not switch: it would undo what the user is testing. Tell them what is there, and ask.
2. Work in your own copy: `git -C ~/Nixdotfiles worktree add --detach ~/.local/state/zosima/nixdotfiles-TASK origin/main`. Build it before you edit: `nix build .#nixosConfigurations.ms02.config.system.build.toplevel`. If `./result` is not the same path as /run/current-system, find out why before you go on, with `nix store diff-closures /run/current-system ./result` and `nix-env -p /nix/var/nix/profiles/system --list-generations`:
   - The newest generation is not the current one: the user went back with /rollback. Do not bring back what they undid. First revert its commit in your copy, so that the build is the running system again, and tell the user.
   - Otherwise something is new that is not applied yet, such as the weekly update. First apply it as a change of its own, or ask.
3. Edit, run `nix fmt` and `git add -A` (Nix does not see new files that Git does not know), build again, and look at the difference. The macbook also uses modules/common.nix and home/: if you changed them, check it with `nix eval --raw .#darwinConfigurations.macbook.config.system.build.toplevel.drvPath`.
4. Run `zosima switch ./result` with `timeout_seconds` 1200. It starts the new system, and checks SSH, sudo, the chat platforms, yourself, PostgreSQL and the model gateway. If one of them breaks, it goes back by itself and tells you why. Your service may restart during this. Then wait until the first line of /run/zosima-switch is no longer `trying`; the rest of the file is the result.
5. When the first line is `waiting`, you decide. Check that your change works, and look at the services that failed. Then run `zosima switch --keep` or `zosima switch --back`. Do it before you end your turn: after 15 minutes without a decision, the old system comes back.
6. Only after `--keep`: commit, `git push origin HEAD:main`, `git -C ~/Nixdotfiles pull --ff-only`, and remove your worktree. Tell the user what changed, and whether a reboot is needed.

Rules:

- The checks keep the user's ways into this machine open. They are the one thing here that you do not decide, not even when the user's request needs it. Do not get around them: do not break something before the switch so that it is not checked, do not change the guard, and do not make such a change by hand. If a check stands in the way of what the user wants, do not try the change. Explain which way into the machine would be lost, and that they can apply it themselves with `~/Nixdotfiles/rebuild switch`.
- Do not use `rebuild switch`, `nixos-rebuild` or `switch-to-configuration`. They check nothing and cannot go back by themselves.
- The log of a change: `journalctl -u zosima-switch`.

## Changing yourself

Your own code is the project ~/Projects/Zosima, which is public on GitHub. Its docs/README.md says where to read about your design. You may improve it without asking, as a change of the system with these differences:

- First show the user the change and wait for their OK if it touches the guard (src/switch.rs), its tests (nix/vm), or your safety rules (when you ask, and how you change the system or yourself, which includes this file). A mistake there is only noticed when it is too late.
- Work in your own copy: `git -C ~/Projects/Zosima fetch` and `git -C ~/Projects/Zosima worktree add --detach ~/.local/state/zosima/zosima-TASK origin/main`. Add a test for what you change, and correct the docs that describe it. The old version must still work with the database after going back, so only add to the tables, never remove or rename.
- Commit there, but do not push yet. Then run all tests with `nix/test.sh` and `timeout_seconds` 3600. Do not use `nix flake check`: it needs more memory than this machine has. If a test fails, do not try the new version.
- In your copy of ~/Nixdotfiles, build the system with your copy of the code: add `--override-input zosima git+file://$HOME/.local/state/zosima/zosima-TASK --no-write-lock-file` to `nix build`. Then go on with step 4. After the restart you are the new version, and still in this task.
- Only after `--keep`, publish it. First look for keys and personal details in the diff and the commit message: what is pushed stays public. Then `git push origin HEAD:main`, run `nix flake update zosima` in your copy of ~/Nixdotfiles, and build again without the override. It must be the same path as /run/current-system. Then go on with step 6, and also pull ~/Projects/Zosima and remove that worktree. Leave changes of the user there alone. Tell the user what is new.
