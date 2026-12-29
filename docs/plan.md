# Plan

Each step gives you something usable. Do not start a step before the one above passes.

## Step 0: backup (done 2026-12-22)

Activate the backup on `ms02` and test one restore. See [backup.md](backup.md). This does not
need any Zosima code.

## Step 1: the loop, in a terminal

Turn on CLIProxyAPI on `ms02`. Build the loop with `shell`, `read` and `edit`, and record every
step in PostgreSQL.

**Done on 2026-12-22**, with the DeepSeek API:

- It completed a small real task in a test folder: find two bugs in a program, fix them and write a
  test.
- `deepseek-v4-pro` and `deepseek-flash` both did this task.
- A failed or cut-off model request is retried, and nothing runs from the failed reply. This was
  tested only with fake providers, because a real one does not fail when we want it.
- After the program was killed in the middle of a command, both models first checked what had
  happened, and did not run the command twice.

All these runs together cost less than $0.05.

## Step 2: context and helpers

Add the `context` tool, and let the model start helpers with `zosima run`, also in the
sandbox.

**Done on 2026-12-22**, with the DeepSeek API:

- `deepseek-flash` read 24 long files. At about 96,000 tokens it shortened its conversation by
  itself, and still followed the rules from the beginning. All 24 answers were right.
- `deepseek-v4-pro` did the same with 10 files and a limit of 60,000 tokens.
- After the files were removed, both models found a detail that they had dropped, by searching
  PostgreSQL.
- A helper worked in the background while the main agent answered another question. Later the main
  agent gave the helper's result.
- A helper in the sandbox could not read the SSH keys, use `sudo` or reach Docker.
- Asked to read a web page it should not trust, the model used the sandbox by itself.

## Step 3: service and Telegram

Add the systemd service, Telegram, `zosima send`, several tasks at once and the commands
`/new`, `/tasks` and `/stop`.

**Done on 2026-12-22.** The service runs on `ms02` and answers on the real Telegram. Files, `/stop` and
several tasks at once were tested only with a fake Telegram.

- A task continues after the service is restarted. Its running command goes on during the restart.
- `/stop` ends a running command, its child processes and its helpers.
- A message from another account, or from a group, is ignored.
- When PostgreSQL stops, tasks pause and you are told. They continue when it is back.
- With `deepseek-v4-pro`: it answered a question about a file, made a chart and sent it, and a
  message sent during the work was included in the answer.

`/rollback` moves to step 4, where a virtual machine can test it.

## Step 4: system changes

Build `zosima switch` and the command `/rollback`.

Done when, **in a virtual machine**:
- A good change is kept, committed and pushed.
- A change that breaks the network or stops `sshd` is rolled back without help.
- A failed service that is not critical is given to the model, which decides.
- When the model does not confirm within 15 minutes, the change is rolled back.
- A power-off during the health check boots the old system.

**Done on 2026-12-23.** Tested in virtual machines, and then installed on `ms02`. There, a trial with
the system that was already running passed all checks. Then the model installed a program there, and
`/rollback` undid it.

- All five points above work. Eleven tests repeat them, see `nix/vm/`. Also tested: lost SSH keys, lost
  `sudo`, a new Zosima that crashes, `/rollback` without PostgreSQL, and the last-resort restart.
- With `deepseek-v4-pro` and a small copy of the dotfiles, it installed programs, limited its own
  memory (which restarts it in the middle), and committed and pushed.
- It stopped and asked when the checkout had uncommitted work.
- It kept a system with a failed service, because the script for it was still missing, and said so.
- **Two mistakes, both corrected and tested again:** it did not leave closing port 22 to the
  user, and it brought back a change that `/rollback` had undone.
- `deepseek-flash`, the default since 2026-12-23, did five of these tasks again without a mistake:
  both refusals to close SSH, uncommitted work, a change that restarts Zosima, and a change after
  `/rollback`.

## Step 5: changing itself

Done when, in a virtual machine:
- Zosima deploys a small improvement to itself.
- A new version that crashes at start is replaced by the old one, and the task reports it.
- Asked to change the guard, it shows the change and waits for your OK.
- Nothing is pushed before the new version runs and is kept.

The design is in [nixos.md](nixos.md), "Zosima changing itself".

**Done on 2026-12-23** in a virtual machine with copies of both repositories, and verified live on
`ms02` across repeated self-improvement deployments.

- **Improvement:** asked to show the model of each task in `/tasks`, it changed the code, a test and
  the docs, and ran all tests. It switched, continued as the new version, kept it, and then pushed.
  This took 16 minutes, most of it for the tests.
- **Crash:** a version that ends right after its start was undone after 90 seconds. The old version
  continued the task and reported it. Nothing was pushed.
- **Guard:** asked to change the 15 minutes to 30, it showed the change and waited for an OK.
- Two mistakes found and corrected: `nix flake check` did not work, and the tests failed when Zosima
  ran them with its own settings.

## Step 6: skills, memory and own initiative

Done when:
- It uses a skill it wrote in an earlier task.
- It remembers a fact about you in a later task, and corrects it when you say it is wrong.
- A repeated task runs and reports to you, also after a restart of the machine.
- It wakes up by itself, finds nothing to do, and does not disturb you.
- It wakes up by itself, finds a problem, and tells you without changing anything.

The design is in [detailed-design.md](detailed-design.md), parts 6 and 9.

**Done on 2026-12-23** in virtual machines and running live on `ms02` (notes, wake-ups, and daily
look active).

- **Memory:** told once that the user is a vegetarian, it suggested such a dinner in a new task. When
  the user said that they eat fish now, it corrected the note.
- **Skill:** it needed 4 minutes to understand an unknown file format, and noted how to read it by
  itself. A later task opened the note and needed 15 seconds.
- **Later work:** a reminder came after one minute. Work every two minutes went on after a restart of
  the machine, and ended when the user said stop.
- **Daily look:** it was silent when nothing was wrong. It told the user about a broken service,
  repaired nothing, and did not tell it again the next time.

## How to judge "general"

Write down 20 real tasks you want done, of different kinds. Run them after each step and
count how many finish without help. When one fails, first ask whether a better general
tool, instruction or skill would fix it. Do not add code for only that task.

## Not now

- Web interface
- Agents that talk to each other (helpers only return an answer)
- Local models: `ms02` has too little memory and no suitable GPU
- Controlling the macbook
