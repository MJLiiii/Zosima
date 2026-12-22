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

Done when:
- In a very long task, the model shortens its conversation by itself and still follows an
  instruction from the beginning.
- It finds a detail that it dropped, by searching PostgreSQL.
- A helper returns an answer while you talk to the main agent.
- A helper in the sandbox cannot read the SSH keys, use `sudo` or reach Docker.

## Step 3: service and Telegram

Add the systemd service, Telegram, `zosima send`, several tasks at once and the commands.

Done when:
- A task continues after the service is restarted.
- `/stop` ends a running command, its child processes and its helpers.
- A message from another account is ignored.
- When PostgreSQL stops, tasks pause and you are told. They continue when it is back.

## Step 4: system changes

Build `zosima switch`.

Done when, **in a virtual machine**:
- A good change is kept, committed and pushed.
- A change that breaks the network or stops `sshd` is rolled back without help.
- A failed service that is not critical is given to the model, which decides.
- When the model does not confirm within 15 minutes, the change is rolled back.
- A power-off during the health check boots the old system.

Only then use it on `ms02`.

## Step 5: changing itself

Done when, in a virtual machine:
- Zosima deploys a small improvement to itself.
- A new version that crashes at start is replaced by the old one, and the task reports it.

## Step 6: skills, memory and own initiative

Done when:
- It uses a skill it wrote in an earlier task.
- A repeated task runs and reports to you.
- It wakes up by itself, finds nothing to do, and does not disturb you.

## How to judge "general"

Write down 20 real tasks you want done, of different kinds. Run them after each step and
count how many finish without help. When one fails, first ask whether a better general
tool, instruction or skill would fix it. Do not add code for only that task.

## Not now

- Web interface
- Agents that talk to each other (helpers only return an answer)
- Local models: `ms02` has too little memory and no suitable GPU
- Controlling the macbook
