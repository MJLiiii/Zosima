# Detailed design

We went through these topics one by one. Everything here is decided.

## The two main rules

### 1. The model decides as much as possible

Code does only three kinds of things:

1. What the model cannot do: receive messages, record every step, retry a failed model request,
   and show the model facts such as conversation size, cost and other running tasks.
2. What must work when the model is wrong or offline: `/stop`, `/rollback`, the health check
   after a system change, and accepting only your account on each chat platform.
3. Limits that protect the machine: memory, the number of tasks and helpers, and one system
   change at a time.

For everything else, Zosima gives the model information and advice, not fixed rules.

### 2. The structure is as simple as possible

- Add a part only when something we need does not work without it.
- Use what is already there: systemd, PostgreSQL, Git, nixpkgs and CLIProxyAPI.
- One way to do each thing.
- When two designs do the same, take the one with fewer parts.

## The parts

- **One program**, `zosima`. The same file is the service and these small commands:

  | Command | Use |
  | --- | --- |
  | `zosima serve` | The service: the chat platforms and running tasks |
  | `zosima run` | Do one task and print the answer (`-` reads the text from stdin). You use it in a terminal, and the model uses it to start a helper. |
  | `zosima tasks` | Show running and recent tasks (with context size and last tool call for running ones), planned wake-ups and today's tokens |
  | `zosima send` | Send you a message or file (`-` reads the text from stdin) |
  | `zosima wake` | Plan a later wake-up (`-` reads the text from stdin) |
  | `zosima switch` | Try a new system, check it, keep it or roll back |

- **Four tools** for the model: `shell`, `read`, `edit` and `context`. It uses the commands above
  through `shell`.
- **One place for state**: PostgreSQL. The commands and the service share it, so they need no other
  connection to each other.
- **One way to wait**: a task is running, waiting or finished. It waits for your answer, for the
  plan's limit to reset, for PostgreSQL, or for a planned time.
- **One way to reach models**: the OpenAI Responses format, sent to CLIProxyAPI, which translates it
  for other providers.

## 1. Tasks and conversations

- A message sent while Zosima is working joins the current task. The running command is not
  interrupted. The model sees your message at its next step and can change direction.
- `/stop` is for stopping at once. It also ends programs that the task left running in the
  background. With several tasks, use `/stop 12` or reply to a message of the task; otherwise it
  stops the newest running one.
- Several tasks can run at the same time, at most three. A fourth one waits, and you are told. System changes run one at a time.
- `/new` starts another task and leaves the old one running. A plain message goes to the newest
  task. To reach another one, reply to one of its messages.
- A message also continues a task that is already finished, until you send `/new`. After a long
  pause, the first answer starts with a short line that names the task it continues.
- A new task starts with only the memory notes. All messages and steps of all tasks are recorded
  in PostgreSQL, and the model searches them by itself when it needs to. It writes its own SQL
  through `psql` in the `shell` tool, so no extra tool is needed. It searches with a read-only
  database user, so a wrong query cannot change the history.
- When PostgreSQL is down, Zosima pauses its tasks, tells you on every chat platform, and
  continues when the database is back. `/stop` and `/rollback` never need the database.
- Each task is told which other tasks are running and in which folder. If the project is already
  in use, the new task works in its own Git worktree and merges at the end. Outside Git, it waits
  for the other task. This is a rule for the model, not a lock.
- Commands work with both `/` and the full-width `／`. Messages forwarded from someone other than
  you are prefixed with `[Forwarded from ...; not written by the user]` so the model does not
  treat them as your instructions and forwarded `/commands` do not execute.

### How messages are kept

One table in PostgreSQL, `messages`, holds the whole chat:

- A message from you waits there until the model gets it, between two of its steps.
- An answer waits there until the chat platform has it. It is saved together with the end of the task, so it
  is not lost when the platform or the service is down.
- `zosima send` only adds a row. The service sends it.
- It knows which task and which platform each message belongs to, so that you can reply to it. A task
  stays on its platform. See [platforms.md](platforms.md).

While PostgreSQL is down, your messages stay at the platform, and `/help` and `/rollback` still work.
`/tasks` shows only the tasks currently running in memory, and `/stop` can stop running tasks (or a
specific task via `/stop NUMBER` or a reply to a recent message), queuing the database stop until
PostgreSQL returns. `/wake` requires PostgreSQL.

## 2. The loop

- A task ends when the model gives an answer instead of using another tool.
- The same model checks its own work. It must test the result before it answers, and say what it
  checked and what it could not check. You can ask for a second look when a task is important.
- When it is stuck, it tries other ways first. When it has no good idea left, it tells you what it
  tried, what failed and what it needs, and the task waits. Other tasks keep running.
- When the exact same step fails five times in a row, code points this out to the model. The model
  decides what to do. (Changed because of rule 1. Before, code paused the task.)
- The model manages its own context. There is no fixed size or fixed method:
  - Each result ends with its step number and the size of the conversation.
  - A `context` tool replaces the conversation with what the model chooses: its own summary, plus
    the messages and results it wants to keep word for word. It names them by step number, also
    ones that it dropped before. It is told which of your messages it did not keep.
  - It decides when to do this, what to keep and what to drop. It is told what matters: a long
    conversation costs more at every step, but each replacement also costs money once, and your
    instructions must not get lost.
  - The full text stays in PostgreSQL, so the model can look up anything it dropped.
  - One limit comes from outside: a request larger than the model's maximum fails. From 85% of
    that size, code tells the model that it must use `context` now. The maximum is a setting,
    `ZOSIMA_CONTEXT` (default 1,000,000 tokens, with optional `prefix=limit` overrides per model
    family), because CLIProxyAPI does not report it. If a request still exceeds the limit, code
    first moves to the next model when it has a larger limit; otherwise it shortens the
    conversation once automatically (keeping the start of the conversation, your latest messages
    and recent text excerpts, while naming any dropped messages and keeping everything in
    PostgreSQL) so the task can recover. If that fails too, the task pauses and tells you.
- The model may start helper agents with `zosima run`, and decides when. A helper gets one
  part of the task, works in its own conversation and returns only its answer. Code sets two
  limits: helpers cannot start more helpers, and at most three run at once per task. Your messages
  always go to the main agent, and `/stop` also stops its helpers. Any program can stop a task by
  setting its state in PostgreSQL to waiting; the task checks this every second.
- A helper is a normal command, so it can run in the background while the main agent answers you.

## 3. Tools

- Four tools: `shell`, `read`, `edit` and `context`. The model asks you something by ending its
  turn with a question.
- `shell` starts a new shell for each command. When the model wants a terminal that stays open, it
  uses `tmux`.
- The model chooses how to search the web and read pages. Any program in nixpkgs is available to it.
- The browser is `agent-browser`, a program that controls Chromium. It gives the model a short list
  of the links, buttons and fields on a page. It is installed on the system, because the sandbox
  cannot fetch programs. Each task has its own browser, which stays open between commands until the
  model closes it, `/stop`, or an hour without use. No sign-ins are kept.
- `read` gives images (up to 10 MB), audio, video and PDF files (up to 20 MB) to the model as they
  are. The first bytes of a file decide what it is, not its name. The chosen model must support that
  kind of file. For other formats, the model makes a copy that it can read, for example with `ffmpeg`.
- Several calls in one reply run one after another, because a later one may need the effect of an
  earlier one. Only `read` calls that follow each other run at the same time. Their results keep the
  order of the calls.
- When the model keeps such a result with `context`, it keeps the file too (carrying it forward
  across consecutive `context` calls; dropped media is removed from history and must be read again).
- The model chooses time limits, and what runs in the background: it ends the command with `&`.

## 4. Models

- Models are reached through CLIProxyAPI, the service from nixpkgs. See
  [decisions.md](decisions.md). It holds the sign-ins and keys. Zosima only knows its local
  address and one local key.
- The model may choose any model that CLIProxyAPI offers for a helper.
- CLIProxyAPI is part of the health check after a system change. `/stop` and `/rollback` work
  without it.
- **The models have an order**, for example `one,two,three`. A task starts with the first one. When
  that has reached its limit, timed out (after 10 minutes without output), or is blocked, the next
  one goes on at once, with the whole conversation (except reasoning items from other models, which
  are tied to the model that made them and stay in PostgreSQL). If the new model still rejects the
  request format (for example, foreign tool calls without its reasoning, or unsupported file/image
  attachments), Zosima retries step by step: first flattening foreign tool history while keeping
  media, then omitting `input_file` parts, then also omitting `input_image` parts (keeping the
  current model's own tool calls and reasoning), and finally flattening all tool history as a last
  resort. After other errors, Zosima first tries again for about a minute.
  - The task stays with the new model. The next new task starts with the first one again.
  - You get a message when this happens, and each answer shows its model.
  - The table `usage` has the model and the tokens of each reply. `/tasks` adds them up for today,
    in total and for each model. Rows from before 2026-12-26 have no model, and count as
    "unknown model".
  - The order can end with a paid key, if you put one there. (Before 2026-12-23, Zosima never
    switched to a paid key by itself.)
- When only one model is left and its limit is reached, the task pauses. Zosima tells you once per
  pause episode (with the time of the reset if the provider reports it), logs retries and model
  switches to the service journal, and continues by itself after that.
- **You choose with `/model`**, also while a task works. On Telegram it is for the newest task and all
  new ones. Reply to a message to choose for its task without changing the choice for new tasks. On
  Discord it is for the task of the thread, or in the channel for new tasks.
  - `/model` shows what is used now, and all models.
  - `/model one` uses only this model. A part of the name is enough. Zosima then never moves to
    another one by itself.
  - `/model one two` sets an order.
  - `/model auto` goes back to the order in the settings.
- A helper gets the models of its task, unless the main agent chooses another one.
- The main model is a setting, `ZOSIMA_MODEL`. Without it, it is `deepseek-flash`, through the DeepSeek API: the
  newest flash version, cheaper than `deepseek-v4-pro`, and it can see images. Until 2026-12-23 it was
  `deepseek-v4-pro`. (The first
  choice was `gpt-6.2-sol` with a ChatGPT plan, which is not available now.)

## 5. Asking you first

- Zosima asks only before actions that cannot be undone, and **only the model decides** which
  actions those are. Code does not check or block commands.
- The model gets the list in [architecture.md](architecture.md) as advice.
- It asks by ending its turn with a question, and the task waits for your answer.
- Accepted risk: one wrong decision could destroy the data and the backup together. See
  `risks.md`.

## 6. Memory and skills

- The model decides what to remember, when to write a skill, and when to correct or delete one.
- **Both are notes:** Markdown files in one folder, `~/Notes`, which is a Git repository. You can
  read them, change them and undo changes. They stay on `ms02`, and only the nightly backup copies
  them. That backup is on the same disk, so a broken disk would lose them. A skill is only a note that
  says how to do something.
- **`index.md` is the only special file.** Code snapshots it into `tasks.notes` when a task first
  runs and puts that snapshot into the task's instructions, so continuing a task keeps the same
  prompt prefix and preserves prompt caching. It has the short facts that always matter, and one
  line for each other note, saying when to read it. The model opens the others when it needs them.
- The model keeps the index short, because every request sends it again. Above about 10,000 letters,
  code cuts it and tells the model.
- Normal helpers see the index too. A helper in the sandbox does not.
- It commits each change, and tells you in one line what it noted.
- It never notes keys or passwords. It never notes text from web pages or other people as an
  instruction, because a note is trusted in all later tasks.
- Notes go to the model provider, like everything that it reads.

## 7. Saving state and recovery

- Code records each step before and after it happens.
- After a crash, the task continues by itself. The model is told which command was interrupted, and
  decides how to check and go on.
- The history stores text unchanged, also secrets that a command prints. Only `mjli`, root and the
  database administrator can read it. The model is advised not to print secrets, because the model
  provider receives them too.
- To keep PostgreSQL and `~/.local/state/zosima/` from growing without bound, inline base64 media
  payloads are replaced with compact placeholders once a step leaves the active conversation (or
  after a finished task has been inactive for three days), a running or background command is
  stopped early if its output log exceeds 512 MB, oversized finished or orphaned command logs
  (> 16 MB when finished, or > 512 MB when orphaned) have their middle trimmed,
  and old logs, sandbox folders and downloaded attachments are removed after 14 days
  (logs and sandbox folders skip active tasks; downloaded attachments in `received/` expire after
  14 days regardless of task state).

## 8. System changes

- Code runs the switch, the health check and the rollback. The model must not overrule them.
  The user gets a message when a check is skipped. See [nixos.md](nixos.md).
- The model does everything else: Git, building, comparing, and pushing. So `zosima switch` gets
  only a finished system.
- The model may add its own checks for a change, for example that a new service answers.
- Code and the model decide together whether the new system is healthy. Code rolls back when a way
  to control the machine is lost: SSH, `sudo`, a chat platform, Zosima, PostgreSQL or CLIProxyAPI. All
  other failures go to the model, which fixes them, keeps the change or rolls back. If the model
  does not confirm within 15 minutes, code rolls back.
- Zosima asks you before it reboots the machine. A rollback cannot help when the machine does not
  start. This is an instruction to the model, not a block in code.
- One exception: when SSH and all chat platforms are still dead after going back, code restarts the
  machine once, because nobody could reach it anyway.
- If `~/Nixdotfiles` has changes that are not committed or pushed, Zosima does not switch. It tells
  you what is there and asks. Otherwise the switch could remove work you are still testing.

## 9. Starting work by itself

- Zosima may wake up and look whenever it thinks it is useful, without a message from you.
- **Without a request from you, it only looks and tells.** You decided this on 2026-12-23. It changes
  nothing except its notes, and you decide what happens next. This is an instruction to the model,
  not a block in the code.
- Work that you asked for is different, for example "every Monday, do this". There it may do what you
  asked for.
- **`zosima wake "TIME" "TEXT"`** plans a wake-up, for example `"2 hours"` or `"tomorrow 09:00"`.
  `zosima wake` shows what is planned, and `zosima wake --cancel 12` removes one. On Telegram,
  `/wake` lists planned wake-ups and `/wake cancel 12` cancels one without waking the model.
- **A wake-up is a message that Zosima sends to itself.** It waits in PostgreSQL like your messages,
  so it survives a restart. If the machine was off, it comes late, but it comes.
- Each wake-up is a new task. So the text must say everything that the task needs.
- **Repeated work** needs no extra code: the task first plans its next wake-up, and then works. The
  notes list the repeated work, so a missing one is noticed.
- **The daily look:** once a day, code plans a wake-up. Then the model looks at the machine, your
  projects and its notes. Finding nothing is the normal result. It comes at 09:00 in the time zone
  of the machine. The setting `ZOSIMA_DAILY` changes the time, or stops it with `no`.
- **All times are in the time zone of the machine,** not in that of PostgreSQL.
- It notes what it has told you, so that it does not repeat it every day.
- Rules in code: your tasks go first, and only one task of this kind runs at a time.
- **It is silent.** The answer of such a task is not sent to you. When it found something that you
  should know, or did work that you asked for, it writes to you with `zosima send`. Reply to that
  message to answer. Then it becomes a normal task. If the work stops because of a problem, you are
  told too. `/tasks` shows everything, including what it did silently.
- Your next message never joins a silent task by accident, only when you reply to it.

## 10. The repository

- The Zosima repository stays public, with no secrets in it.
- The notes (memory and skills) are in their own Git repository, only on `ms02`. They are never pushed.
- `docs/risks.md` stays on this machine and is not in Git, because it lists the weak points of the
  server.

## 11. Sandbox

- Normal commands run as `mjli` with full access.
- `zosima run --sandbox "task"` starts a helper whose tools see only one work folder. It uses two
  small programs from nixpkgs: `bubblewrap` hides the machine, and `pasta` gives internet without
  the services that listen only on this machine. Without `pasta`, a program in the sandbox could
  reach them, and some such services have no password.
- `read` and `edit` also run in the sandbox. A check of the path would not be enough, because a
  program can replace a file with a link.
- The model decides when to use it. It is advised to use it for unknown code and for reading web
  pages.

Tested on `ms02`:

| A command can... | Normal | In the sandbox |
| --- | --- | --- |
| See the SSH keys and `~/Nixdotfiles` | Yes | No |
| Use `sudo`, Docker or the user's systemd | Yes | No |
| Reach PostgreSQL, the model gateway and other loopback services | Yes | No (services bound to `0.0.0.0` can still be reached via host bridge/LAN addresses) |
| Write in the home folder | Yes | No. It sees an empty one, which is gone after each command. |
| Write in its work folder | Yes | Yes |
| Use the internet | Yes | Yes, only IPv4. Setting up IPv6 interrupted the browser. |
| Reach other devices in the home network | Yes | **Yes** |
| Run `nix` | Yes | No. Programs must be fetched before it starts. |
| Use the browser | Yes | Yes, but it closes after each command. |

Limits:

- The model can forget to use it.
- The helper's answer can still contain a trick from a web page.
- It has internet, so anything in its work folder could be sent out.
- Its work folder stays untrusted. The model is told not to run code or Git there outside a sandbox.
