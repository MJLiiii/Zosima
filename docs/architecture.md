# Architecture

```text
 You (on a chat platform)
      |
      v
+-------------------- zosima.service (runs as mjli) ---------------------+
|  Platforms --> Task manager   -->  Agent loop  -->  CLIProxyAPI  ------|--> models
|                      |                 |                               |
|                      v                 v                               |
|                 PostgreSQL           Tools: shell, read, edit, context |
+----------------------------------------|-------------------------------+
                                         | system change
                                         v
                    zosima switch (separate, short-lived, runs as root)
                    activate -> check health -> keep or roll back
```

`zosima switch` runs as a separate process for a reason. A switch can restart `zosima.service`, and
a program that is being restarted cannot check whether the restart worked.

## The loop

1. Send the conversation and tool list to the model.
2. If the model asks for tools, run them in order and add the results. Only `read` calls that
   follow each other run at the same time.
3. Repeat until the model gives a final answer.
4. Save every step to PostgreSQL **before** and **after** it happens.

After a crash or restart, unfinished tasks continue. If a command started but its
result was never saved, the model is told so. It should look at what happened first, and
not simply run the command again.

The model manages its own context: it decides when to shorten the conversation and what to
keep. The full log stays in PostgreSQL.

## Tools

Only four, on purpose:

| Tool | Use |
| --- | --- |
| `shell` | Run any command, with a time limit. Can run in the background. |
| `read` | Read a text file, image, audio, video or PDF. |
| `edit` | Create or change a file. |
| `context` | Replace the conversation with a shorter one that the model chooses. |

Everything else comes through `shell`:

- Asking you: no tool is needed. The model ends its turn with a question.
- Searching old messages: `psql`.
- Sending you a message or file: `zosima send`.
- Giving a part of the task to a helper agent: `zosima run`.
- Planning a later wake-up: `zosima wake`.
- A missing program: `nix shell nixpkgs#ffmpeg -c ffmpeg ...`. On `ms02` this already
  uses the same nixpkgs version as the system.
- A project with its own tools: `nix develop`.
- Web pages: `curl`, or the browser `agent-browser` with Chromium.

Each command runs in its own systemd unit, a scope of your user. So a heavy command cannot take
Zosima down with it, `/stop` ends all of its child processes, and a long job survives a restart of
Zosima. One command may use half of the memory, and all commands together 70%. Builds by Nix are not
included, because the Nix daemon runs them.

## Skills and memory

Both are Markdown notes in a Git repository, and the model decides what to write. A skill is a note
that explains how to do something. The index of the notes is part of the instructions of each task.
See [detailed-design.md](detailed-design.md), part 6.

## Chat platforms

Each platform is a plugin: one file in `src/platforms/` behind one small interface. The rest of
Zosima never names a platform, and all platforms are equal. `ZOSIMA_PLATFORMS` says which are on.
There are two, Discord and Telegram. [platforms.md](platforms.md) explains the design.

## Discord

- A message in the channel starts a task and opens a thread for it. In the thread you talk to this
  task. So several tasks at the same time stay apart.
- Only your account is accepted, and only in this channel and its threads.
- You can send files up to 100 MB, several in one message. Zosima can send files up to 20 MB.
- Answers show Markdown, but no tables. Long ones come in several messages.
- The commands below are also in the menu that opens when you type `/`.

## Telegram

- Only your numeric account ID in a private chat is accepted. Everything else is ignored.
- One message per task shows progress and is updated in place. You are not flooded.
- When a task ends you get the result, the time and the tokens used.
- You can send files up to 20 MB, and Zosima can send files up to 50 MB. These are Telegram's limits.
- Photos, voice messages, videos, animations and stickers from you arrive as files, which the model
  opens with `read`. Zosima sends pictures, audio and video so that Telegram shows or plays them. If
  Telegram refuses that, or a picture is larger than 10 MB, you get a normal file.
- Answers show Markdown: bold text, lists, headings, tables, links and code. If Telegram refuses the
  format, you get the same text as it is written, cut into several messages if it is long.

These commands are handled by code, not by the model, so they work even when the model
or its provider is broken:

| Command | Action |
| --- | --- |
| `/help` | Show usage and available commands (same as `/start`) |
| `/new` | Start a new task |
| `/tasks` | List tasks, also those Zosima started itself, and today's token use, in total and for each model |
| `/stop` | Stop a task and its commands |
| `/model` | Show the models, choose one, or set their order. See [detailed-design.md](detailed-design.md) |
| `/wake` | List planned wake-ups, or cancel one with `/wake cancel NUMBER` |
| `/rollback` | Return to the system before the last change. See [nixos.md](nixos.md) |

## When Zosima should ask

- Deleting data that is not in the latest good [backup](backup.md)
- Deleting or changing the backup itself
- Formatting or repartitioning a disk
- Removing old system generations (this removes the undo button)
- Rebooting the machine (a rollback cannot help if it does not start)
- Force-pushing or deleting a remote Git branch
- Spending money
- Sending a message to anyone except you, or publishing something

If you do not answer, the task waits.

**This list is advice to the model, not a check in code.** The model decides if an action needs
your OK. Nothing stops it if it decides wrongly.
