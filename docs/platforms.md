# Chat platforms as plugins, and Discord

Status: **agreed** on 2027-01-01. Step 1 is live on `ms02` since that day. The Discord plugin is
written and tested since 2027-01-02, and not turned on yet. Part 3 has the order of the work.

Chosen by you:

- Discord, because several tasks at the same time are hard to manage in one Telegram chat.
- Discord's Gateway, instead of asking for new messages every two seconds.
- Each platform is like a plugin, and not a part of the main loop or the core.
- All platforms are equal. None is the main one.

# Part 1: platforms as plugins

## Before

The agent loop hardly knew about Telegram. But the service did: `serve.rs` got Telegram's updates,
confirmed them, handled its errors and sent with its methods, in between starting and stopping tasks.
The history had a column `telegram_id`, and the guard called Telegram directly. A second platform would
have doubled all of this.

## The boundary

```text
 platforms/telegram.rs --+                       +-- tasks and commands (serve.rs)
                         |                       +-- agent loop (agent.rs)
                         +--- one interface -----+
                         |  (platforms/mod.rs)   +-- history (history.rs)
 platforms/discord.rs ---+                       +-- guard (switch.rs)
```

**The core never names a platform, and a platform never touches a task, the database or the model.**

| The core does | A platform does |
| --- | --- |
| Start, continue and stop tasks | Connect, reconnect, and find missed messages |
| Decide what each command does | Show the commands in its own way, for example a menu |
| Decide which task a message goes to | Say what the message was: in a thread, a reply, or neither |
| Keep messages until they are sent, and try again | Send once, and say what was delivered or why not |
| Write answers in Markdown | Turn them into its own format, and cut them to its length |
| | Accept only your account |

## The interface

A platform has these functions, and nothing else:

| Function | Use |
| --- | --- |
| `listen` | Runs all the time. Gives each message to the core, and says whether the connection works. |
| `open` | Makes the place for a new task, with its title. Discord opens a thread. Telegram returns its only chat. |
| `send`, `send_file` | Send to a place. They return the numbers of the messages. |
| `link` | What you can touch in `/tasks` to get to a task. Telegram has nothing for this. |
| `edit`, `typing` | Update the progress message, and show that Zosima works |
| `download` | Get a file that you sent |
| `check` | Does it work? For the guard, over HTTP only. |
| `confirm` | Never give this message again. Only for `/rollback` when the disk is broken, so that it does not run twice. |
| `advice`, `usage` | The text for the model: format, length and size of files. The text for you in `/help`: how to reach a task. |

Three details keep it small:

- **A place is a text that only the platform understands**, for example the number of a thread. The
  core keeps it and gives it back. When you delete it, the platform says so, and the core asks for a
  new one.
- **Each message comes with what you meant:** this place, a reply to that message, the newest task, or
  a new task. Discord uses this place and a new task. Telegram uses a reply and the newest
  task. So both kinds of routing work with the same core.
- **A command is a message that starts with `/`.** Discord's menu is turned into the same text. So a
  new command is added once, in the core. The core also says which words can follow a command, and
  which one is too important for one touch in a menu: `/rollback`.

The core also tells a platform which messages are not saved yet: each message has a ticket, which
goes away when it is saved. Until then, Telegram does not confirm it, and Discord does not move its
mark.

## Adding another platform

One file in `src/platforms/`, and one line in the list of platforms. No change to the loop, the
tasks, the history or the guard.

Two tests protect this:

- One set of tests runs against every platform, each with a fake server: send, cut long text, lose
  the connection, send again, ignore strangers. It is in `tests/platforms.rs`.
- One test fails when a file outside `src/platforms/` names a platform. The exceptions are the
  database, for the old column, and texts for people.

## Plugins inside the program, not separate programs

The plugins are compiled into `zosima`. They are not loaded while it runs.

Separate programs that talk through PostgreSQL would be split more strictly. I advise against it:

- `/stop` and `/rollback` must work without PostgreSQL, so they would need a second connection to the
  core.
- Each platform would be one more service to start, check and roll back.
- Only we write platforms, and Zosima can already change and deploy itself.

The interface is the same in both cases, so this can change later.

## Which platforms are on

One setting, `ZOSIMA_PLATFORMS`, for example `discord,telegram`. The order means nothing: **all
platforms are equal**, and they run side by side. When one is down, the others go on.

- A task stays on the platform where you started it.
- Work that Zosima starts itself, such as the daily look, writes to the platform where you wrote
  last. So you get it once, and where you are. This is decided when the work starts.
- Messages of the guard go to every platform, because they matter and one platform may be down. So
  does the message that PostgreSQL does not work.
- "The newest task" and `/new` count for each platform on its own. `/stop` without a number also
  looks first at the tasks of the platform where you write it.
- When a platform is turned off, its tasks go on where you wrote last.
- Without the setting, it is `telegram`, as today.

**Telegram stays**, as one of the plugins. This replaces my earlier plan to remove it. The code and its
tests exist, it costs little behind the interface, and it is another way to reach you when Discord
is down. Leave it out of the setting to turn it off.

## The database

| New column | Holds |
| --- | --- |
| `tasks.platform`, `tasks.place` | Where the task is. The place is empty until the platform has made it. |
| `messages.platform`, `messages.platform_id` | The number of a message on its platform. It is text, because other platforms also use letters. |

Old rows are filled from `telegram_id`. That column stays, and a trigger in the database keeps it and
the new columns in step, in both directions. So the old version works after a rollback, and the new one
finds what the old one wrote.

## The guard

- It checks each platform that is on, with `check`. One that worked before the change must work after
  it, otherwise the change is undone.
- It sends its messages to every platform that is on.
- The last resort becomes: restart when SSH **and** all platforms are dead.

You agreed to this change of the guard on 2027-01-01.

# Part 2: Discord

## How it looks

A private server with only you and the bot, and one text channel, `#zosima`.

**In the channel you start tasks. In a thread you talk to one task.**

| You write | What happens |
| --- | --- |
| A message in the channel | A new task starts, and a thread opens under your message |
| A message in a thread | It goes to that task, also while it works or when it is finished |
| `/stop` in a thread | Stops this task and its helpers |
| `/stop` or `/stop 12` in the channel | Stops the newest running task, or task 12 |
| `/model NAME` in a thread | Changes the model of this task only |
| `/model NAME` in the channel | Changes the model of new tasks only |
| `/tasks` | Lists the tasks, each with a link to its thread |
| `/wake`, `/rollback`, `/help` | As now, in both places |

- Discord shows the commands in a menu while you type `/`. Typed as plain text, also with `／`, they
  work too, as now.
- When you choose a command in the menu, the chat first shows it, for example `/stop 12`. The answer
  follows as a normal message.
- `/rollback` is in the menu, so it asks for one more choice, "yes", before it can be sent.
- `/new` is not in the menu, because each message in the channel is a new task.
- A thread that you open yourself in the channel also starts a task.
- Progress, answers, files and questions of a task go into its thread. Messages of no task go into
  the channel.
- **Work that Zosima starts itself** stays silent as now. When it first writes to you, a new thread
  opens. You answer there.
- A quiet thread leaves the list after three days. Writing in it brings it back. The menu of
  commands does not work in such a thread before you write there.
- If you delete a thread, the task stays. Its next message opens a new thread.
- If Discord refuses to open a thread, for example without the permission, the answer comes in the
  channel.
- Messages in other channels of the server are ignored.

## What is worse than on Telegram

| | Telegram | Discord |
| --- | --- | --- |
| Tables | Shown | Not in Discord's documentation. The model is told to use lists, or to send a picture. |
| Length of one message | 30,000 letters with format | 2,000. Long answers are cut into several messages, and a code block that is cut is closed and opened again. |
| Files from Zosima | 50 MB | 20 MiB |
| Forwarded messages | Show who wrote them | Do not show it. All of them are marked as not written by you. |

## Getting messages

Zosima keeps one connection to Discord open, the **Gateway**. Your messages and commands arrive there
at once. Zosima opens it, so no port is open on `ms02`. Everything that Zosima sends goes through plain
HTTP requests.

- **New library:** `tokio-tungstenite`, for WebSocket connections. Its encryption uses packages that
  Zosima already has.
- Zosima sends the regular sign of life that Discord asks for. When Discord does not answer one, the
  connection counts as dead and is opened again.
- **A new connection always starts fresh.** Discord can also resume an old one, but only for a limited
  time and not after a restart of Zosima. So we need the catch-up below anyway, and one way is enough.
- Waits between attempts grow to two minutes, until a connection lasted ten minutes. Discord allows
  1,000 sign-ins a day. After that it cancels the token of the bot, so a fast loop of failures would
  lock Zosima out.
- When the token is wrong or "Message Content Intent" is off, trying again does not help. The log and
  the status of the service then say what to correct, and Zosima tries only every two minutes.
- The service says "Ready" only when the Gateway is connected, so the guard undoes a new version that
  gets no messages.

## Losing nothing

Telegram keeps messages until Zosima confirms them. Discord does not know what Zosima has read, and
says that an event may never arrive. So Zosima also **catches up**: after each new connection, and
every five minutes.

1. `GET /guilds/{server}/threads/active` lists the open threads with their newest message.
2. `GET /channels/{id}/messages?after=...` gets the newer messages of the channel, and of each thread
   that has any.

How it knows where to start:

- Message numbers grow with time. The number up to which everything is handled is kept in
  `~/.local/state/zosima/discord-messages`, with the handled numbers after it. It must work without
  PostgreSQL. If the file cannot be written, a start begins with new messages, so that nothing runs
  twice.
- Only the catch-up moves this number, and only past messages that are saved. So a message that the
  Gateway skipped, or that came while PostgreSQL was down, is found.
- Each catch-up starts one minute earlier, in case Discord shows a message late. What is already known
  is ignored, as now.

Limits:

- After more than three days without Zosima, a message in a thread that has left the list is missed.
  Messages in the channel are not.
- A command from the menu is not a message, so the catch-up cannot find it. If Zosima does not get it,
  Discord shows you within seconds that it failed, and you send it again.

## Sending messages

- Discord wants a first reply to a command within three seconds. So the plugin confirms each one at
  once, and the answer follows.
- Each message carries a number of its own, Discord's `nonce`. If the reply of Discord is lost, the
  plugin sends again with the same number, and within a few minutes Discord does not show it twice.
- The progress message is silent and is updated in place, as now. Discord's rate limits are
  followed, also when it asks for a longer wait.

## Who may use it

- Only messages from your account number, in this channel and its threads, are accepted. Everything
  else is ignored, also other bots and webhooks.
- The bot is not public, and nobody else is invited.
- As with Telegram, the chat is not end-to-end encrypted, and **whoever has your Discord account
  controls `ms02`**. Turn on two-factor sign-in first. With both platforms on, this is true for both
  accounts.

# Part 3: the work

## What changes in the code

| Part | Change |
| --- | --- |
| `platforms/mod.rs` | New: the interface and the list of platforms |
| `platforms/telegram.rs` | Today's `telegram.rs`, and the parts of `serve.rs` that only Telegram needs |
| `platforms/discord.rs` | New |
| `serve.rs` | Uses only the interface |
| `agent.rs`, `main.rs` | Only names and the advice text: nothing there says "Telegram" any more |
| `history.rs`, `schema.sql` | The new columns, and finding a task by its place |
| `switch.rs` | The guard uses the interface |
| `Cargo.toml` | `tokio-tungstenite` for Discord. `async-trait` and `futures-util` were already there through other packages. |

## The order

1. **Move Telegram behind the interface. Nothing changes for you.** Done on 2027-01-01. The tests in
   `tests/serve.rs` talk to the program from outside, through a fake Telegram, so they must pass without
   changes. That proves the move. Only tests that use the old names inside the code change. Then deploy
   it.
2. **You set up Discord** (below). Done on 2027-01-02.
3. **Small test** with a throwaway script. Done on 2027-01-02: messages and commands from the channel
   and from threads arrive, and you are in a thread by yourself when it opens under your message. Not
   confirmed: notifications on a locked phone, and `／stop` as plain text.
4. **Write the Discord plugin**, with a fake Discord that also loses connections and skips events.
   Done on 2027-01-02, and tried with the real Discord. The interface got four corrections: several
   files in one message, a deleted place, links to tasks, and commands with words.
5. **Turn it on** with `ZOSIMA_PLATFORMS=discord,telegram`. Old tasks go on in Telegram.

Step 1 does not need Discord, so it can start first.

## Setting up Discord

1. Create a server for yourself, with a text channel `zosima`.
2. In the Discord Developer Portal, create an application. Under "Bot", turn off "Public Bot", turn
   on "Message Content Intent", and copy the token.
3. Invite it with the scopes `bot` and `applications.commands`, and these permissions: View Channels,
   Send Messages, Create Public Threads, Send Messages in Threads, Read Message History, Attach Files.
4. Save the token, your account number and the channel number in `~/.config/zosima/` as
   `discord-token`, `discord-user` and `discord-channel`. In Discord, "Developer Mode" adds "Copy ID"
   to the menus.

## Sources

Discord's documentation, read on 2027-01-01:
[messages](https://docs.discord.com/developers/resources/message),
[channels](https://docs.discord.com/developers/resources/channel),
[active threads](https://docs.discord.com/developers/resources/guild#list-active-guild-threads),
[threads](https://docs.discord.com/developers/topics/threads),
[Gateway](https://docs.discord.com/developers/events/gateway),
[commands](https://docs.discord.com/developers/interactions/receiving-and-responding),
[lost events and file sizes](https://docs.discord.com/developers/reference)
