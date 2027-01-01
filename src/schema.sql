-- The history. Runs at the first start after a change here, so each statement must
-- be safe to repeat.

create table if not exists tasks (
    id bigint generated always as identity primary key,
    title text not null,
    folder text not null,
    model text not null,
    state text not null default 'running' check (state in ('running', 'waiting', 'finished')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

-- One row for each message, model reply, tool call and tool result. A row of kind
-- 'context' replaces everything before it in the conversation.
create table if not exists steps (
    id bigint generated always as identity primary key,
    task_id bigint not null references tasks,
    kind text not null,
    -- For people and searches. "item" is what the model gets.
    text text not null,
    item jsonb not null,
    created_at timestamptz not null default now()
);

-- Added later. A helper has a parent, the task that started it.
alter table tasks add column if not exists parent bigint references tasks;
alter table tasks add column if not exists sandbox boolean not null default false;
alter table tasks add column if not exists notes text;
create index if not exists tasks_parent on tasks (parent) where parent is not null;

-- Added later. The model that made this item, empty for others and older rows.
alter table steps add column if not exists model text not null default '';

create index if not exists steps_task on steps (task_id, id);
create index if not exists steps_task_context on steps (task_id, id) where kind = 'context';

-- One row for each model reply.
create table if not exists usage (
    id bigint generated always as identity primary key,
    task_id bigint not null references tasks,
    input_tokens bigint not null,
    cached_tokens bigint not null, -- Part of input_tokens.
    output_tokens bigint not null,
    created_at timestamptz not null default now()
);

-- Added later. Empty in rows from before, and in rows of an older version.
alter table usage add column if not exists model text not null default '';
create index if not exists usage_task on usage (task_id);
create index if not exists usage_created on usage (created_at);

-- The chat with the user. A message to the user waits here until the
-- service sends it, and a message from the user until the model gets it.
create table if not exists messages (
    id bigint generated always as identity primary key,
    task_id bigint references tasks, -- Missing for "/new", "/model" and messages of no task.
    from_user boolean not null,
    text text not null,
    file text, -- The path of a file to send.
    telegram_id bigint,
    done boolean not null default false,
    error text, -- Why it cannot be sent.
    created_at timestamptz not null default now()
);

create index if not exists messages_task on messages (task_id, id);
create index if not exists messages_unsent on messages (id) where not from_user and not done;
create index if not exists messages_telegram on messages (telegram_id) where telegram_id is not null;

-- Added later. A wake-up is a message from Zosima to itself, with from_user, and
-- the time when it becomes a task. Until then it has no task.
alter table messages add column if not exists due_at timestamptz;
create index if not exists messages_due on messages (due_at) where task_id is null;

-- Added later. True for delivered final answers, false for status/error/send notices,
-- null for rows written by older versions (treated as answers for compatibility).
alter table messages add column if not exists is_answer boolean;

-- Added later. Where a task is: the platform, such as 'telegram', and what that
-- platform calls the place. Work that Zosima starts gets a platform when it runs. The
-- place is empty until the task first writes to the user.
alter table tasks add column if not exists platform text;
alter table tasks add column if not exists place text;
-- Added later. The platform of a message, and its number there.
alter table messages add column if not exists platform text;
alter table messages add column if not exists platform_id text;
create index if not exists messages_platform on messages (platform, platform_id)
    where platform_id is not null;

-- Older versions know only telegram_id. This keeps both in step, so that going back
-- to one of them, and forward again, loses nothing.
create or replace function messages_telegram() returns trigger language plpgsql as $$
begin
    if new.platform = 'telegram' and new.platform_id is not null then
        new.telegram_id := new.platform_id::bigint;
    elsif new.telegram_id is not null and new.platform_id is null then
        new.platform := 'telegram';
        new.platform_id := new.telegram_id::text;
    end if;
    return new;
end $$;
create or replace trigger messages_telegram before insert or update on messages
    for each row execute function messages_telegram();

-- Rows from before.
update messages set platform = 'telegram', platform_id = telegram_id::text
    where telegram_id is not null and platform_id is null;
update tasks t set platform = 'telegram', place = '' where platform is null and exists (
    select 1 from messages m where m.task_id = t.id and m.platform = 'telegram');
