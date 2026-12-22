-- The history. Runs at every start, so each statement must be safe to repeat.

create table if not exists tasks (
    id bigint generated always as identity primary key,
    title text not null,
    folder text not null,
    model text not null,
    state text not null default 'running' check (state in ('running', 'waiting', 'finished')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

-- One row for each message, model reply, tool call and tool result.
create table if not exists steps (
    id bigint generated always as identity primary key,
    task_id bigint not null references tasks,
    kind text not null,
    -- For people and searches. "item" is what the model gets.
    text text not null,
    item jsonb not null,
    created_at timestamptz not null default now()
);

create index if not exists steps_task on steps (task_id, id);

-- One row for each model reply.
create table if not exists usage (
    id bigint generated always as identity primary key,
    task_id bigint not null references tasks,
    input_tokens bigint not null,
    cached_tokens bigint not null, -- Part of input_tokens.
    output_tokens bigint not null,
    created_at timestamptz not null default now()
);
