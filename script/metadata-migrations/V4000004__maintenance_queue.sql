-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- Durable coalesced maintenance work per table partition. The executor owns
-- action semantics; this table only fences claims and preserves opaque progress.
-- Keep this sequence independent of individual queue rows and never reset it:
-- deleted/recreated partitions must not reuse an earlier worker's fence token.
create sequence if not exists maintenance_queue_lease_token_seq
    as bigint start with 1 increment by 1 no cycle;

create table if not exists maintenance_queue
(
    table_id                 text        not null references table_info (table_id) on delete cascade,
    partition_desc           text        not null,
    desired_source_version   integer     not null default -1,
    completed_source_version integer     not null default -1,
    desired_index_epoch      bigint      not null default -1,
    completed_index_epoch    bigint      not null default -1,
    requested_actions        integer     not null default 0,
    state                    text        not null default 'idle',
    priority                 integer     not null default 0,
    lease_owner              text,
    lease_token              bigint      not null default 0,
    lease_until              timestamptz,
    attempts                 integer     not null default 0,
    next_run_at              timestamptz not null default clock_timestamp(),
    last_error               text,
    progress                 jsonb       not null default '{"targets": {}}'::jsonb,
    created_at               timestamptz not null default clock_timestamp(),
    updated_at               timestamptz not null default clock_timestamp(),
    primary key (table_id, partition_desc),
    constraint maintenance_queue_state_check
        check (state in ('idle', 'pending', 'running', 'backoff')),
    constraint maintenance_queue_action_mask_check
        check (requested_actions between 0 and 15),
    constraint maintenance_queue_version_order_check
        check (
            desired_source_version >= -1
            and completed_source_version >= -1
            and desired_source_version >= completed_source_version
        ),
    constraint maintenance_queue_epoch_order_check
        check (
            desired_index_epoch >= -1
            and completed_index_epoch >= -1
            and desired_index_epoch >= completed_index_epoch
        ),
    constraint maintenance_queue_attempts_check
        check (attempts >= 0),
    constraint maintenance_queue_lease_token_check
        check (lease_token >= 0),
    constraint maintenance_queue_progress_object_check
        check (
            jsonb_typeof(progress) = 'object'
            and coalesce(jsonb_typeof(progress -> 'targets') = 'object', false)
        ),
    constraint maintenance_queue_lease_state_check
        check (
            (state = 'running' and lease_owner is not null and lease_until is not null)
            or
            (state <> 'running' and lease_owner is null and lease_until is null)
        ),
    constraint maintenance_queue_idle_fulfilled_check
        check (
            state <> 'idle'
            or (
                requested_actions = 0
                and desired_source_version <= completed_source_version
                and desired_index_epoch <= completed_index_epoch
            )
        )
);

create index if not exists maintenance_queue_ready_index
    on maintenance_queue (priority desc, next_run_at, table_id, partition_desc)
    where state in ('pending', 'backoff');

create index if not exists maintenance_queue_expired_lease_index
    on maintenance_queue (lease_until, priority desc, table_id, partition_desc)
    where state = 'running';

comment on table maintenance_queue is
    'Durable coalesced maintenance requests and fenced worker lease state';
comment on column maintenance_queue.progress is
    'Opaque per-target JSON receipts; action semantics belong to the executor';
comment on sequence maintenance_queue_lease_token_seq is
    'Global noncycling claim fence; never restart when queue rows are deleted or recreated';
comment on column maintenance_queue.desired_source_version is
    'Monotonic within one partition lifetime; fenced drop/restore resets the queue row';
