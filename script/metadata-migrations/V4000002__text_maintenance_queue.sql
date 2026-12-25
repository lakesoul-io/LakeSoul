-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- Per-column text maintenance queue.
--
-- public.maintenance_queue keeps the V4000001 schema for rolling compatibility:
-- existing vector workers insert, claim and coalesce rows with the original
-- (table_id, partition_desc) key. Per-column text maintenance work lives in a
-- separate internal queue keyed by (table_id, partition_desc, target), where
-- target is `text:<column>`. Text queue claims reuse the existing
-- maintenance_queue_lease_token_seq fence; no new sequence is created.
--
-- Every statement is idempotent so the migration also runs after meta_init.sql
-- on a fresh database.
create table if not exists text_maintenance_queue
(
    table_id                 text        not null references table_info (table_id) on delete cascade,
    partition_desc           text        not null,
    target                   text        not null,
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
    primary key (table_id, partition_desc, target),
    constraint text_maintenance_queue_target_check
        check (target like 'text:%' and length(target) > 5),
    constraint text_maintenance_queue_state_check
        check (state in ('idle', 'pending', 'running', 'backoff')),
    constraint text_maintenance_queue_action_mask_check
        check (requested_actions between 0 and 31),
    constraint text_maintenance_queue_version_order_check
        check (
            desired_source_version >= -1
            and completed_source_version >= -1
            and desired_source_version >= completed_source_version
        ),
    constraint text_maintenance_queue_epoch_order_check
        check (
            desired_index_epoch >= -1
            and completed_index_epoch >= -1
            and desired_index_epoch >= completed_index_epoch
        ),
    constraint text_maintenance_queue_attempts_check
        check (attempts >= 0),
    constraint text_maintenance_queue_lease_token_check
        check (lease_token >= 0),
    constraint text_maintenance_queue_progress_object_check
        check (
            jsonb_typeof(progress) = 'object'
            and coalesce(jsonb_typeof(progress -> 'targets') = 'object', false)
        ),
    constraint text_maintenance_queue_lease_state_check
        check (
            (state = 'running' and lease_owner is not null and lease_until is not null)
            or
            (state <> 'running' and lease_owner is null and lease_until is null)
        ),
    constraint text_maintenance_queue_idle_fulfilled_check
        check (
            state <> 'idle'
            or (
                requested_actions = 0
                and desired_source_version <= completed_source_version
                and desired_index_epoch <= completed_index_epoch
            )
        )
);

create index if not exists text_maintenance_queue_ready_index
    on text_maintenance_queue (priority desc, next_run_at, table_id, partition_desc, target)
    where state in ('pending', 'backoff');

create index if not exists text_maintenance_queue_expired_lease_index
    on text_maintenance_queue (lease_until, priority desc, table_id, partition_desc, target)
    where state = 'running';

comment on table text_maintenance_queue is
    'Durable per-column text maintenance work, isolated from the vector maintenance_queue for rolling compatibility';
comment on column text_maintenance_queue.target is
    'Internal text queue isolation key: ''text:<column>''; one row per table partition and text column, isolated from the vector maintenance_queue for rolling compatibility';
comment on column text_maintenance_queue.progress is
    'Opaque per-target JSON receipts; action semantics belong to the executor';
comment on column text_maintenance_queue.requested_actions is
    'Action bitmask: 0b00001 DATA_COMPACT, 0b00010 INDEX_CATCHUP, 0b00100 CONSOLIDATE, 0b01000 RETRAIN, 0b10000 TEXT_CATCHUP';
comment on column text_maintenance_queue.desired_source_version is
    'Monotonic within one partition lifetime; fenced drop/restore resets the queue row';
comment on column text_maintenance_queue.lease_token is
    'Fence allocated from the shared maintenance_queue_lease_token_seq; never reset with queue rows';
