---
name: lakesoul-subscription
description: Create and manage LakeSoul subscriptions from PostgreSQL or MySQL into LakeSoul CDC tables, and inspect snapshot progress and replication lag.
---

# LakeSoul subscriptions

Subscriptions are created from the LakeSoul pgwire endpoint and write changes
into LakeSoul CDC tables. A target table belongs to one subscription.

## Check status

- `lakesoul_list_subscriptions` calls `lakesoul_subscriptions()` and returns
  state, snapshot progress, positions, `lag_bytes`, `lag_seconds`,
  `metrics_updated_at` and `last_error`. `source_url` is already redacted.
- `lakesoul_describe_subscription` also calls
  `lakesoul_subscription_tables()` for per-table progress and lag.
- `state` values include `starting`, `snapshotting`, `streaming`, `stopped`,
  `disabled` and `error`. `snapshot_state` is `pending`, `copying`, `done` or
  `failed`.
- `lag_bytes` and `lag_seconds` are null unless the subscription is
  `streaming`; `lag_bytes` is an approximate backlog indicator and can include
  source traffic outside the subscription. Snapshot percentages are estimates
  and the target stays empty until the snapshot commits.

## Create a subscription

Requires `admin`. Before calling, check the source prerequisites with the user:

- PostgreSQL: primary server, `wal_level=logical`, a publication publishing
  `insert, update, delete`, `REPLICA IDENTITY FULL`, a source table in
  `public` with a matching primary key, and a user with `REPLICATION` and
  `SELECT`.
- MySQL 8.0/8.4: `binlog_format=ROW`, `binlog_row_image=FULL`,
  `binlog_row_metadata=FULL`, a source user with `SELECT`, replication
  privileges and `REPLICATION CLIENT`, and a unique `server_id` supplied in
  `options`.

Call `lakesoul_create_subscription` with:

- `name`, `source_kind` (`postgres` or `mysql`), `connection` (connection
  string), `tables` (list of `{source, target}` mappings), `publication`
  (PostgreSQL only), and optional `options` such as `snapshot`, `auto_create`,
  `schema_evolution`, `commit_rows`, or MySQL `server_id`.

`connection` and other credentials are sensitive. Pass them to the tool but do
not repeat them in the conversation or in summaries; the tool redacts them in
previews and errors. LakeSoul stores the connection definition in its metadata
database.

The first call returns `confirmation_required` with a preview and
`confirmation_token`. Show the preview (including target mappings and options),
get explicit user approval, then repeat the exact call with `confirm_token`.
After creation, use `lakesoul_describe_subscription` to follow snapshot
progress.

## Lifecycle

- `lakesoul_enable_subscription`: starts or resumes from the persisted
  watermark; requires confirmation.
- `lakesoul_disable_subscription`: stops the subscriber but keeps the source
  replication slot. Warn the user that a long pause can retain WAL on the
  source. Requires confirmation.
- `lakesoul_drop_subscription`: drops the subscription and source slot. It does
  not drop a target table that was created automatically. Requires
  confirmation.

All lifecycle mutations require the `admin` role.
