-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- Serialize commit staging with DROP through the foreign key check, which
-- does not require the writer to pass the parent row's RLS UPDATE policy.
-- The Rust cascade DROP deletes commit rows before the table row, while the
-- Spark and Flink DROP paths delete table_info first, so the key cascades.
-- Install the constraint before removing orphans left by earlier versions.
do $$
begin
    if not exists (
        select 1 from pg_constraint
        where conrelid = 'data_commit_info'::regclass
          and conname = 'data_commit_info_table_id_fkey'
    ) then
        alter table data_commit_info
            add constraint data_commit_info_table_id_fkey
            foreign key (table_id) references table_info (table_id)
            on delete cascade not valid;
    end if;
end
$$;

delete from data_commit_info d
where not exists (select 1 from table_info t where t.table_id = d.table_id);

alter table data_commit_info validate constraint data_commit_info_table_id_fkey;
