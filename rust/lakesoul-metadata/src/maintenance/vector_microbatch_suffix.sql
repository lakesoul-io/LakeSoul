-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
-- SPDX-License-Identifier: Apache-2.0
-- Parameters: table, partition, current version, epoch, exact head CIDs,
-- canonical local table root, source protocol. This query returns no base list.
with
native_table as materialized (
    select t.*,
        pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_build_object(
            'path',t.table_path,'schema',t.table_schema,'partitions',t.partitions,
            'ipc',pg_catalog.encode(coalesce(t.table_schema_arrow_ipc,''::pg_catalog.bytea),'hex'),
            'hash',coalesce(t.table_schema_arrow_ipc_json_hash,''),
            'properties',(t.properties::pg_catalog.jsonb
                - 'vector_index_available'::pg_catalog.text
                - 'vector_index_epoch'::pg_catalog.text))::pg_catalog.text,'UTF8')) as source_guard
    from public.table_info t
    where t.table_id=$1 and pg_catalog.octet_length(coalesce(t.table_schema_arrow_ipc,''::pg_catalog.bytea))<=32768
),
native_schema as materialized (
    select t.*, pg_catalog.jsonb_build_object(
        'table_schema',t.table_schema,'partition_spec',t.partitions,
        'arrow_ipc',coalesce((select pg_catalog.jsonb_agg(pg_catalog.get_byte(t.table_schema_arrow_ipc,n) order by n)
            from pg_catalog.generate_series(0,pg_catalog.octet_length(t.table_schema_arrow_ipc)-1) n),'[]'::pg_catalog.jsonb),
        'arrow_ipc_json_hash',coalesce(t.table_schema_arrow_ipc_json_hash,'')) as expected_schema
    from native_table t
),
current_partition as materialized (
    select p.* from public.partition_info p
    where p.table_id=$1 and p.partition_desc=$2
    order by p.version desc limit 1
),
current_shape as materialized (
    select p.* from current_partition p
    where p.version=$3 and p.snapshot is not null
        and pg_catalog.array_ndims(p.snapshot)=1 and pg_catalog.array_lower(p.snapshot,1)=1
        and pg_catalog.cardinality(p.snapshot) between 1 and 1024
),
snapshot_slots as materialized (
    select slot.commit_id,slot.ord from current_shape p
    cross join lateral pg_catalog.unnest(p.snapshot) with ordinality slot(commit_id,ord)
),
current_valid as materialized (
    select p.* from current_shape p
    where (select pg_catalog.count(*)=pg_catalog.cardinality(p.snapshot)
        and pg_catalog.count(commit_id)=pg_catalog.count(*)
        and pg_catalog.count(distinct commit_id)=pg_catalog.count(*)
        and pg_catalog.bool_and(commit_id<>'00000000-0000-0000-0000-000000000000'::pg_catalog.uuid)
        from snapshot_slots)
),
raw_heads as materialized (
    select s.index_prefix,s.shard_id,c.commit_id,c.generation,c.version,c.superseded_at,
        p.table_id,p.partition_desc,p.column_name,p.bucket_id,p.source_partition_version,
        p.index_epoch,p.schema_identity,p.codebook_id,p.protocol_version,p.visibility_complete,
        p.cdc_visibility_complete,p.proof,p.table_guard,
        pg_catalog.octet_length(p.proof::pg_catalog.text)::pg_catalog.int8 as proof_bytes,
        case when pg_catalog.jsonb_typeof(p.proof->'metadata_snapshot')='array'
            then pg_catalog.jsonb_array_length(p.proof->'metadata_snapshot') end as base_slots,
        case when pg_catalog.jsonb_typeof(p.proof->'source_files')='array'
            then pg_catalog.jsonb_array_length(p.proof->'source_files') end as base_files
    from pg_catalog.unnest($5::pg_catalog.int8[]) ids(cid)
    join public.index_commit c on c.commit_id=ids.cid
    join public.index_shard s on s.shard_id=c.shard_id and s.kind='vector'
    join public.index_source_snapshot p on p.commit_id=c.commit_id
    where not exists(select 1 from public.index_commit newer where newer.shard_id=s.shard_id
        and (newer.generation,newer.version)>(c.generation,c.version))
        and not exists(select 1 from public.index_drop d where d.kind='vector' and d.index_prefix=s.index_prefix)
),
head_bounds as materialized (
    select 1 from raw_heads
    having pg_catalog.count(*)=pg_catalog.cardinality($5::pg_catalog.int8[])
        and pg_catalog.count(distinct column_name)=1
        and pg_catalog.count(distinct bucket_id)=pg_catalog.count(*)
        and pg_catalog.count(distinct source_partition_version)=1
        and pg_catalog.count(distinct (proof->'metadata_snapshot'))=1
        and pg_catalog.bool_and(coalesce(proof_bytes between 1 and 1048576,false))
        and pg_catalog.sum(proof_bytes)<=4194304
        and pg_catalog.bool_and(coalesce(base_slots between 1 and 1024,false))
        and pg_catalog.bool_and(coalesce(base_files between 0 and 4096,false))
        and pg_catalog.sum(base_files)<=4096
),
heads as materialized (
    select h.* from raw_heads h cross join native_schema t cross join current_valid p
    where exists(select 1 from head_bounds)
        and h.table_id=$1 and h.partition_desc=$2 and h.index_epoch=$4
        and h.protocol_version=$7 and h.protocol_version=3 and h.visibility_complete
        and h.cdc_visibility_complete = (
            case
                when t.properties::pg_catalog.jsonb->'use_cdc' is null then false
                when pg_catalog.jsonb_typeof(t.properties::pg_catalog.jsonb->'use_cdc')='boolean'
                    then (t.properties::pg_catalog.jsonb->>'use_cdc')='true'
                when pg_catalog.jsonb_typeof(t.properties::pg_catalog.jsonb->'use_cdc')='string'
                    then lower(t.properties::pg_catalog.jsonb->>'use_cdc')='true'
                else true
            end
            or btrim(coalesce(t.properties::pg_catalog.jsonb->>'lakesoul_cdc_change_column',''))<>''
        )
        and h.superseded_at is null and h.generation>0 and h.version>0
        and h.table_guard=t.source_guard and h.source_partition_version between 0 and $3-1
        and h.bucket_id between 0 and 15
        and pg_catalog.octet_length(h.column_name) between 1 and 4096
        and h.column_name not in ('.','..') and h.column_name !~ '[/\\[:cntrl:]]'
        and pg_catalog.octet_length(h.schema_identity) between 1 and 4096
        and pg_catalog.octet_length(h.codebook_id) between 1 and 4096
        and pg_catalog.jsonb_typeof(h.proof)='object'
        and h.proof->'protocol_version'=pg_catalog.to_jsonb(h.protocol_version)
        and h.proof->'visibility_complete'='true'::pg_catalog.jsonb
        and h.proof->'cdc_visibility_complete'=pg_catalog.to_jsonb(h.cdc_visibility_complete)
        and h.proof->>'table_id'=h.table_id and h.proof->>'table_path'=$6
        and h.proof->>'partition_desc'=h.partition_desc
        and h.proof->>'column'=h.column_name
        and h.proof->'bucket_id'=pg_catalog.to_jsonb(h.bucket_id)
        and h.proof->'source_partition_version'=pg_catalog.to_jsonb(h.source_partition_version)
        and h.proof->'index_epoch'=pg_catalog.to_jsonb(h.index_epoch)
        and h.proof->>'schema_identity'=h.schema_identity
        and h.proof->>'codebook_id'=h.codebook_id
        and h.proof->'schema'=t.expected_schema
        and ((h.proof->'table_properties')::pg_catalog.jsonb
                - 'vector_index_available'::pg_catalog.text
                - 'vector_index_epoch'::pg_catalog.text)
            =(t.properties::pg_catalog.jsonb
                - 'vector_index_available'::pg_catalog.text
                - 'vector_index_epoch'::pg_catalog.text)
        and h.proof-array['protocol_version','table_id','table_path','partition_desc','column','bucket_id',
            'source_partition_version','index_epoch','schema_identity','codebook_id','visibility_complete',
            'cdc_visibility_complete','schema','table_properties','metadata_snapshot','source_files']='{}'::pg_catalog.jsonb
        and h.base_slots<pg_catalog.cardinality(p.snapshot)
        and h.proof->'metadata_snapshot'=pg_catalog.to_jsonb(p.snapshot[1:h.base_slots])
        and h.index_prefix=$6||'/_vector_index/'||h.column_name||'/'||
            case when $2='-5' then '-5' else pg_catalog.replace($2,',','/') end||'/'||h.bucket_id::pg_catalog.text
),
heads_valid as materialized (
    select pg_catalog.min(base_slots) as base_slots,
        pg_catalog.min(source_partition_version) as source_version from heads
    having pg_catalog.count(*)=pg_catalog.cardinality($5::pg_catalog.int8[])
        and not exists(select 1 from public.index_shard s
            join lateral(select c.commit_id from public.index_commit c where c.shard_id=s.shard_id
                order by c.generation desc,c.version desc limit 1) c on true
            where s.kind='vector' and pg_catalog.starts_with(s.index_prefix,
                $6||'/_vector_index/'||(select pg_catalog.min(column_name) from heads)||'/'||
                case when $2='-5' then '-5' else pg_catalog.replace($2,',','/') end||'/')
                and not exists(select 1 from public.index_drop d where d.kind='vector' and d.index_prefix=s.index_prefix)
                and c.commit_id<>all($5::pg_catalog.int8[]))
),
history_valid as materialized (
    select 1 from heads_valid h
    where $3::pg_catalog.int8-h.source_version::pg_catalog.int8 between 1 and 32
        and (select pg_catalog.count(*)=$3::pg_catalog.int8-h.source_version::pg_catalog.int8
            and pg_catalog.bool_and(coalesce(p.commit_op in('AppendCommit','MergeCommit'),false))
            from public.partition_info p where p.table_id=$1 and p.partition_desc=$2
                and p.version>h.source_version and p.version<=$3)
),
resolved_commits as materialized (
    select slot.ord,d.commit_id,d.file_ops,d.commit_op,d.committed,
        pg_catalog.cardinality(d.file_ops) as op_count
    from snapshot_slots slot
    left join public.data_commit_info d on d.table_id=$1 and d.partition_desc=$2 and d.commit_id=slot.commit_id
    where exists(select 1 from history_valid)
),
commit_bounds as materialized (
    select 1 from resolved_commits
    having pg_catalog.count(*)=(select pg_catalog.cardinality(snapshot) from current_valid)
        and pg_catalog.bool_and(coalesce(committed,false))
        and pg_catalog.bool_and(commit_id is not null and file_ops is not null)
        and pg_catalog.bool_and(coalesce(op_count between 0 and 4096,false))
        and pg_catalog.sum(op_count)<=4096
        and pg_catalog.bool_and(op_count=0 or(pg_catalog.array_ndims(file_ops)=1 and pg_catalog.array_lower(file_ops,1)=1))
        and pg_catalog.bool_and(coalesce(commit_op in('AppendCommit','MergeCommit','CompactionCommit','UpdateCommit','DeleteCommit'),false))
        and pg_catalog.bool_and(ord<=(select base_slots from heads_valid) or coalesce(commit_op in('AppendCommit','MergeCommit'),false))
),
raw_ops as materialized (
    select c.ord as snapshot_ord,f.file_ord,f.path as raw_path,f.file_op,f.size,f.file_exist_cols,
        c.ord*4097+f.file_ord as position,
        c.ord<=(select base_slots from heads_valid) as is_base
    from resolved_commits c
    cross join lateral pg_catalog.unnest(c.file_ops) with ordinality
        f(path,file_op,size,file_exist_cols,file_ord)
    where exists(select 1 from commit_bounds)
),
descriptor_bounds as materialized (
    select 1 from raw_ops
    having exists(select 1 from commit_bounds)
        and coalesce(pg_catalog.bool_and(raw_path is not null
            and pg_catalog.octet_length(raw_path) between 1 and 4096
            and file_exist_cols is not null and pg_catalog.octet_length(file_exist_cols)<=16384),false)
        and pg_catalog.sum(pg_catalog.octet_length(raw_path)+pg_catalog.octet_length(file_exist_cols))<=4194304
),
canonical_ops as materialized (
    select op.*,
        case when pg_catalog.starts_with(raw_path,'file:/') and
            not(pg_catalog.starts_with(raw_path,'file://') and not pg_catalog.starts_with(raw_path,'file:///'))
                then '/'||pg_catalog.ltrim(pg_catalog.substr(raw_path,6),'/')
            when pg_catalog.starts_with(raw_path,'/') then raw_path end as path
    from raw_ops op where exists(select 1 from descriptor_bounds)
),
normalized_ops as materialized (
    select op.*,
        (pg_catalog.regexp_match(pg_catalog.regexp_replace(op.path,'^.*/',''),
            '^part-[^./]+_([0-9]{1,10})(?:\.[^./]+(?:\.[^./]+)*)?$'))[1]::pg_catalog.int8 as bucket
    from canonical_ops op
),
ops_valid as materialized (
    select 1 from normalized_ops
    having exists(select 1 from commit_bounds)
        and coalesce(pg_catalog.bool_and(coalesce(
            raw_path is not null and pg_catalog.octet_length(raw_path) between 1 and 4096
            and path is not null and pg_catalog.starts_with(path,$6||'/')
            and path !~ '(^|/)\.{1,2}(/|$)|//|/$|[\\%?#[:cntrl:]]'
            and file_op in('add','del') and size is not null
            and file_exist_cols is not null and pg_catalog.octet_length(file_exist_cols)<=16384
            and bucket between 0 and 15
            and exists(select 1 from heads h where h.bucket_id=bucket)
            and(is_base or(file_op='add' and size>0)),false)),false)
        and pg_catalog.sum(pg_catalog.octet_length(path)+pg_catalog.octet_length(file_exist_cols))<=4194304
        and not exists(select 1 from normalized_ops group by path having pg_catalog.count(distinct raw_path)>1)
),
base_replay as materialized (
    select op.*,pg_catalog.max(case when file_op='del' then position end)
        over(partition by raw_path) as last_del
    from normalized_ops op where is_base and exists(select 1 from ops_valid)
),
base_active as materialized (
    -- Match Native replay exactly: later raw del suppresses earlier raw add;
    -- do not silently deduplicate surviving add entries.
    select * from base_replay where file_op='add' and(last_del is null or position>last_del)
),
base_valid as materialized (
    select 1 where exists(select 1 from ops_valid)
        and not exists(select 1 from base_active group by path having pg_catalog.count(*)>1)
        and not exists(select 1 from heads h where
            coalesce((select pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                    'path',a.path,'logical_file_order',a.file_order) order by a.file_order)
                from(select path,pg_catalog.row_number() over(order by position)-1 as file_order
                    from base_active a where a.bucket=h.bucket_id) a),'[]'::pg_catalog.jsonb)
            is distinct from h.proof->'source_files')
),
tail as materialized (
    select path,size,file_exist_cols,position from normalized_ops
    where not is_base and exists(select 1 from base_valid)
),
tail_valid as materialized (
    select 1 from tail
    having exists(select 1 from base_valid) and pg_catalog.count(*)<=32
        and pg_catalog.count(distinct path)=pg_catalog.count(*)
        and not exists(select 1 from tail t join normalized_ops b on b.is_base and b.path=t.path)
),
payload as materialized (
    select coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
        'path',path,'size',size,'file_exist_cols',file_exist_cols) order by position),'[]'::pg_catalog.jsonb) as files
    from tail where exists(select 1 from tail_valid)
)
select files from payload
where exists(select 1 from tail_valid) and pg_catalog.octet_length(files::pg_catalog.text)<=131072
