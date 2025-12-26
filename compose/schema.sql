CREATE SCHEMA IF NOT EXISTS pgml;
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS ltree;

create table if not exists public.cdc_context_data
(
    uuid         bigint not null
        primary key,
    created_by   varchar(255),
    created_time timestamp(6),
    modified_by  varchar(255),
    updated_time timestamp(6),
    byte_data    oid,
    context_type smallint
        constraint cdc_context_data_context_type_check
            check ((context_type >= 0) AND (context_type <= 7)),
    mime_type    varchar(255)
);

alter table public.cdc_context_data
    owner to postgres;

create table if not exists public.code_branch_ref
(
    branch varchar(255) not null,
    url    varchar(255) not null,
    primary key (branch, url)
);

alter table public.code_branch_ref
    owner to postgres;

create table if not exists public.code_repo
(
    uuid         bigint not null
        primary key,
    created_by   varchar(255),
    created_time timestamp(6),
    modified_by  varchar(255),
    updated_time timestamp(6),
    url          varchar(255)
        constraint uk_ew7goyrf3f3t6icjsyltlt6lu
            unique
);

alter table public.code_repo
    owner to postgres;

create table if not exists public.code_repo_ref
(
    uuid         bigint not null
        primary key,
    created_by   varchar(255),
    created_time timestamp(6),
    modified_by  varchar(255),
    updated_time timestamp(6),
    remote_url   varchar(255),
    url          varchar(255)
        constraint uk_tnlxke18v6rft4dmwna2oqr0m
            unique
);

alter table public.code_repo_ref
    owner to postgres;

create table if not exists public.code_repo_ref_branches
(
    code_repo_ref_uuid bigint       not null
        constraint fkc0u5mdwf6darrqdj0eol29xsk
            references public.code_repo_ref,
    branches_branch    varchar(255) not null,
    branches_url       varchar(255) not null,
    constraint uk_lkr0vine79i2pa91k7tatv9b1
        unique (branches_branch, branches_url),
    constraint fkbu9t0qb8ut9t31gp8odxdnfb0
        foreign key (branches_branch, branches_url) references public.code_branch_ref
);

alter table public.code_repo_ref_branches
    owner to postgres;

create table if not exists public.commit_diff
(
    child_hash     varchar(255) not null,
    parent_hash    varchar(255) not null,
    created_by     varchar(255),
    created_time   timestamp(6),
    modified_by    varchar(255),
    updated_time   timestamp(6),
    embedded_hash  text,
    embedding      vector(768),
    embedding_hash text,
    level          integer,
    num_tokens     integer,
    primary key (child_hash, parent_hash)
);

alter table public.commit_diff
    owner to postgres;

create table if not exists public.commit
(
    hash_id                   varchar(255) not null
        primary key,
    created_by                varchar(255),
    created_time              timestamp(6),
    modified_by               varchar(255),
    updated_time              timestamp(6),
    commit_message            varchar(19999),
    level                     integer,
    num_tokens                integer,
    validation_hash           varchar(255),
    child_hash_id             varchar(255)
        constraint uk_od2ihxn6c8cq36qfiuhvm6rk
            unique
        constraint fkg0j3pa3lqxgr02vm5mow0cqm6
            references public.commit,
    self_to_child_child_hash  varchar(255),
    self_to_child_parent_hash varchar(255),
    constraint uk_7m7rebi1vquh7nsu04vvlo3ax
        unique (self_to_child_child_hash, self_to_child_parent_hash),
    constraint fkkvcnqi2shy9o6yk8wpeedga1r
        foreign key (self_to_child_child_hash, self_to_child_parent_hash) references public.commit_diff
);

alter table public.commit
    owner to postgres;

create table if not exists public.code_branch
(
    uuid           bigint not null
        primary key,
    created_by     varchar(255),
    created_time   timestamp(6),
    modified_by    varchar(255),
    updated_time   timestamp(6),
    branch_name    varchar(255),
    code_repo_uuid bigint
        constraint fknyo226mrpqf5txwovmm64hyj4
            references public.code_repo,
    head_hash_id   varchar(255)
        constraint uk_926in93soy7y1u0hlqgmfbb5s
            unique
        constraint fkj9afjr4vokxkdvvgoyortt1s8
            references public.commit
);

alter table public.code_branch
    owner to postgres;

create table if not exists public.commit_commit_code_branch_refs
(
    commit_hash_id                 varchar(255) not null
        constraint fkojjrmx92s1ld3mch42854eyjg
            references public.commit,
    commit_code_branch_refs_branch varchar(255) not null,
    commit_code_branch_refs_url    varchar(255) not null,
    primary key (commit_hash_id, commit_code_branch_refs_branch, commit_code_branch_refs_url),
    constraint fk2ond95dxbrtflfkyksrit7k0a
        foreign key (commit_code_branch_refs_branch, commit_code_branch_refs_url) references public.code_branch_ref
);

alter table public.commit_commit_code_branch_refs
    owner to postgres;

create table if not exists public.commit_diff_commit_diff_code_branch_refs
(
    commit_diff_child_hash              varchar(255) not null,
    commit_diff_parent_hash             varchar(255) not null,
    commit_diff_code_branch_refs_branch varchar(255) not null,
    commit_diff_code_branch_refs_url    varchar(255) not null,
    primary key (commit_diff_child_hash, commit_diff_parent_hash, commit_diff_code_branch_refs_branch,
                 commit_diff_code_branch_refs_url),
    constraint fk7hcg8j06n6candnt2xjk2kjpn
        foreign key (commit_diff_code_branch_refs_branch, commit_diff_code_branch_refs_url) references public.code_branch_ref,
    constraint fko9n4sfjip9vde0afo8ef26c4n
        foreign key (commit_diff_child_hash, commit_diff_parent_hash) references public.commit_diff
);

alter table public.commit_diff_commit_diff_code_branch_refs
    owner to postgres;

create table if not exists public.commit_diff_cluster
(
    uuid           bigint not null
        primary key,
    created_by     varchar(255),
    created_time   timestamp(6),
    modified_by    varchar(255),
    updated_time   timestamp(6),
    advantage      real,
    embedded_hash  text,
    embedding      vector(768),
    embedding_hash text,
    priority       integer
);

alter table public.commit_diff_cluster
    owner to postgres;

create table if not exists public.commit_diff_partials
(
    commit_diff_child_hash  varchar(255) not null,
    commit_diff_parent_hash varchar(255) not null,
    partials_uuid           bigint       not null
        constraint fkcddg8lame5nbjqyamkxte8gdw
            references public.commit_diff_cluster,
    constraint fkrqpthln7acltvqfmdmbmyium2
        foreign key (commit_diff_child_hash, commit_diff_parent_hash) references public.commit_diff
);

alter table public.commit_diff_partials
    owner to postgres;

create table if not exists public.commit_diff_cluster_commit_diffs
(
    commit_diff_cluster_uuid bigint       not null
        constraint fkcswfl1eh15y5a142x4uy2gkb2
            references public.commit_diff_cluster,
    commit_diffs_child_hash  varchar(255) not null,
    commit_diffs_parent_hash varchar(255) not null,
    constraint fk3d84pgv86xeuvq5906prvvk7t
        foreign key (commit_diffs_child_hash, commit_diffs_parent_hash) references public.commit_diff
);

alter table public.commit_diff_cluster_commit_diffs
    owner to postgres;

create table if not exists public.commit_diff_item
(
    child_hash              varchar(255) not null,
    embedding_hash          varchar(255) not null,
    parent_hash             varchar(255) not null,
    created_by              varchar(255),
    created_time            timestamp(6),
    modified_by             varchar(255),
    updated_time            timestamp(6),
    content                 jsonb,
    diff_type               varchar(255)
        constraint commit_diff_item_diff_type_check
            check ((diff_type)::text = ANY
                   ((ARRAY ['ADD'::character varying, 'MODIFY'::character varying, 'DELETE'::character varying, 'RENAME'::character varying, 'COPY'::character varying])::text[])),
    embedding               vector(768),
    item_embedded_hash      text,
    item_embedding_hash     text,
    new_file_mode           integer,
    new_path                varchar(255),
    old_file_mode           integer,
    old_path                varchar(255),
    commit_diff_child_hash  varchar(255),
    commit_diff_parent_hash varchar(255),
    primary key (child_hash, embedding_hash, parent_hash),
    constraint fke858dhjqwd5mgfd8jb6hxkigt
        foreign key (commit_diff_child_hash, commit_diff_parent_hash) references public.commit_diff
);

alter table public.commit_diff_item
    owner to postgres;

create table if not exists public.git_diff_embeddings
(
    uuid                bigint not null
        primary key,
    created_by          varchar(255),
    created_time        timestamp(6),
    modified_by         varchar(255),
    updated_time        timestamp(6),
    diff                jsonb,
    embedded_hash_item  varchar(255),
    embedding           vector(768),
    embedding_hash_item varchar(255),
    paths               varchar(255)
);

alter table public.git_diff_embeddings
    owner to postgres;

create table if not exists public.commit_diff_item_parsed
(
    commit_diff_item_child_hash     varchar(255) not null,
    commit_diff_item_embedding_hash varchar(255) not null,
    commit_diff_item_parent_hash    varchar(255) not null,
    parsed_uuid                     bigint       not null
        constraint fkr8pa2rujdonl9f2nghxnejft3
            references public.git_diff_embeddings,
    constraint fkgj8u0nl24ohu9lf2ew3drstv7
        foreign key (commit_diff_item_child_hash, commit_diff_item_embedding_hash,
                     commit_diff_item_parent_hash) references public.commit_diff_item
);

alter table public.commit_diff_item_parsed
    owner to postgres;

create table if not exists public.project_repository
(
    project_id     varchar(255) not null
        primary key,
    created_by     varchar(255),
    created_time   timestamp(6),
    modified_by    varchar(255),
    updated_time   timestamp(6),
    remote_url     varchar(255),
    base_repo_uuid bigint
        constraint uk_r67giatlv471rnamb6dn1w0wx
            unique
        constraint fkhod4970x94e7xpk7yv7kne1ic
            references public.code_repo_ref
);

alter table public.project_repository
    owner to postgres;

create table if not exists public.commit_diff_context
(
    uuid                          bigint not null
        primary key,
    created_by                    varchar(255),
    created_time                  timestamp(6),
    modified_by                   varchar(255),
    updated_time                  timestamp(6),
    session_key                   varchar(255)
        constraint uk_6x5lm9e04iynpea8yxuxs1jhb
            unique,
    project_repository_project_id varchar(255)
        constraint uk_o73qfuk9nfft23dcr39aid0ul
            unique
        constraint fkepdn3yql7b6q5hd9jayqvwwo0
            references public.project_repository
);

alter table public.commit_diff_context
    owner to postgres;

create table if not exists public.cdc_chat_trace
(
    uuid                     bigint not null
        primary key,
    created_by               varchar(255),
    created_time             timestamp(6),
    modified_by              varchar(255),
    updated_time             timestamp(6),
    add_context_response     jsonb,
    chat                     jsonb,
    code_response            jsonb,
    session_id               varchar(255),
    commit_diff_context_uuid bigint
        constraint fkllp92u4lvnna3ui89ghcx6iek
            references public.commit_diff_context
);

alter table public.cdc_chat_trace
    owner to postgres;

create table if not exists public.cdc_chat_trace_context_data
(
    cdc_chat_trace_uuid bigint not null
        constraint fkthbxwxwk062rfe3lu9ey2v1q6
            references public.cdc_chat_trace,
    context_data_uuid   bigint not null
        constraint uk_ld86wrou55a20fhc6yfbngmhb
            unique
        constraint fkpubds1f74g68hpmgnsaysp2f6
            references public.cdc_context_data
);

alter table public.cdc_chat_trace_context_data
    owner to postgres;

create table if not exists public.indexed_code_repo
(
    url                           varchar(255) not null
        primary key,
    created_by                    varchar(255),
    created_time                  timestamp(6),
    modified_by                   varchar(255),
    updated_time                  timestamp(6),
    build_files                   jsonb,
    classifier                    smallint
        constraint indexed_code_repo_classifier_check
            check ((classifier >= 0) AND (classifier <= 1)),
    is_indexing                   jsonb,
    normed_id                     varchar(255),
    project_id                    varchar(255),
    remote_url                    varchar(255),
    url_path                      ltree,
    project_repository_project_id varchar(255)
        constraint uk_6868hdvvkd7nne9el2o49ryhq
            unique
        constraint fknlqrwopb29lu2mqhe966oejv
            references public.project_repository
);

alter table public.indexed_code_repo
    owner to postgres;

create table if not exists public.code_index
(
    code_index_id             varchar(255) not null
        primary key,
    created_by                varchar(255),
    created_time              timestamp(6),
    modified_by               varchar(255),
    updated_time              timestamp(6),
    ast_hash                  varchar(255),
    classifier                smallint
        constraint code_index_classifier_check
            check ((classifier >= 0) AND (classifier <= 1)),
    de_normalized_file_path   varchar(255),
    did_resolve_lazy_refs     boolean,
    did_time_out_on_lazy_refs boolean,
    embedding                 vector(768),
    file_path                 ltree,
    root                      jsonb,
    set_ast_hash              varchar(255),
    code_repo_url             varchar(255)
        constraint fkvrst7f5mgo8uxighxb709kf9
            references public.indexed_code_repo
);

alter table public.code_index
    owner to postgres;

create index denormalized_file_path_idx
    on public.code_index (de_normalized_file_path);

create index code_classifier_idx
    on public.code_index (classifier);

create index ast_hash_idx
    on public.code_index (ast_hash);

create table if not exists public.project_repository_connecting_repos
(
    project_repository_project_id varchar(255) not null
        constraint fk3ed8xhrsygse4w1etvwcu4n6s
            references public.project_repository,
    connecting_repos_uuid         bigint       not null
        constraint uk_rly361piy9nfflc2g4oqdyoiy
            unique
        constraint fk1ltd2nxd9apqnwtqebhrubtjc
            references public.code_repo_ref
);

alter table public.project_repository_connecting_repos
    owner to postgres;

create table if not exists public.project_repository_libs
(
    project_repository_project_id varchar(255) not null
        constraint fkfyl38m31k7dorufsjlfsjfi6o
            references public.project_repository,
    libs_url                      varchar(255) not null
        constraint uk_ixvid8ta60vebq94i0dcrvmji
            unique
        constraint fk884ya6n0qjor8drvc8pbl9m9m
            references public.indexed_code_repo,
    primary key (project_repository_project_id, libs_url)
);

alter table public.project_repository_libs
    owner to postgres;

create table if not exists public.symbol_reference
(
    symbol_reference_id       varchar(255) not null
        primary key,
    created_by                varchar(255),
    created_time              timestamp(6),
    modified_by               varchar(255),
    updated_time              timestamp(6),
    ast_node_types            smallint[],
    de_normalized_target_file varchar(1024),
    locations                 jsonb,
    name                      jsonb,
    navigation_metadata       jsonb,
    target_file               ltree,
    code_index_code_index_id  varchar(255)
        constraint fkogljsu63yl6snofjqq1nlaemj
            references public.code_index
);

alter table public.symbol_reference
    owner to postgres;

create table if not exists public.symbol_signature
(
    symbol_signature_id                  varchar(255) not null
        primary key,
    created_by                           varchar(255),
    created_time                         timestamp(6),
    modified_by                          varchar(255),
    updated_time                         timestamp(6),
    ast_node_type                        smallint
        constraint symbol_signature_ast_node_type_check
            check ((ast_node_type >= 0) AND (ast_node_type <= 59)),
    reference_type_path                  ltree,
    symbol_id                            varchar(1024),
    symbol_path                          ltree,
    symbol_signature_classifier          smallint
        constraint symbol_signature_symbol_signature_classifier_check
            check ((symbol_signature_classifier >= 0) AND (symbol_signature_classifier <= 1)),
    unsanitized_symbol_path              varchar(1024),
    symbol_reference_symbol_reference_id varchar(255)
        constraint fk85ifdnd6txmff0289abocml8u
            references public.symbol_reference
);

alter table public.symbol_signature
    owner to postgres;

create table if not exists public.symbol_reference_symbol_signatures
(
    symbol_reference_symbol_reference_id  varchar(255) not null
        constraint fkisjhp0cj9p885pjrsd8v426yw
            references public.symbol_reference,
    symbol_signatures_symbol_signature_id varchar(255) not null
        constraint uk_g60062w1a1rpxv262b0ite2kh
            unique
        constraint fk83vtrms25p5rlvc5drxxal18s
            references public.symbol_signature
);

alter table public.symbol_reference_symbol_signatures
    owner to postgres;

create index symbol_signature_path
    on public.symbol_signature (symbol_path);

create table if not exists public.zoom_ast_trace
(
    trace_id                 varchar(255) not null
        primary key,
    created_by               varchar(255),
    created_time             timestamp(6),
    modified_by              varchar(255),
    updated_time             timestamp(6),
    available_references     jsonb,
    created_at               timestamp(6),
    current_context_lines    integer,
    current_focus            jsonb,
    file_path                varchar(255),
    file_type                smallint
        constraint zoom_ast_trace_file_type_check
            check ((file_type >= 0) AND (file_type <= 5)),
    focus                    jsonb,
    focus_end_line           integer,
    focus_start_line         integer,
    language                 varchar(255)
        constraint zoom_ast_trace_language_check
            check ((language)::text = ANY
                   ((ARRAY ['Java'::character varying, 'Rust'::character varying, 'Python'::character varying, 'Markdown'::character varying, 'Unknown'::character varying])::text[])),
    max_context_lines        integer,
    zoomed_in_from_trace_id  varchar(255),
    zoomed_out_from_trace_id varchar(255),
    chat_trace_uuid          bigint
        constraint fkf6tp1jqyl7p3xvehntvv6btp2
            references public.cdc_chat_trace,
    code_repo_url            varchar(255)
        constraint fkcbch1ap7lfmrpgcfn74jonj3e
            references public.indexed_code_repo
);

alter table public.zoom_ast_trace
    owner to postgres;

create table if not exists public.cdc_chat_trace_traces
(
    cdc_chat_trace_uuid bigint       not null
        constraint fk68yhs7jhd7o6ghqdnp1ju91wp
            references public.cdc_chat_trace,
    traces_trace_id     varchar(255) not null
        constraint uk_qff8uj99h113bp6uv6gw4i3lw
            unique
        constraint fkpsvqqjgdb12apf90wdym0a3kk
            references public.zoom_ast_trace
);

alter table public.cdc_chat_trace_traces
    owner to postgres;

create table if not exists public.spring_session
(
    primary_id            char(36) not null
        constraint spring_session_pk
            primary key,
    session_id            char(36) not null,
    creation_time         bigint   not null,
    last_access_time      bigint   not null,
    max_inactive_interval integer  not null,
    expiry_time           bigint   not null,
    principal_name        varchar(100)
);

alter table public.spring_session
    owner to postgres;

create unique index spring_session_ix1
    on public.spring_session (session_id);

create index spring_session_ix2
    on public.spring_session (expiry_time);

create index spring_session_ix3
    on public.spring_session (principal_name);

create table if not exists public.spring_session_attributes
(
    session_primary_id char(36)     not null
        constraint spring_session_attributes_fk
            references public.spring_session
            on delete cascade,
    attribute_name     varchar(200) not null,
    attribute_bytes    bytea        not null,
    constraint spring_session_attributes_pk
        primary key (session_primary_id, attribute_name)
);

alter table public.spring_session_attributes
    owner to postgres;

