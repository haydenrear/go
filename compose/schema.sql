create table public.code_index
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
    embedding                 vector(3),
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

create index code_index_file_path_idx
    on public.code_index using gist (file_path);

create index code_index_de_norm_file_path_idx
    on public.code_index (de_normalized_file_path);

create index code_index_ast_hash_idx
    on public.code_index (ast_hash);

create table public.symbol_reference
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

create index symbol_reference_target_file_idx
    on public.symbol_reference using gist (target_file);

create table public.symbol_signature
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

create index symbol_signature_idx
    on public.symbol_signature using gist (symbol_path);

create index symbol_signature_path
    on public.symbol_signature (symbol_path);

create index symbol_signature_reference_path_idx
    on public.symbol_signature using gist (reference_type_path);

