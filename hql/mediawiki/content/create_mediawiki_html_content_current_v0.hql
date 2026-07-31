-- Creates the wmf_content.mediawiki_html_content_current_v0 Iceberg table.
--
-- Latest HTML content rendering per page, for all pages for all wikis. Modeled
-- on the mediawiki/page/rendering_content_change event schema (same nested
-- structs as event.mediawiki_page_html_content_change_v1) so the daily update
-- is a struct passthrough. Initially seeded by a one-time REST backfill
-- (python/refinery/mediawiki_page_html_content_backfill.py) and kept current by
-- pulling new renderings from event.mediawiki_page_html_content_change_v1.
--
-- Parameters:
--     location  -- HDFS path backing the EXTERNAL table, e.g.
--                  hdfs://analytics-hadoop/wmf/data/wmf_content/mediawiki_html_content_current_v0
--
-- Usage:
--     spark3-sql -f create_mediawiki_html_content_current_v0.hql \
--         -d location=hdfs://analytics-hadoop/wmf/data/wmf_content/mediawiki_html_content_current_v0

CREATE EXTERNAL TABLE IF NOT EXISTS `wmf_content`.`mediawiki_html_content_current_v0` (
    `comment`               string    COMMENT 'comment on the change that produced this rendering; null for backfilled rows',
    `created_redirect_page` struct<
                                is_redirect:boolean,
                                namespace_id:bigint,
                                page_id:bigint,
                                page_title:string,
                                revision_count:bigint,
                                namespace_is_content:boolean
                            >         COMMENT 'redirect left at the old title during a move; null for backfilled rows',
    `page_id`               bigint    COMMENT 'top-level copy of page.page_id; MERGE key and within-partition file-skipping',
    `delta`                 struct<
                                revision:struct<
                                    rendering:struct<
                                        content:struct<
                                            content_body:string,
                                            content_length:bigint,
                                            content_type:string
                                        >
                                    >
                                >
                            >         COMMENT 'diff of the rendering vs prior state; null for backfilled rows',
    `page`                  struct<
                                is_redirect:boolean,
                                namespace_id:bigint,
                                page_id:bigint,
                                page_title:string,
                                redirect_page_link:struct<
                                    interwiki_prefix:string,
                                    is_redirect:boolean,
                                    namespace_id:bigint,
                                    page_id:bigint,
                                    page_title:string,
                                    namespace_is_content:boolean
                                >,
                                revision_count:bigint,
                                namespace_is_content:boolean
                            >         COMMENT 'page identity; mirrors rendering_content_change.page',
    `performer`             struct<
                                edit_count:bigint,
                                groups:array<string>,
                                is_bot:boolean,
                                is_system:boolean,
                                is_temp:boolean,
                                registration_dt:string,
                                user_central_id:bigint,
                                user_id:bigint,
                                user_text:string,
                                wiki_id:string
                            >         COMMENT 'actor that caused the change; null for backfilled rows',
    `prior_state`           struct<
                                page:struct<
                                    is_redirect:boolean,
                                    namespace_id:bigint,
                                    page_id:bigint,
                                    page_title:string,
                                    revision_count:bigint,
                                    namespace_is_content:boolean
                                >,
                                revision:struct<
                                    comment:string,
                                    content_slots:map<
                                        string,
                                        struct<
                                            content_format:string,
                                            content_model:string,
                                            content_sha1:string,
                                            content_size:bigint,
                                            origin_rev_id:bigint,
                                            slot_role:string
                                        >
                                    >,
                                    editor:struct<
                                        edit_count:bigint,
                                        groups:array<string>,
                                        is_bot:boolean,
                                        is_system:boolean,
                                        is_temp:boolean,
                                        registration_dt:string,
                                        user_central_id:bigint,
                                        user_id:bigint,
                                        user_text:string,
                                        wiki_id:string
                                    >,
                                    is_comment_visible:boolean,
                                    is_content_visible:boolean,
                                    is_editor_visible:boolean,
                                    is_minor_edit:boolean,
                                    rendering:struct<
                                        content:struct<
                                            content_language:string,
                                            content_length:bigint,
                                            content_type:string,
                                            content_uri:string
                                        >,
                                        render_dt:string,
                                        render_flavor:string,
                                        render_id:string
                                    >,
                                    rev_dt:string,
                                    rev_id:bigint,
                                    rev_parent_id:bigint,
                                    rev_sha1:string,
                                    rev_size:bigint
                                >
                            >         COMMENT 'page/revision state before this change; null for backfilled rows',
    `revision`              struct<
                                comment:string,
                                content_slots:map<
                                    string,
                                    struct<
                                        content_format:string,
                                        content_model:string,
                                        content_sha1:string,
                                        content_size:bigint,
                                        origin_rev_id:bigint,
                                        slot_role:string
                                    >
                                >,
                                editor:struct<
                                    edit_count:bigint,
                                    groups:array<string>,
                                    is_bot:boolean,
                                    is_system:boolean,
                                    is_temp:boolean,
                                    registration_dt:string,
                                    user_central_id:bigint,
                                    user_id:bigint,
                                    user_text:string,
                                    wiki_id:string
                                >,
                                is_comment_visible:boolean,
                                is_content_visible:boolean,
                                is_editor_visible:boolean,
                                is_minor_edit:boolean,
                                rendering:struct<
                                    content:struct<
                                        content_body:string,
                                        content_language:string,
                                        content_length:bigint,
                                        content_type:string,
                                        content_uri:string
                                    >,
                                    render_dt:string,
                                    render_flavor:string,
                                    render_id:string
                                >,
                                rev_dt:string,
                                rev_id:bigint,
                                rev_parent_id:bigint,
                                rev_sha1:string,
                                rev_size:bigint,
                                revert:struct<
                                    is_exact:boolean,
                                    method:string,
                                    rev_original_dt:string,
                                    rev_original_id:bigint
                                >
                            >         COMMENT 'latest revision and its HTML rendering (rendering.content.content_body); mirrors rendering_content_change.revision',
    `wiki_id`               string    COMMENT 'The wiki ID, usually the MediaWiki database name. E.g. enwiki, commonswiki.',
    `normalized_host`       struct<
                                project_class:string,
                                project:string,
                                qualifiers:array<string>,
                                tld:string,
                                project_family:string
                            >         COMMENT 'parsed host: project_family/project/qualifiers/tld; null for backfilled rows',
    `row_update_dt`         timestamp COMMENT 'Control column: meta.dt of the stream event that last wrote this row (when the event was produced, not when the job ran). Deterministic, so reruns write the same value.'
)
USING ICEBERG
PARTITIONED BY (wiki_id)                             -- wiki_id partitioning is familiar to users
TBLPROPERTIES (
    'format-version' = '2',                                -- v2 table
    'write.merge.mode' = 'merge-on-read',
    'write.update.mode' = 'copy-on-write',
    'write.delete.mode' = 'copy-on-write',
    'write.format.default' = 'parquet',
    'write.target-file-size-bytes' = '134217728',          -- cap files at 128MB
    'write.metadata.delete-after-commit.enabled' = 'true'  -- don't hoard old metadata files
)
LOCATION '${location}'
;
