-- Daily update of wmf_content.mediawiki_html_content_current_v0 from the
-- HTML content-change stream.
--
-- Reconciles the current-state table with one day of
-- event.mediawiki_page_html_content_change_v1, keyed on (wiki_id, page_id):
--   * content changes (create / edit / move / undelete that carry HTML) are
--     MERGEd in as the latest rendering per page,
--   * page deletions (page_change_kind = 'delete') are removed from the table,
--     so deleted pages don't keep a stale HTML row forever, and
--   * visibility_change events (revdel/oversight of editor / comment / content)
--     are MERGEd in like a content change -- they carry the full body, so this
--     just refreshes the stored is_*_visible flags. We keep the data and record
--     the visibility settings; downstream honors the flags (no redaction here).
-- Both are freshness-guarded on revision.rev_id so an out-of-order / rerun day
-- can't regress a page to an older revision or delete a since-recreated page;
-- this makes re-running a day (or running days out of order) safe/idempotent.

--
-- Dedupe: for each (wiki_id, page.page_id) we keep the LATEST event of the day
-- via ROW_NUMBER() ordered by event time dt (then revision.rev_dt, rev_id) DESC.
-- Ordering by dt -- not just rev_dt -- matters so a delete emitted after an edit
-- the same day wins. Whether that latest event carries HTML (-> upsert) or is a
-- delete (-> remove) decides the action. This relies on the fact that every
-- non-delete event in this rendering stream carries a body (verified: edit /
-- create / move / undelete / visibility_change are all 100% non-null; only
-- delete is bodyless), so the single latest event is always the right one to act
-- on. Run the upsert before the delete so an edit-then-delete same day resolves
-- to a removal.
--
-- Parameters:
--     source_table       -- event.mediawiki_page_html_content_change_v1
--     destination_table  -- wmf_content.mediawiki_html_content_current_v0
--     year, month, day   -- the day of stream partitions to process
--
-- Usage:
--     spark3-sql -f mediawiki_html_content_current_v0_merge_daily.hql \
--         -d source_table=event.mediawiki_page_html_content_change_v1 \
--         -d destination_table=wmf_content.mediawiki_html_content_current_v0 \
--         -d year=2026 -d month=7 -d day=30

-- CACHE the latest event per page for the day: both MERGEs below read it, so
-- caching computes the window once, not twice.
CACHE TABLE latest_page_events AS
SELECT *
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY wiki_id, page.page_id
            ORDER BY dt DESC, revision.rev_dt DESC, revision.rev_id DESC
        ) AS row_num
    FROM ${source_table}
    WHERE year = ${year}
      AND month = ${month}
      AND day = ${day}
      AND page_change_kind IN
          ('create', 'edit', 'move', 'undelete', 'delete', 'visibility_change')
)
WHERE row_num = 1
;

-- Upsert pages whose latest event carries an HTML rendering.
MERGE INTO ${destination_table} t
USING (
    SELECT
        comment,
        created_redirect_page,
        page.page_id             AS page_id,
        delta,
        page,
        performer,
        prior_state,
        revision,
        wiki_id,
        normalized_host,
        CAST(meta.dt AS TIMESTAMP) AS row_update_dt
    FROM latest_page_events
    WHERE page_change_kind <> 'delete'
      AND revision.rendering.content.content_body IS NOT NULL
) s
ON  t.wiki_id = s.wiki_id
AND t.page_id = s.page_id
-- Freshness guard: overwrite only when the incoming rendering is strictly newer than
-- the stored one.
-- Exception: a visibility_change does NOT bump rev_id, so we make sure to keep the stored
-- visibility settings current without churning rows that are genuinely unchanged.
WHEN MATCHED
     AND (
         s.revision.rev_id > t.revision.rev_id
      OR (s.revision.rev_id = t.revision.rev_id
          AND NOT (s.revision.is_content_visible <=> t.revision.is_content_visible
               AND s.revision.is_editor_visible  <=> t.revision.is_editor_visible
               AND s.revision.is_comment_visible <=> t.revision.is_comment_visible))
     )
     THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
;

-- Remove pages whose latest event of the day is a deletion.
MERGE INTO ${destination_table} t
USING (
    SELECT
        wiki_id,
        page.page_id             AS page_id,
        -- a delete event references the last live (pre-deletion) revision
        revision.rev_id          AS rev_id
    FROM latest_page_events
    WHERE page_change_kind = 'delete'
) s
ON  t.wiki_id = s.wiki_id
AND t.page_id = s.page_id
-- Freshness guard: don't delete if the table holds a NEWER revision than the one
-- this delete references -- that means a later day already recreated/edited the
-- page. (rev_id NULL on the delete -> no newer-signal, fall back to deleting.)
WHEN MATCHED
     AND (s.rev_id IS NULL OR s.rev_id >= t.revision.rev_id)
     THEN DELETE
;

-- Free the cached day once both MERGEs have consumed it.
UNCACHE TABLE latest_page_events
;
