"""Admin Command Console — the opt-in command registry (design §4b).

Django auto-discovers every ``pod_manager`` management command, but the console
only *shows* the ones registered here. The registry's load-bearing job is
**structured metadata** argparse can't self-describe — visibility, danger /
runnable flags, deep-links, the semantic field-widget overrides (§5a), and which
arguments hold secrets. Documentation prose is NOT its job: all command text
comes from in-code sources (``Command.help``, per-argument ``help=``, the module
docstring — §6). The ``summary``/``long_doc``/``examples`` fields exist only as a
rarely-used escape hatch.

To surface a new command: write it as usual, then add one ``CommandSpec`` entry
below. Until it has an entry it stays invisible (safe by default); the console
lists any discovered-but-unregistered command as a notice (§4c).
"""

from dataclasses import dataclass, field
from typing import Optional


@dataclass(frozen=True)
class CommandSpec:
    name: str                               # must match the management command name
    category: str = "General"               # groups commands in the sidebar
    danger: bool = False                     # destructive → red styling + typed confirm
    # Dests whose presence makes an *otherwise-safe* command dangerous for this run
    # only (e.g. the backfills' `--prune` delete sub-mode). The typed-confirm gate
    # engages when `danger` is True OR any `danger_fields` dest is truthy in the
    # payload — so a plain benign backfill runs without a confirm, but `--prune` doesn't.
    danger_fields: frozenset = frozenset()
    runnable: bool = True                    # False = no in-console Execute button
    # If set, the detail pane shows an "Open in <label>" deep-link instead of an
    # Execute button — execution lives in an existing dedicated UI. The command
    # builder / copy box still renders (so it's runnable from a terminal).
    # Shape: (url_name, button_label) or (url_name, button_label, query_string),
    # e.g. ("creator_settings", "Open GDrive Recovery", "tab=gdrive") — the optional
    # query string selects the right tab in the target UI.
    deep_link: Optional[tuple] = None
    # Semantic widget overrides for args argparse can't self-describe (§5a).
    # arg dest -> widget id. Most fields auto-infer; this names the exceptions.
    field_widgets: dict = field(default_factory=dict)
    field_labels: dict = field(default_factory=dict)   # arg dest -> friendly label
    # Arg dests holding a secret (token/cookie/password). Redacted to *** in run
    # history and the command-line preview (§15.6).
    sensitive: frozenset = frozenset()
    # --- optional doc escape hatch (rarely needed; prefer in-code help, §6) ---
    summary: str = ""                        # overrides Command.help if set
    long_doc: str = ""                       # overrides module docstring if set
    examples: tuple = ()                     # extra copy-pasteable invocations


# One entry per command we expose. Source of truth: design doc §12. `danger=True`
# is set for the six commands whose *primary* action irreversibly deletes (the
# "--yes" rows in §12) — they always require the typed-confirm gate. The two
# `backfill_*_to_r2` commands are normally benign backfills, so instead of a blanket
# `danger`, their destructive `--prune` sub-mode is wired via `danger_fields`: the
# gate engages only on a run that actually checks `--prune`. See the §13 as-built note.
REGISTRY = {
    # --- Feeds -------------------------------------------------------------
    "ingest_feed": CommandSpec(
        name="ingest_feed",
        category="Feeds",
    ),
    "backfill_baldmove_tags": CommandSpec(
        name="backfill_baldmove_tags",
        category="Feeds",
    ),
    "backfill_season_episode_tags": CommandSpec(
        name="backfill_season_episode_tags",
        category="Feeds",
        # Benign backfill of season/episode/type; --bypass-lock deliberately
        # overrides an owner's is_metadata_locked, so a run that checks it gets
        # the typed-confirm gate (default locked-skip run is gate-free).
        danger_fields=frozenset({"bypass_lock"}),
    ),
    "import_wp_post": CommandSpec(
        name="import_wp_post",
        category="Feeds",
        # Creates one episode from a baldmove.com post (ID or URL), even with no audio,
        # as a draft unless --publish; skips a post that already has an episode. Purely
        # additive, so --apply alone executes. --podcast (int) gets the podcast picker by id.
    ),
    "extract_description_chapters": CommandSpec(
        name="extract_description_chapters",
        category="Feeds",
        # --network / --podcast (append → podcast_multi) / --episode auto-infer.
        # Benign backfill, but --overwrite can clobber curated chapters, so its
        # apply run gets the typed-confirm gate (preview still runs gate-free).
        danger_fields=frozenset({"overwrite"}),
    ),
    # --- Transcription -----------------------------------------------------
    "transcribe_episode": CommandSpec(
        name="transcribe_episode",
        category="Transcription",
    ),
    "backfill_transcripts": CommandSpec(
        name="backfill_transcripts",
        category="Transcription",
        # --podcast (append) auto-infers to podcast_multi; the free-form Whisper
        # --model / --language args get curated single-select enum pickers (§5a).
        field_widgets={
            "model": "enum:whisper_models",
            "language": "enum:whisper_languages",
        },
    ),
    "backfill_speaker_ids": CommandSpec(
        name="backfill_speaker_ids",
        category="Transcription",
        # Idempotent (skips schema 1.1.0), previews unless --apply; local-first
        # so it does NOT push to R2 (only updates already-mirrored transcripts).
    ),
    "clear_transcription_queue": CommandSpec(
        name="clear_transcription_queue",
        category="Transcription",
        danger=True,
    ),
    # --- R2 / Storage ------------------------------------------------------
    "mirror_audio_to_r2": CommandSpec(
        name="mirror_audio_to_r2",
        category="R2 / Storage",
        # --episode / --network / --podcast auto-infer; --origins can't:
        field_widgets={"origins": "enum_multi:audio_origins"},
    ),
    "audit_r2_audio": CommandSpec(
        name="audit_r2_audio",
        category="R2 / Storage",
        # --network / --podcast auto-infer; --min-bytes is a plain int. Read-only
        # audit by default; --fix re-mirrors flagged episodes (rewrites r2_url), so
        # a run that checks --fix gets the typed-confirm gate (audit preview is gate-free).
        danger_fields=frozenset({"fix"}),
    ),
    "backfill_transcripts_to_r2": CommandSpec(
        name="backfill_transcripts_to_r2",
        category="R2 / Storage",
        danger_fields=frozenset({"prune"}),  # benign backfill, but --prune deletes
    ),
    "backfill_media_to_r2": CommandSpec(
        name="backfill_media_to_r2",
        category="R2 / Storage",
        danger_fields=frozenset({"prune"}),
    ),
    "mirror_podcast_artwork": CommandSpec(
        name="mirror_podcast_artwork",
        category="R2 / Storage",
        # Copies feed artwork onto R2 as JPEGs and points the podcast at it; never
        # replaces a creator's upload, and a failed fetch changes nothing, so --apply
        # alone executes. --network / --podcast (int) auto-infer their pickers.
    ),
    "verify_r2_media": CommandSpec(
        name="verify_r2_media",
        category="R2 / Storage",
    ),
    "rename_source_audio_to_r2": CommandSpec(
        name="rename_source_audio_to_r2",
        category="R2 / Storage",
    ),
    "r2_gc": CommandSpec(
        name="r2_gc",
        category="R2 / Storage",
    ),
    "r2_cleanup_orphans": CommandSpec(
        name="r2_cleanup_orphans",
        category="R2 / Storage",
        danger=True,
    ),
    "rekey_transcripts": CommandSpec(
        name="rekey_transcripts",
        category="R2 / Storage",
        # A move, not destruction: the old object is deleted (and its CDN URLs
        # purged) only after a byte-identical copy is live at the new location, so
        # --apply alone executes (no --yes) for the default and --normalize modes.
        # --rotate-token additionally REVOKES the old URLs, so it engages the typed
        # confirm. --podcast/--network auto-infer the picker; --limit is a plain int.
        danger_fields=frozenset({"rotate_token"}),
    ),
    "refresh_transcript_headers": CommandSpec(
        name="refresh_transcript_headers",
        category="R2 / Storage",
        # Rewrites only the .words recovery header of transcripts whose episode data
        # changed; never moves or deletes objects, so --apply alone executes.
    ),
    "backfill_explicit": CommandSpec(
        name="backfill_explicit",
        category="Feeds",
        # Sets show/episode content ratings from the source feeds; never touches episodes an
        # owner rated by hand, so --apply alone executes (preview is the default).
    ),
    "recover_transcripts": CommandSpec(
        name="recover_transcripts",
        category="R2 / Storage",
        # Creates/fills/repoints Transcript rows from the bucket's .words headers;
        # never moves or deletes bucket objects, so --apply alone executes.
    ),
    "backup_database": CommandSpec(
        name="backup_database",
        category="Maintenance",
    ),
    "rotate_encryption_keys": CommandSpec(
        name="rotate_encryption_keys",
        category="Maintenance",
        # Re-encrypts EncryptedCharField values with the current CRYPTOGRAPHY_KEY, one
        # compare-and-swap UPDATE per value; never touches a value it cannot decrypt and
        # never prints a value. Preview by default; --apply alone executes.
    ),
    "restore_database_backup": CommandSpec(
        name="restore_database_backup",
        category="Maintenance",
        # --into restores into a NEW database, or the configured one only while it is empty (a fresh
        # server); a populated database is refused. Only with --apply.
    ),
    "r2_smoke_test": CommandSpec(
        name="r2_smoke_test",
        category="R2 / Storage",
    ),
    "purge_r2_dev": CommandSpec(
        name="purge_r2_dev",
        category="R2 / Storage",
        danger=True,
    ),
    "purge_r2_media_dev": CommandSpec(
        name="purge_r2_media_dev",
        category="R2 / Storage",
        danger=True,
    ),
    # --- GDrive ------------------------------------------------------------
    "gdrive_discord_report": CommandSpec(
        name="gdrive_discord_report",
        category="GDrive",
        field_widgets={"csv_path": "csv_path"},
    ),
    "recover_gdrive_audio": CommandSpec(
        name="recover_gdrive_audio",
        category="GDrive",
        runnable=False,             # execute via the existing Creator UI…
        deep_link=("creator_settings", "Open GDrive Recovery", "tab=gdrive"),
        field_widgets={"csv_path": "csv_path"},  # …but still build the CLI here
    ),
    "rewind_gdrive_audio": CommandSpec(
        name="rewind_gdrive_audio",
        category="GDrive",
        runnable=False,
        deep_link=("creator_settings", "Open GDrive Recovery", "tab=gdrive"),
        field_widgets={"csv_paths": "csv_path"},  # nargs='+' → multi CSV picker
    ),
    # --- Maintenance -------------------------------------------------------
    "clean_mix_images": CommandSpec(
        name="clean_mix_images",
        category="Maintenance",
        danger=True,
    ),
    "prune_logs": CommandSpec(
        name="prune_logs",
        category="Maintenance",
        danger=True,
    ),
    "backfill_edit_points": CommandSpec(
        name="backfill_edit_points",
        category="Maintenance",
        # Idempotent SET; previews unless --apply. Banks per-edit rollback deltas
        # onto historical APPROVED edits; does not touch membership aggregates.
    ),
    "backfill_calendar": CommandSpec(
        name="backfill_calendar",
        category="Maintenance",
        # Benign, reversible SET: seeds the release calendar from existing
        # episodes at their pub_date (adopts a pre-planned entry when one exists,
        # idempotent on re-run), so --apply alone executes — no --yes. --network /
        # --podcast auto-infer their pickers; --days / --limit are plain ints.
    ),
    "backfill_match_suggestions": CommandSpec(
        name="backfill_match_suggestions",
        category="Maintenance",
        # Benign, additive SET: seeds EpisodeMatchSuggestion rows for pre-fix
        # duplicate-GUID episode pairs (planned_migration_match_suggestions.txt
        # §4b) via the same dedup/sticky machinery as live detection — nothing
        # is deleted or overwritten, so --apply alone executes, no --yes.
        # --network auto-infers its picker.
    ),
    "refresh_live_schedules": CommandSpec(
        name="refresh_live_schedules",
        category="Maintenance",
        # No --apply/--yes by design (conventions §1.4, operational action): it is
        # idempotent and does exactly what task_refresh_live_schedules already does
        # unprompted on every episode publish — re-render each live /schedule embed
        # and PATCH it. --list is the preview. Not danger: the only deletes are of
        # the LiveSchedulePost tracking row when its window has passed or its
        # Discord message is already gone; no Discord message is ever deleted.
        # --network / --list infer their widgets (Network dropdown + checkbox).
    ),
    # --- Reports -----------------------------------------------------------
    "generate_s3_report": CommandSpec(
        name="generate_s3_report",
        category="Reports",
    ),
    "s3_unrecovered_report": CommandSpec(
        name="s3_unrecovered_report",
        category="Reports",
        # Read-only listing of episodes still on dead S3 with no R2 mirror, by feed.
        # --network / --podcast auto-infer their pickers; --csv writes to MEDIA_ROOT.
    ),
    "list_recurly_plans": CommandSpec(
        name="list_recurly_plans",
        category="Reports",
    ),
    "premium_episode_links": CommandSpec(
        name="premium_episode_links",
        category="Reports",
    ),
    # --- Archive / Vestigial ----------------------------------------------
    "crawl_by_id": CommandSpec(
        name="crawl_by_id",
        category="Archive / Vestigial",
        runnable=False,             # ~110k Celery tasks; docs-only by design
        sensitive=frozenset({"cookie_value"}),  # auth cookie — redact (§15.6)
    ),
    # --- Daemons -----------------------------------------------------------
    "run_discord_bot": CommandSpec(
        name="run_discord_bot",
        category="Daemons",
        runnable=False,             # launched by docker-compose; docs-only here
    ),
}


def get_spec(name):
    """Return the :class:`CommandSpec` for ``name`` or ``None`` if unregistered."""
    return REGISTRY.get(name)
