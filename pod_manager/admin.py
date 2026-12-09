import json
from django import forms
from django.contrib import admin
from django.contrib.admin import SimpleListFilter
from django.contrib.auth.admin import UserAdmin as BaseUserAdmin
from django.contrib.auth.models import User
from django.db.models import Q, F, BooleanField, ExpressionWrapper
from django.utils.html import format_html, mark_safe
from django.urls import reverse
from .models import Network, PatreonTier, Podcast, Episode, EpisodeCrossPublication, UserMix, NetworkMix, PatronProfile, EpisodeEditSuggestion, EpisodeMatchSuggestion, NetworkMembership, LogEntry, Transcript, R2OrphanedObject, CalendarEntry, LiveSchedulePost, Invoice

class S3SubscriberAudioFilter(SimpleListFilter):
    title = 'S3 Hosted Audio (Affected)'
    parameter_name = 's3_audio'

    def lookups(self, request, model_admin):
        return (
            ('yes', 'Hosted on Amazon S3'),
            ('no', 'Hosted Elsewhere'),
        )

    def queryset(self, request, queryset):
        # Using icontains catches both s3.amazonaws.com/bucket and bucket.s3.amazonaws.com
        if self.value() == 'yes':
            return queryset.filter(audio_url_subscriber__icontains='s3.amazonaws.com')
        if self.value() == 'no':
            return queryset.exclude(audio_url_subscriber__icontains='s3.amazonaws.com')
        return queryset


class R2MirrorFilter(SimpleListFilter):
    title = 'R2 Mirror'
    parameter_name = 'r2_mirror'

    def lookups(self, request, model_admin):
        return (('yes', 'Mirrored to R2'), ('no', 'Not mirrored'))

    def queryset(self, request, queryset):
        if self.value() == 'yes':
            return queryset.exclude(r2_url__isnull=True).exclude(r2_url='')
        if self.value() == 'no':
            return queryset.filter(Q(r2_url__isnull=True) | Q(r2_url=''))
        return queryset


# Substrings that identify where a transcript's source audio was hosted.
_AUDIO_HOST_S3 = 's3.amazonaws.com'
_AUDIO_HOST_GDRIVE = ('drive.google.com', 'googleusercontent.com')


class TranscriptSourceHostFilter(SimpleListFilter):
    title = 'Source audio host'
    parameter_name = 'audio_host'

    def lookups(self, request, model_admin):
        return (
            ('s3', 'Amazon S3'),
            ('gdrive', 'Google Drive'),
            ('other', 'Other URL'),
            ('none', 'No source recorded'),
        )

    def queryset(self, request, queryset):
        gdrive_q = Q(source_audio_url__icontains=_AUDIO_HOST_GDRIVE[0]) | Q(source_audio_url__icontains=_AUDIO_HOST_GDRIVE[1])
        if self.value() == 's3':
            return queryset.filter(source_audio_url__icontains=_AUDIO_HOST_S3)
        if self.value() == 'gdrive':
            return queryset.filter(gdrive_q)
        if self.value() == 'other':
            return (queryset
                    .exclude(source_audio_url__isnull=True)
                    .exclude(source_audio_url='')
                    .exclude(source_audio_url__icontains=_AUDIO_HOST_S3)
                    .exclude(gdrive_q))
        if self.value() == 'none':
            return queryset.filter(Q(source_audio_url__isnull=True) | Q(source_audio_url=''))
        return queryset


@admin.register(Network)
class NetworkAdmin(admin.ModelAdmin):
    list_display = ('name', 'slug', 'custom_domain', 'patreon_sync_enabled')
    search_fields = ('name', 'slug', 'custom_domain')
    list_filter = ('patreon_sync_enabled',)
    filter_horizontal = ('owners',)
    # Encrypted Patreon creator tokens: set by the OAuth flow, never shown or edited
    # here. A form round-trip would display them in plain text and, for a value no
    # configured key can decrypt, save it back as empty (docs/key-rotation.md).
    exclude = ('patreon_creator_access_token', 'patreon_creator_refresh_token')

@admin.register(NetworkMembership)
class NetworkMembershipAdmin(admin.ModelAdmin):
    list_display = ('user', 'network', 'is_active_patron', 'pledge_dollars', 'trust_score')
    search_fields = ('user__username', 'user__email', 'network__name')
    # Filter by Network and Patron Status!
    list_filter = ('network', 'is_active_patron')
    
    def pledge_dollars(self, obj):
        return f"${obj.patreon_pledge_cents / 100:.2f}"
    pledge_dollars.short_description = "Pledge Amount"

class EpisodeCrossPublicationInline(admin.TabularInline):
    model = EpisodeCrossPublication
    fk_name = 'episode'
    raw_id_fields = ('podcast', 'added_by')
    extra = 0


@admin.register(EpisodeCrossPublication)
class EpisodeCrossPublicationAdmin(admin.ModelAdmin):
    list_display = ('episode', 'podcast', 'access_mode', 'added_by', 'added_at')
    list_filter = ('podcast__network', 'access_mode')
    raw_id_fields = ('episode', 'podcast', 'added_by')
    search_fields = ('episode__title', 'podcast__title')


@admin.register(Episode)
class EpisodeAdmin(admin.ModelAdmin):
    inlines = [EpisodeCrossPublicationInline]
    list_display = ('title', 'podcast', 'pub_date', 'is_published', 'scheduled_at', 'episode_type', 'match_reason', 'is_metadata_locked', 'audio_locked', 'has_public_audio', 'has_premium_audio', 'r2_mirrored', 'transcript_status')
    list_filter = ('podcast__network', 'podcast', 'is_published', 'episode_type', 'audio_locked', S3SubscriberAudioFilter, R2MirrorFilter, 'pub_date', 'match_reason')
    search_fields = ('title', 'raw_description', 'guid_public', 'guid_private')
    list_editable = ('is_metadata_locked', 'audio_locked', 'is_published')
    
    def get_queryset(self, request):
        qs = super().get_queryset(request)
        # Calculate the boolean logic inside the database so the admin table can sort it
        qs = qs.annotate(
            _has_public=ExpressionWrapper(
                Q(audio_url_public__isnull=False) & ~Q(audio_url_public=''),
                output_field=BooleanField()
            ),
            _has_premium=ExpressionWrapper(
                Q(audio_url_subscriber__isnull=False) & ~Q(audio_url_subscriber='') & ~Q(audio_url_subscriber=F('audio_url_public')),
                output_field=BooleanField()
            )
        )
        return qs

    def has_public_audio(self, obj):
        return bool(obj.audio_url_public)
    has_public_audio.boolean = True
    has_public_audio.short_description = "Public"
    has_public_audio.admin_order_field = '_has_public'  # Links the column to the SQL annotation

    def has_premium_audio(self, obj):
        return bool(obj.audio_url_subscriber) and obj.audio_url_subscriber != obj.audio_url_public
    has_premium_audio.boolean = True
    has_premium_audio.short_description = "Premium"
    has_premium_audio.admin_order_field = '_has_premium'  # Links the column to the SQL annotation

    def r2_mirrored(self, obj):
        return bool(obj.r2_url)
    r2_mirrored.boolean = True
    r2_mirrored.short_description = "R2"
    r2_mirrored.admin_order_field = 'r2_url'

    def transcript_status(self, obj):
        from pod_manager.models import Transcript
        try:
            t = obj.transcript
        except Transcript.DoesNotExist:
            return '—'
        colours = {
            Transcript.Status.PENDING:    '#888',
            Transcript.Status.PROCESSING: '#d97706',
            Transcript.Status.COMPLETED:  '#16a34a',
            Transcript.Status.FAILED:     '#dc2626',
            Transcript.Status.AWAITING_RECOVERY: '#a855f7',
        }
        colour = colours.get(t.status, '#888')
        return format_html('<span style="color:{}">{}</span>', colour, t.get_status_display())
    transcript_status.short_description = 'Transcript'

    ordering = ('-pub_date',)
    actions = ['trigger_transcription', 'mirror_to_r2']

    def mirror_to_r2(self, request, queryset):
        """Mirror selected episodes' subscriber audio to R2 (bulk).

        Idempotent and subscriber-only: non-premium / dead-S3 / public episodes
        are skipped inside the service. Runs inline in the IDE, else dispatches
        the standalone Celery task staggered to respect source rate limits."""
        from django.conf import settings
        from pod_manager.services.r2_mirror import MirrorSkipped, mirror_episode_audio
        from pod_manager.tasks import task_mirror_episode_audio

        dispatched = done = skipped = 0
        for i, episode in enumerate(queryset):
            if not (episode.audio_url_subscriber and episode.is_premium):
                skipped += 1
                continue
            if settings.IS_IDE:
                try:
                    mirror_episode_audio(episode.pk)
                    done += 1
                except MirrorSkipped:
                    skipped += 1
            else:
                task_mirror_episode_audio.apply_async(args=[episode.pk], countdown=i * 5)
                dispatched += 1

        if settings.IS_IDE and done:
            self.message_user(request, f"{done} episode(s) mirrored to R2.")
        if dispatched:
            self.message_user(request, f"{dispatched} episode(s) queued for R2 mirroring.")
        if skipped:
            self.message_user(request, f"{skipped} skipped (no premium subscriber audio).", level='warning')
    mirror_to_r2.short_description = "Mirror audio to R2"

    def trigger_transcription(self, request, queryset):
        from django.conf import settings
        from pod_manager.services.transcription import run_transcription, route_transcription
        from pod_manager.tasks import transcribe_episode

        _SKIP_STATUSES = {
            Transcript.Status.PENDING,
            Transcript.Status.PROCESSING,
            Transcript.Status.COMPLETED,
        }
        queued = skipped_no_audio = skipped_in_progress = skipped_done = 0
        for i, episode in enumerate(queryset):
            if not episode.audio_url_subscriber:
                skipped_no_audio += 1
                continue
            t = getattr(episode, 'transcript', None)
            if t is not None:
                if t.status == Transcript.Status.COMPLETED:
                    skipped_done += 1
                    continue
                if t.status in (Transcript.Status.PENDING, Transcript.Status.PROCESSING):
                    skipped_in_progress += 1
                    continue
            # Create/reset the Transcript row to PENDING up front so it's visible
            # in the DB immediately, rather than only once a worker picks it up.
            if t is None:
                Transcript.objects.create(episode=episode, status=Transcript.Status.PENDING)
            else:
                t.status = Transcript.Status.PENDING
                t.error_message = None
                t.save(update_fields=['status', 'error_message'])
            if settings.IS_IDE:
                run_transcription(episode.pk)
            else:
                queue, priority = route_transcription(episode)
                transcribe_episode.apply_async(args=[episode.pk], countdown=i * 30, queue=queue, priority=priority)
            queued += 1

        if queued:
            verb = "transcribed" if settings.IS_IDE else "queued for transcription"
            self.message_user(request, f"{queued} episode(s) {verb}.")
        if skipped_no_audio:
            self.message_user(request, f"{skipped_no_audio} skipped (no subscriber audio).", level='warning')
        if skipped_in_progress:
            self.message_user(request, f"{skipped_in_progress} skipped (already pending/processing).", level='warning')
        if skipped_done:
            self.message_user(request, f"{skipped_done} skipped (already completed). Use the Transcript admin's \"Requeue transcription\" actions to re-transcribe (reuses the row, keeping its version history and R2 key token).", level='warning')
    trigger_transcription.short_description = "Queue transcription"

@admin.register(PatronProfile)
class PatronProfileAdmin(admin.ModelAdmin):
    list_display = ('user', 'patreon_id', 'last_sync')
    search_fields = ('user__username', 'user__email', 'patreon_id')

class PatronProfileInline(admin.StackedInline):
    model = PatronProfile
    can_delete = False
    verbose_name_plural = 'Patron Profile'
    
    # We only include actual database fields here.
    fields = ('patreon_id', 'discord_id', 'feed_token')
    readonly_fields = ('feed_token',)

class NetworkMembershipInline(admin.TabularInline):
    model = NetworkMembership
    extra = 1  # Adds a blank row so you can quickly grant a user access to a new network
    verbose_name_plural = 'Network Memberships (Pledges & Billing)'
    
    fields = ('network', 'is_active_patron', 'patreon_pledge_cents', 'last_active_date', 'trust_score')
    readonly_fields = ('last_active_date',)
    
    # Optional: Adds a tiny bit of helper text to remind admins that it's in cents
    help_texts = {
        'patreon_pledge_cents': 'Enter value in cents (e.g., 500 for $5.00)'
    }

class UserAdmin(BaseUserAdmin):
    # Keep your existing inlines
    inlines = (PatronProfileInline, NetworkMembershipInline)
    
    # Append the custom impersonate column to the standard Django columns
    list_display = BaseUserAdmin.list_display + ('impersonate_action',)

    def impersonate_action(self, obj):
        if not obj.is_superuser:
            url = reverse('start_impersonation', args=[obj.id])
            return format_html(
                '<a class="button" style="background-color: #ffc107; color: black; font-weight: bold; padding: 5px 10px; border-radius: 4px;" href="{}">Impersonate</a>', 
                url
            )
        return mark_safe('<span style="color: gray;">Superuser (Locked)</span>')
        
    impersonate_action.short_description = 'Impersonate User'

admin.site.unregister(User)
admin.site.register(User, UserAdmin)


@admin.register(PatreonTier)
class PatreonTierAdmin(admin.ModelAdmin):
    list_display = ('name', 'network', 'tier_dollars')
    list_filter = ('network',)
    search_fields = ('name', 'network__name')

    def tier_dollars(self, obj):
        return f"${obj.minimum_cents / 100:.2f}"
    tier_dollars.short_description = "Minimum Pledge"

@admin.register(Podcast)
class PodcastAdmin(admin.ModelAdmin):
    list_display = ('title', 'network', 'required_tier')
    # Filter podcasts by Network and what Tier they require!
    list_filter = ('network', 'required_tier')
    search_fields = ('title', 'slug')


@admin.register(CalendarEntry)
class CalendarEntryAdmin(admin.ModelAdmin):
    list_display = ('title', 'network', 'podcast', 'season_number', 'episode_number',
                    'episode_type', 'scheduled_at', 'episode', 'created_by', 'updated_at')
    list_filter = ('network', 'podcast')
    search_fields = ('title', 'notes')
    date_hierarchy = 'scheduled_at'
    raw_id_fields = ('episode', 'podcast', 'created_by')
    list_select_related = ('network', 'podcast', 'episode', 'created_by')


@admin.register(Invoice)
class InvoiceAdmin(admin.ModelAdmin):
    """Generated monthly by task_generate_monthly_invoices. Records only: nothing here is
    billed or sent, so they are read-only."""
    list_display = ('network', 'created_at', 'amount_due', 'active_user_count', 'pdf_file')
    list_filter = ('network',)
    date_hierarchy = 'created_at'
    readonly_fields = ('network', 'created_at', 'amount_due', 'active_user_count', 'pdf_file')

    def has_add_permission(self, request):
        return False


@admin.register(LiveSchedulePost)
class LiveSchedulePostAdmin(admin.ModelAdmin):
    list_display = ('id', 'network', 'window_kind', 'subtitle', 'window_start',
                    'window_end', 'channel_id', 'message_id', 'created_at')
    list_filter = ('network', 'window_kind')
    search_fields = ('subtitle', 'channel_id', 'message_id', 'created_by_discord_id')
    date_hierarchy = 'window_end'
    raw_id_fields = ('network',)
    list_select_related = ('network',)
    readonly_fields = ('created_at', 'updated_at')

class _MixCoverAdminMixin:
    """Shared inspection columns for the two mix types. Surfaces the exact
    image state that drives cover rendering — the stored R2/local key, the
    optional custom URL, and the resolved display_image — so the R2 re-key
    can be eyeballed from the admin."""

    @admin.display(description='Stored key (image_upload)')
    def cover_key(self, obj):
        return obj.image_upload.name or '—'

    @admin.display(description='Custom URL (image_url)')
    def custom_url(self, obj):
        return obj.image_url or '—'

    @admin.display(description='Resolved (display_image)')
    def resolved_image(self, obj):
        url = obj.display_image
        if not url:
            return '—'
        return format_html('<a href="{}" target="_blank" rel="noopener">{}</a>', url, url)


@admin.register(NetworkMix)
class NetworkMixAdmin(_MixCoverAdminMixin, admin.ModelAdmin):
    list_display = ('name', 'network', 'required_tier', 'image_version', 'cover_key', 'custom_url', 'resolved_image')
    list_filter = ('network', 'required_tier')
    search_fields = ('name', 'slug', 'network__name')
    filter_horizontal = ('selected_podcasts',)
    readonly_fields = ('unique_id', 'resolved_image')


@admin.register(UserMix)
class UserMixAdmin(_MixCoverAdminMixin, admin.ModelAdmin):
    list_display = ('name', 'user', 'network', 'is_active', 'image_version', 'cover_key', 'custom_url', 'resolved_image')
    list_filter = ('network', 'is_active')
    search_fields = ('name', 'user__username', 'user__email', 'network__name')
    raw_id_fields = ('user',)
    filter_horizontal = ('selected_podcasts',)
    readonly_fields = ('unique_id', 'last_accessed', 'resolved_image')



@admin.register(EpisodeEditSuggestion)
class EpisodeEditSuggestionAdmin(admin.ModelAdmin):
    list_display = ('episode', 'user', 'status', 'is_first_responder', 'created_at', 'resolved_at')
    list_filter = ('status', 'is_first_responder', 'created_at', 'episode__podcast__network')
    search_fields = ('episode__title', 'user__username', 'user__email')
    readonly_fields = ('created_at', 'resolved_at')
    fieldsets = (
        ('Reference', {
            'fields': ('episode', 'user', 'status', 'is_first_responder')
        }),
        ('Payload Data (JSON)', {
            'fields': ('suggested_data', 'original_data')
        }),
        ('Timestamps', {
            'fields': ('created_at', 'resolved_at')
        }),
    )


@admin.register(EpisodeMatchSuggestion)
class EpisodeMatchSuggestionAdmin(admin.ModelAdmin):
    """Suggested Pairs (Merge Desk review queue) — mainly for inspection and
    the occasional surgical fix (e.g. un-dismissing a pair by flipping status
    back to PENDING, or deleting a bad row so backfill can re-seed it)."""
    list_display = ('id', 'network', 'public_episode', 'private_episode', 'status',
                    'detected_reason', 'last_seen_at', 'resolved_by', 'resolved_at')
    list_filter = ('status', 'detected_reason', 'network')
    search_fields = ('public_episode__title', 'private_episode__title',
                     'pub_guid', 'priv_guid')
    raw_id_fields = ('public_episode', 'private_episode', 'source_podcast',
                     'target_podcast', 'resolved_by')
    readonly_fields = ('created_at', 'last_seen_at')
    list_select_related = ('network', 'public_episode', 'private_episode', 'resolved_by')
    ordering = ('-last_seen_at',)


_LEVEL_COLORS = {
    'DEBUG': '#6c757d',
    'INFO': '#0dcaf0',
    'WARNING': '#ffc107',
    'ERROR': '#dc3545',
    'CRITICAL': '#6f42c1',
}

@admin.register(LogEntry)
class LogEntryAdmin(admin.ModelAdmin):
    list_display = ('created_at', 'level_badge', 'user', 'logger_name', 'module', 'short_message')
    list_filter = ('level', 'user')
    search_fields = ('message', 'logger_name', 'module', 'func_name', 'user__username', 'user__email')
    date_hierarchy = 'created_at'
    readonly_fields = ('level', 'level_no', 'logger_name', 'module', 'func_name', 'lineno', 'message', 'user', 'created_at')
    ordering = ('-created_at',)

    def has_add_permission(self, request):
        return False

    def has_change_permission(self, request, obj=None):
        return False

    def level_badge(self, obj):
        color = _LEVEL_COLORS.get(obj.level, '#6c757d')
        return format_html(
            '<span style="background:{};color:#fff;padding:2px 8px;border-radius:3px;font-size:0.75rem;font-weight:bold;">{}</span>',
            color, obj.level,
        )
    level_badge.short_description = 'Level'

    def short_message(self, obj):
        return obj.message[:120]
    short_message.short_description = 'Message'


_STATUS_COLORS = {
    'pending':    '#6c757d',
    'processing': '#0d6efd',
    'completed':  '#198754',
    'failed':     '#dc3545',
    'awaiting_recovery': '#a855f7',
}

@admin.register(Transcript)
class TranscriptAdmin(admin.ModelAdmin):
    list_display  = ('episode', 'status_badge', 'language', 'whisper_model_used', 'worker', 'retry_count', 'started_at', 'completed_at')
    list_filter   = ('status', TranscriptSourceHostFilter, 'language', 'whisper_model_used', 'worker')
    search_fields = ('episode__title', 'episode__podcast__title', 'source_audio_url', 'error_message')
    readonly_fields = (
        'episode', 'status', 'language',
        'vtt_file', 'json_file', 'srt_file', 'html_file', 'words_json_file',
        'source_audio_url', 'whisper_model_used', 'worker', 'retry_count',
        'requested_at', 'started_at', 'completed_at', 'error_message',
        # Where the R2 objects live. Read-only on purpose: editing it here would not
        # move the objects; `manage.py rekey_transcripts` is what changes it.
        'r2_key_stem', 'header_stamp',
    )
    ordering = ('-requested_at',)
    actions = (
        'requeue_high', 'requeue_default', 'requeue_low',
        'requeue_v3_high', 'requeue_v3_default', 'requeue_v3_low',
    )
    # Adds the "Clear transcription queue" button to the changelist toolbar.
    change_list_template = 'admin/pod_manager/transcript/change_list.html'

    def has_add_permission(self, request):
        return False

    def get_urls(self):
        from django.urls import path
        urls = super().get_urls()
        custom = [
            path(
                'clear-queue/',
                self.admin_site.admin_view(self.clear_queue_view),
                name='pod_manager_transcript_clear_queue',
            ),
        ]
        return custom + urls

    def clear_queue_view(self, request):
        """Confirmation page (GET) + executor (POST) for purging the Celery
        'transcription' queue and deleting every PENDING Transcript row."""
        from django.shortcuts import redirect
        from django.template.response import TemplateResponse

        if not self.has_delete_permission(request):
            from django.core.exceptions import PermissionDenied
            raise PermissionDenied

        if request.method == 'POST':
            from pod_manager.services.transcription import purge_transcription_queue
            result = purge_transcription_queue()
            purged = result['purged']
            purged_str = 'n/a (eager mode)' if purged is None else str(purged)
            self.message_user(
                request,
                f"Cleared transcription queue — purged {purged_str} queued task(s); "
                f"deleted {result['deleted']} pending transcript(s).",
            )
            return redirect('admin:pod_manager_transcript_changelist')

        context = {
            **self.admin_site.each_context(request),
            'title': 'Clear transcription queue',
            'pending_count': Transcript.objects.filter(status=Transcript.Status.PENDING).count(),
            'opts': self.model._meta,
        }
        return TemplateResponse(
            request, 'admin/pod_manager/transcript/clear_queue_confirm.html', context,
        )

    def _requeue(self, request, queryset, level, label, model=None):
        """Reset the selected transcripts to pending and re-dispatch. route_transcription
        maps the level to the right queue + Redis priority band per episode's
        effective model; under eager Celery (IDE) it runs on a thread after commit.

        model, when given, forces that Whisper model for the run (e.g. 'large-v3')
        — passed through to both routing and the task so a heavy model lands on
        the heavy queue and actually runs."""
        from django.conf import settings
        from django.db import transaction
        from django.utils import timezone
        from pod_manager.tasks import transcribe_episode
        from pod_manager.services.transcription import dispatch_transcription, route_transcription

        eager = getattr(settings, 'CELERY_TASK_ALWAYS_EAGER', False)
        task_kwargs = {'model': model} if model else {}
        queued = skipped = 0
        for transcript in queryset.select_related('episode__podcast__network'):
            episode = transcript.episode
            if not episode.audio_url_subscriber:
                skipped += 1
                continue
            transcript.status = Transcript.Status.PENDING
            transcript.error_message = None
            transcript.requested_at = timezone.now()
            transcript.save(update_fields=['status', 'error_message', 'requested_at'])
            if eager:
                dispatch_transcription(episode.id, level=level, **task_kwargs)
            else:
                queue, priority = route_transcription(episode, level=level, model=model)
                transaction.on_commit(
                    lambda eid=episode.id, q=queue, p=priority, kw=task_kwargs:
                    transcribe_episode.apply_async(args=[eid], kwargs=kw, queue=q, priority=p)
                )
            queued += 1

        msg = f"Requeued {queued} transcription(s) at {label} priority."
        if skipped:
            msg += f" Skipped {skipped} with no subscriber audio."
        self.message_user(request, msg)

    @admin.action(description="Requeue transcription — HIGH priority")
    def requeue_high(self, request, queryset):
        self._requeue(request, queryset, 'high', "high")

    @admin.action(description="Requeue transcription — default priority")
    def requeue_default(self, request, queryset):
        self._requeue(request, queryset, 'default', "default")

    @admin.action(description="Requeue transcription — LOW priority")
    def requeue_low(self, request, queryset):
        self._requeue(request, queryset, 'low', "low")

    @admin.action(description="Requeue large-v3 — HIGH priority")
    def requeue_v3_high(self, request, queryset):
        self._requeue(request, queryset, 'high', "large-v3 high", model='large-v3')

    @admin.action(description="Requeue large-v3 — MEDIUM priority")
    def requeue_v3_default(self, request, queryset):
        self._requeue(request, queryset, 'default', "large-v3 medium", model='large-v3')

    @admin.action(description="Requeue large-v3 — LOW priority")
    def requeue_v3_low(self, request, queryset):
        self._requeue(request, queryset, 'low', "large-v3 low", model='large-v3')

    def status_badge(self, obj):
        color = _STATUS_COLORS.get(obj.status, '#6c757d')
        return format_html(
            '<span style="background:{};color:#fff;padding:2px 8px;border-radius:3px;font-size:0.75rem;font-weight:bold;">{}</span>',
            color, obj.get_status_display(),
        )
    status_badge.short_description = 'Status'
    status_badge.admin_order_field = 'status'


@admin.register(R2OrphanedObject)
class R2OrphanedObjectAdmin(admin.ModelAdmin):
    """Read-only view of the R2 orphan deletion-candidate list (GC layer 2 +
    record-on-reversion). The daily cleanup task deletes rows past their
    per-reason retention; this surfaces what's pending."""
    list_display = ('key', 'reason', 'orphaned_at', 'expires_on', 'episode')
    list_filter = ('reason',)
    search_fields = ('key', 'episode__title')
    readonly_fields = ('key', 'reason', 'orphaned_at', 'episode')
    ordering = ('orphaned_at',)

    def has_add_permission(self, request):
        return False

    def expires_on(self, obj):
        from datetime import timedelta
        from django.conf import settings
        if obj.reason == R2OrphanedObject.Reason.MOVE_REKEY:
            days = settings.R2_REKEY_GRACE_DAYS
        elif obj.reason == R2OrphanedObject.Reason.MERGE_SUPERSEDED_TRANSCRIPT:
            days = settings.R2_MERGE_TRANSCRIPT_RETENTION_DAYS
        else:
            days = settings.R2_ORPHAN_RETENTION_DAYS
        return obj.orphaned_at + timedelta(days=days)
    expires_on.short_description = 'Eligible for deletion'