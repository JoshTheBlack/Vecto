"""Copy every podcast's artwork onto R2 (vecto-cdn), from wherever it lives now.

Podcasts show the artwork their feed points at (Podcast.image_url: Megaphone, Libsyn,
WordPress uploads, ...). This downloads each one, converts it to a square RGB JPEG of
at most 3000px (what Apple Podcasts accepts), stores it on R2 at
podcast-art/<network>/<podcast>/v<N>.jpg and serves it from there in the app and the
show's feed. After this, ingest keeps the copy current whenever a feed changes its
artwork.

Skipped: podcasts with custom artwork uploaded in Creator settings (never replaced),
podcasts with no feed artwork, and podcasts already copied from their current feed
URL (unless --force). Artwork smaller than Apple's 1400px minimum is still copied and
listed, so it can be replaced. A failed download changes nothing for that podcast.

Preview by default; --apply copies. Runs inline, one podcast at a time.

    python manage.py mirror_podcast_artwork                    # preview everything
    python manage.py mirror_podcast_artwork --apply
    python manage.py mirror_podcast_artwork --network baldmove --apply
    python manage.py mirror_podcast_artwork --podcast 12 --force --apply
"""

from django.core.management.base import BaseCommand, CommandError

from pod_manager.admin_console.summary import emit_summary
from pod_manager.models import Network, Podcast
from pod_manager.services import podcast_art


class Command(BaseCommand):
    help = ("Copy podcast artwork from its current host onto R2 as Apple-compatible JPEGs, "
            "so the app and feeds serve it from there. Preview unless --apply.")

    def add_arguments(self, parser):
        parser.add_argument('--network', help='Only podcasts in this network (slug).')
        parser.add_argument('--podcast', type=int, help='Only this podcast.')
        parser.add_argument('--force', action='store_true',
                            help='Re-copy artwork already copied from the current feed URL '
                                 '(never touches custom uploads).')
        parser.add_argument('--limit', type=int, help='Copy at most this many (after filtering).')
        parser.add_argument('--apply', action='store_true',
                            help='Copy the artwork (default is a preview that changes nothing).')

    def handle(self, *args, **options):
        qs = Podcast.objects.select_related('network').order_by('network__name', 'title')
        if options['network']:
            if not Network.objects.filter(slug=options['network']).exists():
                raise CommandError(f"No network with slug '{options['network']}'.")
            qs = qs.filter(network__slug=options['network'])
        if options['podcast']:
            qs = qs.filter(pk=options['podcast'])
            if not qs.exists():
                raise CommandError(f"No podcast with ID {options['podcast']}.")

        todo, custom, no_art, current = [], 0, 0, 0
        for podcast in qs:
            reason = podcast_art.needs_mirror(podcast, force=options['force'])
            if reason:
                todo.append((podcast, reason))
            elif podcast.has_custom_image:
                custom += 1
            elif not podcast.image_url:
                no_art += 1
            else:
                current += 1
        if options['limit'] is not None:
            todo = todo[:options['limit']]

        self.stdout.write(f"{len(todo)} podcast(s) to copy; skipped {custom} with custom artwork, "
                          f"{no_art} with no artwork, {current} already on R2.")
        copied = failed = small = 0
        for podcast, reason in todo:
            label = f"#{podcast.pk} {podcast.title} ({podcast.network.name})"
            if not options['apply']:
                self.stdout.write(f"  would copy {label} [{reason}]: {podcast.image_url}")
                continue
            try:
                result = podcast_art.mirror_feed_artwork(podcast.pk, force=options['force'])
            except podcast_art.ArtworkError as exc:
                failed += 1
                self.stdout.write(self.style.ERROR(f"  FAILED {label}: {exc}"))
                continue
            if result['status'] != 'mirrored':
                self.stdout.write(f"  skipped {label}: {result['reason']}")
                continue
            copied += 1
            note = ''
            if result['side'] < podcast_art.APPLE_MIN_SIDE:
                small += 1
                note = self.style.WARNING(f"  (only {result['side']}px; Apple needs {podcast_art.APPLE_MIN_SIDE})")
            self.stdout.write(f"  copied {label}: {result['side']}px{note}")

        if options['apply']:
            self.stdout.write(self.style.SUCCESS(
                f"\nCopied {copied}, failed {failed}; {small} below Apple's minimum size."))
        else:
            self.stdout.write(self.style.SUCCESS('\nPreview only: re-run with --apply to copy.'))
        emit_summary(self.stdout, {
            'mode': 'apply' if options['apply'] else 'preview', 'selected': len(todo),
            'copied': copied, 'failed': failed, 'below_apple_min': small,
            'skipped_custom': custom, 'skipped_no_art': no_art, 'already_on_r2': current,
        })
