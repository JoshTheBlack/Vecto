"""List every episode whose private audio is still on the dead S3 bucket, by feed.

An episode counts as unrecovered when its subscriber (private) URL still points at
s3.amazonaws.com and it has no R2 mirror: GDrive recovery rewrites the subscriber
URL, and an R2 mirror is served in place of S3, so either one means the audio is
back. Each episode is printed under its feed with its id, publish date, title, the
S3 filename and the full S3 URL. Read-only, so it takes no --apply/--yes flag.

    python manage.py s3_unrecovered_report
    python manage.py s3_unrecovered_report --network=baldmove
    python manage.py s3_unrecovered_report --podcast=watchmen --include-mirrored
    python manage.py s3_unrecovered_report --csv
"""

import csv
import os
from urllib.parse import unquote, urlparse

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db.models import Q

from pod_manager.admin_console.summary import emit_summary
from pod_manager.models import Episode, Network, Podcast

CSV_NAME = 's3_unrecovered_episodes.csv'


def s3_filename(url):
    """The object's file name: the last path segment of the URL, percent-decoded."""
    path = urlparse(url or '').path.rstrip('/')
    return unquote(path.rsplit('/', 1)[-1]) if path else ''


def _has_mirror(episode):
    return bool(episode.r2_url)


class Command(BaseCommand):
    help = ("List the episodes whose private audio is still on S3 and not yet recovered, "
            "grouped by feed, with each episode's title, S3 filename and URL.")

    def add_arguments(self, parser):
        parser.add_argument('--network', help='Only feeds in this network (slug).')
        parser.add_argument('--podcast', help='Only this feed (slug).')
        parser.add_argument('--include-mirrored', action='store_true',
                            help='Also list S3 episodes that already have an R2 mirror '
                                 '(marked [R2]); they are left out by default.')
        parser.add_argument('--csv', action='store_true',
                            help=f'Also write the list to {CSV_NAME} in the media folder.')

    def handle(self, *args, **options):
        qs = (Episode.objects
              .filter(audio_url_subscriber__icontains=Episode.AUDIO_HOST_S3)
              .select_related('podcast', 'podcast__network')
              .order_by('podcast__title', 'podcast_id', 'pub_date', 'id'))
        if options['network']:
            if not Network.objects.filter(slug=options['network']).exists():
                raise CommandError(f"No network with slug '{options['network']}'.")
            qs = qs.filter(podcast__network__slug=options['network'])
        if options['podcast']:
            if not Podcast.objects.filter(slug=options['podcast']).exists():
                raise CommandError(f"No podcast with slug '{options['podcast']}'.")
            qs = qs.filter(podcast__slug=options['podcast'])

        mirrored_total = qs.exclude(Q(r2_url__isnull=True) | Q(r2_url='')).count()
        if not options['include_mirrored']:
            qs = qs.filter(Q(r2_url__isnull=True) | Q(r2_url=''))
        episodes = list(qs)

        feeds = {}
        for ep in episodes:
            feeds.setdefault(ep.podcast_id, (ep.podcast, []))[1].append(ep)

        if not episodes:
            self.stdout.write(self.style.SUCCESS('No unrecovered S3 episodes found.'))
        for podcast, eps in feeds.values():
            self.stdout.write(self.style.MIGRATE_HEADING(
                f'\n{podcast.title}  ({podcast.network.name}, {podcast.slug}): '
                f'{len(eps)} episode(s)'))
            for ep in eps:
                mark = ' [R2]' if _has_mirror(ep) else ''
                date = ep.pub_date.date().isoformat() if ep.pub_date else '----------'
                self.stdout.write(f'  #{ep.id}  {date}  {ep.title}{mark}')
                self.stdout.write(f'      file: {s3_filename(ep.audio_url_subscriber)}')
                self.stdout.write(f'      url:  {ep.audio_url_subscriber}')

        unrecovered = sum(1 for ep in episodes if not _has_mirror(ep))
        note = ('' if options['include_mirrored']
                else f' ({mirrored_total} more on S3 already have an R2 mirror; '
                     f'--include-mirrored lists them)' if mirrored_total else '')
        self.stdout.write(self.style.SUCCESS(
            f'\n{unrecovered} unrecovered S3 episode(s) across {len(feeds)} feed(s){note}.'))

        csv_path = None
        if options['csv'] and episodes:
            csv_path = self._write_csv(episodes)
            self.stdout.write(f'CSV written to {csv_path}')

        emit_summary(self.stdout, {
            'feeds': len(feeds), 'unrecovered': unrecovered,
            'mirrored_on_s3': mirrored_total, 'listed': len(episodes),
            **({'csv': CSV_NAME} if csv_path else {}),
        })

    @staticmethod
    def _write_csv(episodes):
        os.makedirs(settings.MEDIA_ROOT, exist_ok=True)
        path = os.path.join(settings.MEDIA_ROOT, CSV_NAME)
        with open(path, 'w', newline='', encoding='utf-8') as fh:
            writer = csv.writer(fh)
            writer.writerow(['Network', 'Podcast', 'Podcast Slug', 'Episode ID', 'Pub Date',
                             'Episode Title', 'S3 Filename', 'S3 URL', 'R2 Mirror'])
            for ep in episodes:
                podcast = ep.podcast
                writer.writerow([
                    podcast.network.name, podcast.title, podcast.slug, ep.id,
                    ep.pub_date.date().isoformat() if ep.pub_date else '',
                    ep.title, s3_filename(ep.audio_url_subscriber),
                    ep.audio_url_subscriber, ep.r2_url or '',
                ])
        return path
