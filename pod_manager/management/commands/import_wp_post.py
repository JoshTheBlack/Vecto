"""Import one baldmove.com post as an episode, with or without audio.

For back-catalogue posts whose audio is gone from the website (and so were skipped by
crawl_by_id): the episode is created from the post itself so its audio can be attached
afterwards with "Upload Audio File" on the episode's edit page. Give the post as a
WordPress post ID or as its URL (permalink or ?p= link). Title, description, tags,
link and the exact publish time come from the site's public WordPress API.

The episode goes into the podcast you choose, as a draft (so an episode with no audio
never reaches a feed) unless --publish is given, and is pinned to that podcast so feed
ingest never moves it. Its private GUID is https://baldmove.com/?p=<id>, the same as
crawl_by_id uses, and a post that already has an episode is left alone. If the post
has a download link the crawler would recognise, it is used as the episode's audio.

Preview by default; --apply creates the episode.

    python manage.py import_wp_post 24581 --podcast 12
    python manage.py import_wp_post https://baldmove.com/direct/quentin-tarantino-reservoir-dogs/ --podcast 12 --apply
    python manage.py import_wp_post 24581 --podcast 12 --apply --publish
"""

import html
import re
from datetime import datetime, timezone as dt_timezone
from urllib.parse import parse_qs, urlparse

import requests
from bs4 import BeautifulSoup
from django.core.management.base import BaseCommand, CommandError
from django.db.models import Q
from django.utils import timezone

from pod_manager.admin_console.summary import emit_summary
from pod_manager.ingesters.default import clean_html_description
from pod_manager.models import Episode, Podcast

SITE = 'https://baldmove.com'
API = f'{SITE}/wp-json/wp/v2/posts'
USER_AGENT = 'VectoImport/1.0'
TIMEOUT = 20


def guid_for(post_id):
    return f'{SITE}/?p={post_id}'


def get_json(url, params=None):
    """GET a WordPress API URL; returns (status, parsed JSON or None)."""
    resp = requests.get(url, params=params, timeout=TIMEOUT, headers={'User-Agent': USER_AGENT})
    try:
        body = resp.json()
    except ValueError:
        body = None
    return resp.status_code, body


def parse_post_ref(ref):
    """('id', int) for a post ID or ?p= link, ('slug', str) for a permalink."""
    ref = (ref or '').strip()
    if ref.isdigit():
        return 'id', int(ref)
    parsed = urlparse(ref)
    host = (parsed.hostname or '').lower()
    if parsed.scheme not in ('http', 'https') or not (host == 'baldmove.com' or host.endswith('.baldmove.com')):
        raise CommandError(f"'{ref}' is neither a post ID nor a baldmove.com URL.")
    post_ids = parse_qs(parsed.query).get('p', [])
    if post_ids and post_ids[0].isdigit():
        return 'id', int(post_ids[0])
    slug = parsed.path.rstrip('/').rsplit('/', 1)[-1]
    if not slug:
        raise CommandError(f"Can't find a post slug in '{ref}'.")
    return 'slug', slug


def fetch_post(ref):
    """The post's API record (with embedded terms) for an ID or URL."""
    kind, value = parse_post_ref(ref)
    try:
        if kind == 'id':
            status, post = get_json(f'{API}/{value}', {'_embed': 'wp:term'})
            if status == 404:
                raise CommandError(f'No published post with ID {value} on {SITE}.')
        else:
            status, posts = get_json(API, {'slug': value, '_embed': 'wp:term'})
            if status == 200 and isinstance(posts, list):
                # A slug is unique per post type; prefer the one whose link is the URL given.
                wanted = ref.strip().rstrip('/')
                post = next((p for p in posts if p.get('link', '').rstrip('/') == wanted),
                            posts[0] if posts else None)
                if post is None:
                    raise CommandError(f"No published post with slug '{value}' on {SITE}.")
            else:
                post = None
    except requests.RequestException as exc:
        raise CommandError(f'Could not reach {SITE}: {exc}') from exc
    if status != 200 or not isinstance(post, dict) or 'id' not in post:
        raise CommandError(f'{SITE} answered HTTP {status} for {ref}.')
    return post


def find_audio(content_html):
    """An audio URL in the post body, found the same ways crawl_by_id looks: a
    PowerPress download link, an <audio><source>, or a link ending in .mp3."""
    soup = BeautifulSoup(content_html or '', 'html.parser')
    tag = soup.select_one('.powerpress_links_mp3 a.powerpress_link_d')
    if tag and tag.get('href'):
        return tag['href']
    source = soup.select_one('audio source')
    if source and source.get('src'):
        return source['src']
    link = soup.find('a', href=re.compile(r'\.mp3(\?.*)?$'))
    return link['href'] if link else ''


def episode_fields(post, podcast):
    """Episode field values for a WordPress API post record."""
    content = (post.get('content') or {}).get('rendered', '')
    tags = [term.get('name') for group in (post.get('_embedded') or {}).get('wp:term', [])
            for term in group if term.get('taxonomy') == 'post_tag' and term.get('name')]
    date_gmt = post.get('date_gmt') or post.get('date')
    pub_date = datetime.fromisoformat(date_gmt).replace(tzinfo=dt_timezone.utc) if date_gmt \
        else timezone.now()
    return {
        'title': html.unescape((post.get('title') or {}).get('rendered', '')).strip()
                 or f"Post {post['id']}",
        'raw_description': content,
        'clean_description': clean_html_description(content, podcast.network),
        'pub_date': pub_date,
        'link': post.get('link') or guid_for(post['id']),
        'tags': [html.unescape(t) for t in tags],
        'guid_private': guid_for(post['id']),
        'audio_url_subscriber': find_audio(content) or None,
    }


def existing_episode(post):
    """An episode already made from this post: same ?p= GUID (either slot,
    http or https) or the same permalink."""
    post_id = post['id']
    guids = {guid_for(post_id), f'http://baldmove.com/?p={post_id}'}
    link = (post.get('link') or '').rstrip('/')
    match = Q(guid_private__in=guids) | Q(guid_public__in=guids)
    if link:
        match |= Q(link__in=[link, f'{link}/'])
    return Episode.objects.filter(match).select_related('podcast').first()


class Command(BaseCommand):
    help = ("Import one baldmove.com post (by post ID or URL) as an episode of the chosen "
            "podcast, even when the post has no audio, so audio can be attached afterwards.")

    def add_arguments(self, parser):
        parser.add_argument('post', help='WordPress post ID (e.g. 24581) or the post URL.')
        parser.add_argument('--podcast', type=int, required=True,
                            help='The podcast to add the episode to.')
        parser.add_argument('--publish', action='store_true',
                            help='Publish the episode now (default is a draft, kept out of feeds).')
        parser.add_argument('--apply', action='store_true',
                            help='Create the episode (default is a preview that saves nothing).')

    def handle(self, *args, **options):
        try:
            podcast = Podcast.objects.select_related('network').get(pk=options['podcast'])
        except Podcast.DoesNotExist:
            raise CommandError(f"No podcast with ID {options['podcast']}.")

        post = fetch_post(options['post'])
        fields = episode_fields(post, podcast)

        self.stdout.write(f"Post {post['id']}: {fields['title']}")
        self.stdout.write(f"  link:      {fields['link']}")
        self.stdout.write(f"  published: {fields['pub_date']:%Y-%m-%d %H:%M} UTC")
        self.stdout.write(f"  tags:      {', '.join(fields['tags']) or '(none)'}")
        self.stdout.write(f"  audio:     {fields['audio_url_subscriber'] or '(none on the post)'}")
        self.stdout.write(f"  into:      {podcast.title} ({podcast.network.name}), "
                          f"{'published' if options['publish'] else 'draft'}")

        existing = existing_episode(post)
        if existing:
            self.stdout.write(self.style.WARNING(
                f"Already imported as episode {existing.id} in '{existing.podcast.title}': "
                f"{existing.title}. Nothing to do."))
            emit_summary(self.stdout, {'post': post['id'], 'status': 'exists',
                                       'episode': existing.id})
            return

        if not options['apply']:
            self.stdout.write(self.style.SUCCESS('Preview only: re-run with --apply to create it.'))
            emit_summary(self.stdout, {'post': post['id'], 'status': 'preview'})
            return

        episode = Episode.objects.create(
            podcast=podcast,
            podcast_pinned_at=timezone.now(),
            is_published=options['publish'],
            match_reason='wp_post_import',
            **fields,
        )
        self.stdout.write(self.style.SUCCESS(
            f"Created episode {episode.id} in '{podcast.title}'"
            f"{'' if fields['audio_url_subscriber'] else '; attach audio with Upload Audio File on its edit page'}."))
        emit_summary(self.stdout, {'post': post['id'], 'status': 'created', 'episode': episode.id,
                                   'has_audio': bool(fields['audio_url_subscriber'])})
