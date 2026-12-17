import logging
import math

import discord
from discord import app_commands
from discord.ext import commands
from asgiref.sync import sync_to_async
from django.conf import settings
from django.core.management.base import BaseCommand
from django.db.models import Q

# Schedule rendering + window logic lives in a service so the Celery worker can
# re-render live posts without importing the bot daemon (discord.ext.commands).
from pod_manager.services.discord_schedule import (
    _base_url,
    resolve_window,
    build_schedule,
    render_schedule_embed,
    render_schedule_png,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------
# INTERACTIVE PAGINATION UI
# ---------------------------------------------------------
class S3Paginator(discord.ui.View):
    def __init__(self, query: str, data: list):
        super().__init__(timeout=300)
        self.query = query
        self.data = data
        self.current_page = 0
        self.per_page = 10
        self.total_pages = math.ceil(len(data) / self.per_page)
        self.update_buttons()

    def create_embed(self):
        embed = discord.Embed(
            title=f"S3 Recovery Search: '{self.query}'",
            description=f"Found **{len(self.data)}** episodes hosted on S3.",
            color=discord.Color.red(),
        )
        start = self.current_page * self.per_page
        for item in self.data[start:start + self.per_page]:
            embed.add_field(name=item['title'], value=f"[View on {item['network']}]({item['url']})", inline=False)
        embed.set_footer(text=f"Page {self.current_page + 1} of {self.total_pages}")
        return embed

    def update_buttons(self):
        self.prev_button.disabled = self.current_page == 0
        self.next_button.disabled = self.current_page >= self.total_pages - 1

    @discord.ui.button(label="◀ Previous", style=discord.ButtonStyle.secondary, custom_id="prev")
    async def prev_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.current_page -= 1
        self.update_buttons()
        await interaction.response.edit_message(embed=self.create_embed(), view=self)

    @discord.ui.button(label="Next ▶", style=discord.ButtonStyle.primary, custom_id="next")
    async def next_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.current_page += 1
        self.update_buttons()
        await interaction.response.edit_message(embed=self.create_embed(), view=self)

    @discord.ui.button(label="✖ Dismiss", style=discord.ButtonStyle.danger, custom_id="close")
    async def close_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.stop()
        try:
            await interaction.message.delete()
        except (discord.errors.Forbidden, discord.errors.NotFound):
            await interaction.response.edit_message(content="*(dismissed)*", embed=None, view=None)


# ---------------------------------------------------------
# MAIN BOT COMMAND
# ---------------------------------------------------------
class Command(BaseCommand):
    help = 'Starts the Vecto Discord Bot Daemon with Slash Commands'

    def handle(self, *args, **options):
        from pod_manager.models import (
            Episode, LiveSchedulePost, Network, NetworkMembership, NetworkMix,
            PatronProfile, Podcast, UserMix,
        )

        bot_token = settings.DISCORD_BOT_TOKEN
        if not bot_token:
            logger.error("CRITICAL: DISCORD_BOT_TOKEN is not set. Exiting.")
            return

        intents = discord.Intents.default()
        intents.message_content = True
        bot = commands.Bot(command_prefix="!", intents=intents)

        @bot.event
        async def on_ready():
            logger.info("=======================================================")
            logger.info(f"[VECTO BOT] Connected as {bot.user} (ID: {bot.user.id})")
            try:
                synced = await bot.tree.sync()
                logger.info(f"Synced {len(synced)} slash command(s) globally.")
            except Exception as e:
                logger.error(f"Failed to sync slash commands: {e}")
            await _sync_bot_avatar(bot)
            logger.info("=======================================================")

        async def _sync_bot_avatar(bot):
            """Set the bot's avatar to the configured network's guild icon.
            Uses the same Network.discord_server_id source as the Celery task
            so both paths stay consistent."""
            @sync_to_async
            def get_configured_guild_id():
                from pod_manager.models import Network
                network = Network.objects.exclude(
                    discord_server_id__isnull=True
                ).exclude(discord_server_id__exact='').first()
                return int(network.discord_server_id) if network else None

            guild_id = await get_configured_guild_id()
            if not guild_id:
                logger.info("[VECTO BOT] No network with a Discord server ID configured, skipping avatar sync.")
                return

            guild = bot.get_guild(guild_id)
            if not guild or not guild.icon:
                logger.info(f"[VECTO BOT] Guild {guild_id} not found or has no icon, skipping avatar sync.")
                return

            icon_hash = guild.icon.key
            if bot.user.avatar and bot.user.avatar.key == icon_hash:
                logger.info(f"[VECTO BOT] Avatar already matches guild icon ({icon_hash[:8]}…), skipping upload.")
                return

            try:
                avatar_bytes = await guild.icon.read()
                await bot.user.edit(avatar=avatar_bytes)
                logger.info(f"[VECTO BOT] Avatar updated to match '{guild.name}' server icon.")
            except discord.errors.HTTPException as e:
                logger.warning(f"[VECTO BOT] Avatar update failed (rate-limited or forbidden): {e}")

        @bot.tree.error
        async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
            if isinstance(error, app_commands.MissingPermissions):
                await interaction.response.send_message(
                    "You need the **Manage Server** permission to use this command.", ephemeral=True
                )
            else:
                logger.error(f"Unhandled slash command error: {error}", exc_info=True)
                if not interaction.response.is_done():
                    await interaction.response.send_message("An unexpected error occurred.", ephemeral=True)

        # ── /search ───────────────────────────────────────────────────────────
        @bot.tree.command(name="search", description="Search the Vecto database for a podcast episode.")
        @app_commands.describe(
            query="The search term",
            search_by="Field to search in (default: Title)",
            podcast="Optional: filter by a specific podcast title",
            count="Number of results to return (1–10, default 5)",
        )
        @app_commands.choices(search_by=[
            app_commands.Choice(name="Title",       value="title"),
            app_commands.Choice(name="Description", value="description"),
            app_commands.Choice(name="Tags",        value="tags"),
        ])
        async def search_episode(
            interaction: discord.Interaction,
            query: str,
            search_by: app_commands.Choice[str] = None,
            podcast: str = None,
            count: int = 5,
        ):
            await interaction.response.defer()
            count = max(1, min(count, 10))

            @sync_to_async
            def do_search():
                networks = Network.objects.filter(discord_server_id=str(interaction.guild_id))
                if not networks.exists():
                    return None
                qs = Episode.objects.filter(
                    podcast__network__in=networks
                ).select_related('podcast', 'podcast__network')
                if podcast:
                    qs = qs.filter(podcast__title__icontains=podcast)
                field = search_by.value if search_by else "title"
                if field == "title":
                    qs = qs.filter(title__icontains=query)
                elif field == "description":
                    qs = qs.filter(clean_description__icontains=query)
                elif field == "tags":
                    qs = qs.filter(tags__icontains=query)
                return list(qs[:count])

            results = await do_search()
            if results is None:
                await interaction.followup.send("This Discord server is not linked to any Vecto Network.", ephemeral=True)
                return
            if not results:
                await interaction.followup.send(f"No results found for **'{query}'**.")
                return

            embed = discord.Embed(title=f"Search Results for '{query}'", color=discord.Color.gold())
            if results[0].podcast and results[0].podcast.display_image:
                embed.set_thumbnail(url=results[0].podcast.display_image)
            for ep in results:
                network = ep.podcast.network
                embed.add_field(
                    name=ep.title[:250],
                    value=f"[Listen on {network.name}]({_base_url(network)}/episode/{ep.id}/)",
                    inline=False,
                )
            await interaction.followup.send(embed=embed)

        # ── /mystats ──────────────────────────────────────────────────────────
        @bot.tree.command(name="mystats", description="View your private Vecto profile stats.")
        async def my_stats(interaction: discord.Interaction):
            await interaction.response.defer(ephemeral=True)

            @sync_to_async
            def get_stats():
                membership = (
                    NetworkMembership.objects
                    .filter(
                        user__patron_profile__discord_id=str(interaction.user.id),
                        network__discord_server_id=str(interaction.guild_id),
                    )
                    .select_related('user__patron_profile')
                    .first()
                )
                if not membership:
                    return None
                total_approved = (
                    (membership.edits_title or 0) +
                    (membership.edits_chapters or 0) +
                    (membership.edits_tags or 0) +
                    (membership.edits_descriptions or 0)
                )
                return membership, total_approved

            result = await get_stats()
            if not result:
                await interaction.followup.send(
                    "I couldn't find a linked Vecto account for this server. Please log in via the website.",
                    ephemeral=True,
                )
                return

            membership, total_approved = result
            level, rank = 1, "Initiate"
            if   total_approved >= 1000: level, rank = 5, "Keeper of the Tome"
            elif total_approved >= 500:  level, rank = 4, "Grand Archivist"
            elif total_approved >= 100:  level, rank = 3, "Archivist"
            elif total_approved >= 25:   level, rank = 2, "Scout"

            embed = discord.Embed(
                title=f"{interaction.user.display_name}'s Vecto Profile",
                color=discord.Color.blue(),
            )
            embed.set_thumbnail(url=membership.discord_image_url or interaction.user.display_avatar.url)
            embed.add_field(name="Guild Rank",  value=f"Level {level} — {rank}", inline=False)
            embed.add_field(name="Trust Score", value=str(membership.trust_score), inline=True)
            embed.add_field(name="Total Edits", value=str(total_approved),         inline=True)
            if membership.last_active_date:
                embed.add_field(name="Last Active", value=str(membership.last_active_date), inline=True)
            profile = getattr(membership.user, 'patron_profile', None)
            if profile and profile.last_play_week:
                embed.add_field(name="Last Active Week", value=str(profile.last_play_week), inline=True)

            await interaction.followup.send(embed=embed, ephemeral=True)

        # ── /s3 ───────────────────────────────────────────────────────────────
        @bot.tree.command(name="s3", description="[Admin] S3 Recovery Tool: search episodes or view stats.")
        @app_commands.describe(
            action="Choose between searching episodes or getting stats",
            query="Optional: episode title to search for (Search mode only)",
            podcast="Optional: filter by a specific podcast title",
        )
        @app_commands.choices(action=[
            app_commands.Choice(name="Search Episodes", value="search"),
            app_commands.Choice(name="View Stats",      value="stats"),
        ])
        @app_commands.checks.has_permissions(manage_guild=True)
        async def s3_command(
            interaction: discord.Interaction,
            action: app_commands.Choice[str],
            query: str = None,
            podcast: str = None,
        ):
            await interaction.response.defer()

            @sync_to_async
            def do_s3_stats():
                from django.db.models import Count
                networks = Network.objects.filter(discord_server_id=str(interaction.guild_id))
                if not networks.exists():
                    return None
                qs = Episode.objects.filter(
                    Q(podcast__network__in=networks),
                    Q(audio_url_public__icontains='s3') | Q(audio_url_subscriber__icontains='s3'),
                )
                if podcast:
                    qs = qs.filter(podcast__title__icontains=podcast)
                    return list(qs.values('podcast__title').annotate(count=Count('id')).order_by('-count'))
                return qs.count()

            @sync_to_async
            def do_s3_search():
                networks = Network.objects.filter(discord_server_id=str(interaction.guild_id))
                if not networks.exists():
                    return None
                qs = Episode.objects.filter(
                    Q(podcast__network__in=networks),
                    Q(audio_url_public__icontains='s3') | Q(audio_url_subscriber__icontains='s3'),
                ).select_related('podcast', 'podcast__network')
                if podcast:
                    qs = qs.filter(podcast__title__icontains=podcast)
                if query:
                    qs = qs.filter(title__icontains=query)
                data = []
                for ep in qs[:500]:
                    network = ep.podcast.network
                    data.append({
                        "title":   ep.title[:250],
                        "url":     f"{_base_url(network)}/episode/{ep.id}/",
                        "network": network.name,
                    })
                return data

            if action.value == "stats":
                result = await do_s3_stats()
                if result is None:
                    await interaction.followup.send("This server is not linked to any Vecto Network.", ephemeral=True)
                    return
                embed = discord.Embed(title="S3 Recovery Stats", color=discord.Color.blue())
                if podcast:
                    embed.description = (
                        "\n".join(f"**{r['count']}** episodes in **{r['podcast__title']}**" for r in result)
                        if result else f"No S3-hosted episodes found for **'{podcast}'**."
                    )[:4096]
                else:
                    embed.description = f"**{result}** episodes found hosted on S3."
                await interaction.followup.send(embed=embed)

            elif action.value == "search":
                results = await do_s3_search()
                if results is None:
                    await interaction.followup.send("This server is not linked to any Vecto Network.", ephemeral=True)
                    return
                if not results:
                    msg = "No S3-hosted episodes found"
                    if podcast: msg += f" for **'{podcast}'**"
                    if query:   msg += f" matching **'{query}'**"
                    await interaction.followup.send(msg + ".")
                    return
                label = f"Search: '{query}'" if query else "All Episodes"
                if podcast: label += f" | Podcast: '{podcast}'"
                view = S3Paginator(label, results)
                await interaction.followup.send(embed=view.create_embed(), view=view)

        # ── /recent ───────────────────────────────────────────────────────────
        @bot.tree.command(name="recent", description="Show the most recently published episodes for this network.")
        @app_commands.describe(count="Number of episodes to show (1–10, default 5)")
        async def recent_episodes(interaction: discord.Interaction, count: int = 5):
            await interaction.response.defer()
            count = max(1, min(count, 10))

            @sync_to_async
            def get_recent():
                networks = Network.objects.filter(discord_server_id=str(interaction.guild_id))
                if not networks.exists():
                    return None
                return list(
                    Episode.objects
                    .filter(podcast__network__in=networks)
                    .select_related('podcast', 'podcast__network')
                    .order_by('-pub_date')[:count]
                )

            results = await get_recent()
            if results is None:
                await interaction.followup.send("This server is not linked to any Vecto Network.", ephemeral=True)
                return
            if not results:
                await interaction.followup.send("No episodes found for this network.")
                return

            embed = discord.Embed(title="Recently Published Episodes", color=discord.Color.green())
            for ep in results:
                network = ep.podcast.network
                date_str = ep.pub_date.strftime("%b %d, %Y") if ep.pub_date else "Unknown date"
                embed.add_field(
                    name=ep.title[:250],
                    value=f"{ep.podcast.title} — {date_str}\n[Listen]({_base_url(network)}/episode/{ep.id}/)",
                    inline=False,
                )
            await interaction.followup.send(embed=embed)

        # ── /myfeed ───────────────────────────────────────────────────────────
        @bot.tree.command(name="myfeed", description="Get your private feed URL for a podcast or mix (only visible to you).")
        @app_commands.describe(
            search="Name of the podcast or mix to search for",
            feed_type="Type of feed (default: Podcast)",
        )
        @app_commands.choices(feed_type=[
            app_commands.Choice(name="Podcast",     value="podcast"),
            app_commands.Choice(name="Super Mix",   value="supermix"),
            app_commands.Choice(name="Private Mix", value="privatemix"),
        ])
        async def my_feed(
            interaction: discord.Interaction,
            search: str,
            feed_type: app_commands.Choice[str] = None,
        ):
            await interaction.response.defer(ephemeral=True)
            ftype = feed_type.value if feed_type else "podcast"

            @sync_to_async
            def get_feeds():
                profile = PatronProfile.objects.filter(
                    discord_id=str(interaction.user.id)
                ).select_related('user').first()
                if not profile:
                    return None, []

                token = str(profile.feed_token)
                feeds = []

                if ftype == "podcast":
                    networks = Network.objects.filter(discord_server_id=str(interaction.guild_id))
                    for p in Podcast.objects.filter(network__in=networks, title__icontains=search).select_related('network'):
                        feeds.append((p.title, f"{_base_url(p.network)}/feed/?auth={token}&show={p.slug}"))

                elif ftype == "supermix":
                    networks = Network.objects.filter(discord_server_id=str(interaction.guild_id))
                    for m in NetworkMix.objects.filter(network__in=networks, name__icontains=search).select_related('network'):
                        feeds.append((m.name, f"{_base_url(m.network)}/feed/{m.network.slug}/mix/{m.slug}/?auth={token}"))

                elif ftype == "privatemix":
                    for m in UserMix.objects.filter(user=profile.user, name__icontains=search).select_related('network'):
                        feeds.append((m.name, f"{_base_url(m.network)}/feed/mix/{m.unique_id}?auth={token}"))

                return profile, feeds

            profile, feeds = await get_feeds()
            if profile is None:
                await interaction.followup.send(
                    "No linked Vecto account found. Please log in via the website first.",
                    ephemeral=True,
                )
                return
            if not feeds:
                type_label = {"podcast": "podcasts", "supermix": "super mixes", "privatemix": "private mixes"}.get(ftype, "feeds")
                await interaction.followup.send(
                    f"No {type_label} found matching **'{search}'**.", ephemeral=True
                )
                return

            lines = [f"**{name}**\n```{url}```" for name, url in feeds]
            header = f"Your private feed{'s' if len(feeds) > 1 else ''} matching **'{search}'**:\n\n"
            content = header + "\n".join(lines)
            if len(content) > 2000:
                content = content[:1990] + "\n*(truncated)*"
            await interaction.followup.send(content, ephemeral=True)

        # ── /getfeed ──────────────────────────────────────────────────────────
        @bot.tree.command(name="getfeed", description="Get the public feed URL for a podcast.")
        @app_commands.describe(search="Name of the podcast to search for")
        async def get_feed(interaction: discord.Interaction, search: str):
            await interaction.response.defer()

            @sync_to_async
            def find_feeds():
                networks = Network.objects.filter(discord_server_id=str(interaction.guild_id))
                if not networks.exists():
                    return None
                feeds = []
                for p in Podcast.objects.filter(network__in=networks, title__icontains=search).select_related('network'):
                    # Prefer public_feed_url (e.g. Megaphone) when set; fall back to Vecto-generated feed.
                    if p.public_feed_url:
                        feeds.append((p.title, p.public_feed_url, True))
                    else:
                        feeds.append((p.title, f"{_base_url(p.network)}/public/feed/{p.slug}/", False))
                return feeds

            feeds = await find_feeds()
            if feeds is None:
                await interaction.followup.send("This server is not linked to any Vecto Network.", ephemeral=True)
                return
            if not feeds:
                await interaction.followup.send(f"No public podcasts found matching **'{search}'**.")
                return

            embed = discord.Embed(
                title=f"Public Feeds matching '{search}'",
                color=discord.Color.blurple(),
            )
            for title, url, is_external in feeds:
                source = "External Feed" if is_external else "Vecto Feed"
                embed.add_field(name=f"{title}  ·  {source}", value=f"`{url}`", inline=False)
            await interaction.followup.send(embed=embed)

        # ── /schedule ─────────────────────────────────────────────────────────
        @bot.tree.command(name="schedule", description="Post this network's release schedule (List view).")
        @app_commands.describe(
            window="This week, or a custom previous/next range (default: This week)",
            week_start="First day of the week (This-week mode; default Sunday)",
            previous_days="Custom-range mode: days back to include (0–90, default 0)",
            next_days="Custom-range mode: days ahead to include (1–90, default 7)",
            style="Rich embed (default) or a rendered PNG of the list view",
            live="Auto-update the embed as episodes publish (Manage Channels only; embed only)",
        )
        @app_commands.choices(
            window=[
                app_commands.Choice(name="This week",    value="week"),
                app_commands.Choice(name="Custom range", value="range"),
            ],
            week_start=[
                app_commands.Choice(name="Sunday",    value="sunday"),
                app_commands.Choice(name="Monday",    value="monday"),
                app_commands.Choice(name="Tuesday",   value="tuesday"),
                app_commands.Choice(name="Wednesday", value="wednesday"),
                app_commands.Choice(name="Thursday",  value="thursday"),
                app_commands.Choice(name="Friday",    value="friday"),
                app_commands.Choice(name="Saturday",  value="saturday"),
            ],
            style=[
                app_commands.Choice(name="Embed (rich text)", value="embed"),
                app_commands.Choice(name="Image (PNG)",       value="image"),
            ],
        )
        async def schedule_command(
            interaction: discord.Interaction,
            window: app_commands.Choice[str] = None,
            week_start: app_commands.Choice[str] = None,
            previous_days: int = 0,
            next_days: int = 7,
            style: app_commands.Choice[str] = None,
            live: bool = False,
        ):
            await interaction.response.defer()
            mode = style.value if style else "embed"
            kind = window.value if window else "week"
            wstart = week_start.value if week_start else "sunday"

            # Live auto-update is embed-only (an uploaded image can't be edited
            # in place) and gated to Manage Channels — effectively a hidden,
            # privileged option since normal users can't turn it on.
            if live:
                perms = getattr(interaction.user, "guild_permissions", None)
                if not (perms and perms.manage_channels):
                    await interaction.followup.send(
                        "A live-updating schedule requires the **Manage Channels** permission.",
                        ephemeral=True)
                    return
                if mode == "image":
                    await interaction.followup.send(
                        "Live updates only work with the **Embed** style — an uploaded image "
                        "can't be edited in place. Re-run without the Image option.",
                        ephemeral=True)
                    return

            win = resolve_window(
                kind, week_start=wstart, previous_days=previous_days, next_days=next_days)

            @sync_to_async
            def gather():
                network = Network.objects.filter(discord_server_id=str(interaction.guild_id)).first()
                if not network:
                    return None, None
                # Render inside the sync context so ORM rows are fully evaluated.
                groups = build_schedule(network, win["start"], win["end"])
                if mode == "image":
                    return network, render_schedule_png(network, groups, win["subtitle"])
                return network, render_schedule_embed(network, groups, win["subtitle"], live=live)

            network, payload = await gather()
            if network is None:
                await interaction.followup.send(
                    "This Discord server is not linked to any Vecto Network.", ephemeral=True)
                return

            if mode == "image":
                await interaction.followup.send(
                    content=f"**{network.name}** — release schedule · {win['subtitle']}",
                    file=discord.File(payload, filename="schedule.png"))
                return

            msg = await interaction.followup.send(embed=payload)

            if live:
                @sync_to_async
                def register_live():
                    LiveSchedulePost.objects.create(
                        network=network,
                        channel_id=str(interaction.channel_id),
                        message_id=str(msg.id),
                        guild_id=str(interaction.guild_id or ""),
                        window_kind=win["kind"],
                        window_start=win["start"],
                        window_end=win["end"],
                        subtitle=win["subtitle"],
                        created_by_discord_id=str(interaction.user.id),
                    )
                await register_live()
                await interaction.followup.send(
                    f"📌 This schedule will update automatically as episodes publish, "
                    f"through **{win['subtitle']}**.", ephemeral=True)

        # ── START ─────────────────────────────────────────────────────────────
        try:
            logger.info("Starting Discord Bot loop...")
            bot.run(bot_token, log_handler=None)
        except Exception as e:
            logger.error(f"Failed to start Discord Bot: {e}", exc_info=True)
