"""Collect public console research metadata and publish bounded JSON feeds."""

import json
import os
import re
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit, urlunsplit
from urllib.request import Request, urlopen
from xml.etree import ElementTree

UTC = timezone.utc
GITHUB = "https://api.github.com"
ARCTIC = "https://arctic-shift.photon-reddit.com/api/posts/search"
STATE = Path("collector-state/state.json")
PUBLIC = Path("collector-public")
PLATFORMS = ("ps5", "switch2", "xbox")
SUBREDDITS = {
    "PS5_Jailbreak": "ps5", "ps5homebrew": "ps5", "onejailbreak": "ps5",
    "switch2hacks": "switch2", "XboxRetailHomebrew": "xbox",
}
PROJECTS = {
    "ps5": ("earthonion/garlic-savemgr", "darkxex/ProsperoStore"),
    "switch2": ("Olmectron/nx2-flow",),
    "xbox": (
        "skitzellez/xbox-game-vault", "xanstomper/tiramisu",
        "marcelofrau/xb-homebrew-vault", "skitzellez/XBSX2-GameVault",
    ),
}
DISCOVERY = {
    "ps5": ("topic:ps5-homebrew", '"PS5" "homebrew" in:name,description'),
    "switch2": ("topic:nintendo-switch-2", '"Switch 2" "homebrew" in:name,description'),
    "xbox": ("topic:xbox-dev-mode", '"Xbox" "Dev Mode" in:name,description'),
}
VIDEOS = {
    "MODDED WARFARE": ("UCm9COMxXKm05BQWNv-IpyPg", ("ps5",)),
    "Modern Vintage Gamer": ("UCjFaPUcJU1vwk193mnW_w1w", PLATFORMS),
}
PS5_CATALOG = "https://prosperostore.net/api/v1/index.json"
XBOX_CATALOG = "https://emulationrevival.github.io/api/catalog.json"
FORUM_FEEDS = (
    ("GBAtemp Switch 2", "https://gbatemp.net/forums/nintendo-switch-2.776/index.rss", ("switch2",), None),
    ("GBAtemp scene news", "https://rss-index.gbatemp.net/official.rss", PLATFORMS,
     r"\b(?:ps5|playstation 5|switch 2|xbox series|xbox dev mode)\b"),
)
RECENT_DAYS = 3
RELEASE_DAYS = 90
MAX_BYTES = 8_000_000
MAX_REDDIT_PAGES = 20
REDDIT_PAGE_SIZE = 25


def iso(date):
    return date.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def timestamp(value):
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, UTC)
    if not value:
        return None
    try:
        date = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        date = parsedate_to_datetime(value)
    return date.replace(tzinfo=date.tzinfo or UTC).astimezone(UTC)


def url_ok(url):
    if not isinstance(url, str):
        return False
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    return parsed.scheme in ("https", "http") and bool(parsed.hostname) and parsed.username is None


def canonical(url):
    parsed = urlsplit(url)
    host = parsed.hostname.lower().removeprefix("www.")
    path = parsed.path.rstrip("/")
    if host in ("reddit.com", "old.reddit.com", "redd.it"):
        post = re.search(r"/comments/([a-z0-9]+)", path, re.I)
        if post:
            return "reddit:" + post[1].lower()
        if host == "redd.it":
            return "reddit:" + path.lstrip("/").lower()
    if host in ("youtube.com", "m.youtube.com", "youtu.be"):
        video = parse_qs(parsed.query).get("v", [None])[0]
        if host == "youtu.be" or path.startswith("/shorts/"):
            video = path.split("/")[-1]
        if video:
            return "youtube:" + video
    if host == "github.com":
        segments = path.split("/")
        if len(segments) >= 3:
            segments[1:3] = [part.lower() for part in segments[1:3]]
        return "github:" + "/".join(segments)
    return urlunsplit(("https", host, path or "/", parsed.query, ""))


def fetch(url, params=None, as_json=True):
    if params:
        url += "?" + urlencode(params)
    request = Request(url, headers={"User-Agent": "ConsoleResearchCollector/0.1"})
    if urlsplit(url).hostname == "api.github.com":
        request.add_header("Accept", "application/vnd.github+json")
        # Unredirected headers keep the workflow token on its original request.
        token = os.environ.get("GH_TOKEN")
        if token:
            request.add_unredirected_header("Authorization", f"Bearer {token}")
    with urlopen(request, timeout=12) as response:
        body = response.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES:
        raise ValueError("source response too large")
    return json.loads(body) if as_json else body


def object_list(payload, key):
    if not isinstance(payload, dict) or not isinstance(payload.get(key), list):
        raise ValueError(f"expected a list in {key}")
    rows = payload[key]
    if any(not isinstance(row, dict) for row in rows):
        raise ValueError(f"expected objects in {key}")
    return rows


def item(source, kind, key, title, url, platforms, date=None, **extra):
    if not url_ok(url) or not isinstance(title, str) or not title.strip():
        raise ValueError("item has no valid title or URL")
    return {
        "id": key, "kind": kind, "title": " ".join(title.split())[:250],
        "url": url, "platforms": list(platforms), "source": source,
        "published_at": iso(date) if date else None, **extra,
    }


def reddit_page(subreddit, after, before):
    params = {
        "subreddit": subreddit, "sort": "desc", "limit": REDDIT_PAGE_SIZE,
        "after": after, "before": before,
        "fields": "id,title,url,created_utc,retrieved_on,crosspost_parent",
    }
    time.sleep(1.5)
    try:
        payload = fetch(ARCTIC, params)
    except HTTPError as error:
        with error:
            retry_after = error.headers.get("Retry-After") if error.headers else None
            if error.code not in (422, 429) or (retry_after and not retry_after.isdecimal()):
                raise
            wait = max(4, int(retry_after or 0))
            if wait > 15:
                raise
        time.sleep(wait)
        payload = fetch(ARCTIC, params)
    return object_list(payload, "data")


def reddit_items(source, subreddit, platform, now, previous):
    # Use a recent overlap for delayed indexing and bound any recovery to two days.
    start = max(now - timedelta(days=2),
                (timestamp(previous) - timedelta(minutes=90)) if previous else now - timedelta(days=1))
    after = int(start.timestamp())
    before = int(now.timestamp()) + 1
    collected = {}
    complete = False
    detail = "pagination limit reached"
    for _ in range(MAX_REDDIT_PAGES):
        try:
            rows = reddit_page(subreddit, after, before)
        except OSError as error:
            if not collected:
                raise
            if isinstance(error, HTTPError):
                error.close()
            detail = str(error)
            break
        for row in rows:
            post_id = row["id"]
            date = timestamp(row["created_utc"])
            if not re.fullmatch(r"[a-z0-9]+", post_id) or date is None:
                raise ValueError("invalid Reddit post identity or timestamp")
            title = row.get("title")
            if not title or title in ("[removed]", "[deleted]"):
                continue
            link = f"https://www.reddit.com/r/{subreddit}/comments/{post_id}/"
            extra = {}
            target = row.get("url")
            if url_ok(target) and canonical(target) != canonical(link):
                extra["linked_url"] = target
            parent = row.get("crosspost_parent")
            if isinstance(parent, str) and re.fullmatch(r"t3_[a-z0-9]+", parent):
                extra["crosspost_id"] = parent.removeprefix("t3_")
            collected[post_id] = item(source, "reddit", f"reddit:{post_id}",
                                      title, link, (platform,), date, **extra)
        if len(rows) < REDDIT_PAGE_SIZE:
            complete = True
            detail = None
            break
        # Overlap the boundary second, since multiple posts may share one timestamp.
        next_before = int(min(timestamp(row["created_utc"]) for row in rows).timestamp()) + 1
        if next_before >= before:
            detail = "pagination stopped at a shared timestamp"
            break
        before = next_before
    return list(collected.values()), complete, detail


def github_releases(source, repo, platform, now, previous):
    items = []
    cutoff = max(now - timedelta(days=RELEASE_DAYS),
                 timestamp(previous) - timedelta(days=2) if previous else now - timedelta(days=RELEASE_DAYS))
    for page in range(1, 4):
        rows = fetch(f"{GITHUB}/repos/{repo}/releases", {"per_page": 30, "page": page})
        if not isinstance(rows, list):
            raise ValueError("invalid GitHub release list")
        old_page = bool(rows)
        for row in rows:
            date = timestamp(row.get("published_at"))
            if row["draft"] or date is None or date < cutoff:
                old_page = old_page and (date is not None and date < cutoff)
                continue
            old_page = False
            items.append(item(source, "release", f"github-release:{row['id']}",
                              row.get("name") or row["tag_name"], row["html_url"], (platform,), date,
                              repository=repo, version=row["tag_name"], prerelease=row["prerelease"]))
        if len(rows) < 30 or old_page:
            return items, True, None
    return items, False, "release pagination limit reached"


def github_activity(source, repo, platform, now):
    rows = fetch(f"{GITHUB}/repos/{repo}/commits", {
        "since": iso(now - timedelta(days=2)), "per_page": 20,
    })
    if not isinstance(rows, list):
        raise ValueError("invalid GitHub commit list")
    return [
        item(source, "developer_activity", f"github-commit:{repo.lower()}:{row['sha']}",
             row["commit"]["message"].split("\n", 1)[0], row["html_url"], (platform,),
             timestamp(row["commit"]["committer"]["date"]), repository=repo)
        for row in rows
    ], len(rows) < 20, "commit sample limit reached" if len(rows) == 20 else None


def github_discovery(source, query, platform, now):
    cutoff = (now - timedelta(days=5)).date()
    payload = fetch(f"{GITHUB}/search/repositories", {
        "q": f"{query} fork:false archived:false created:>={cutoff}",
        "sort": "updated", "order": "desc", "per_page": 30,
    })
    rows = object_list(payload, "items")
    complete = not payload["incomplete_results"] and payload["total_count"] <= len(rows)
    return [
        item(source, "new_repository", f"github-repo:{row['id']}", row["full_name"],
             row["html_url"], (platform,), timestamp(row["created_at"]),
             description=(row.get("description") or "")[:250], updated_at=row.get("pushed_at"))
        for row in rows
    ], complete, None if complete else "repository search results were incomplete or capped"


def catalog_items(source, catalog, prior_versions):
    if catalog == "ps5":
        rows = object_list(fetch(PS5_CATALOG), "apps")
        fields = ("titleid", "name", "released", "page")
        base = "https://prosperostore.net"
    else:
        rows = object_list(fetch(XBOX_CATALOG), "items")
        fields = ("id", "title", "releaseDate", "pageUrl")
        base = "https://emulationrevival.github.io"
    id_field, title_field, date_field, page_field = fields
    if not rows:
        raise ValueError("catalog contains no apps")
    versions = dict(prior_versions or {})
    items = []
    for row in rows:
        identity = row[id_field]
        version = str(row.get("version") or "")
        if prior_versions is not None and (identity not in versions or versions[identity] != version):
            kind = "catalog_update" if identity in versions else "catalog_addition"
            default_page = f"/app/{identity}/" if catalog == "ps5" else "/xbox-dev-mode/"
            page = urljoin(base, row.get(page_field) or default_page)
            items.append(item(source, kind, f"catalog:{catalog}:{identity}:{version}", row[title_field],
                              page, (catalog,), timestamp(row.get(date_field)), version=version))
        versions[identity] = version
    return items, versions


def xml_items(source, url, kind, platforms, pattern, now):
    root = ElementTree.fromstring(fetch(url, as_json=False))
    if root.tag == "rss":
        nodes = root.findall("./channel/item")
        atom = False
    elif root.tag == "{http://www.w3.org/2005/Atom}feed":
        nodes = root.findall("./{*}entry")
        atom = True
    else:
        raise ValueError("expected RSS 2.0 or Atom")
    output = []
    for node in nodes:
        title = node.findtext("./{*}title")
        if not title or (pattern and not re.search(pattern, title, re.I)):
            continue
        if atom:
            link = next((tag.get("href") for tag in node.findall("./{*}link")
                         if tag.get("rel", "alternate") == "alternate"), None)
            raw_date = node.findtext("./{*}published") or node.findtext("./{*}updated")
        else:
            link = node.findtext("link")
            raw_date = node.findtext("pubDate")
        if not url_ok(link):
            continue
        date = timestamp(raw_date)
        if date and date < now - timedelta(days=RECENT_DAYS):
            continue
        output.append(item(source, kind, canonical(link), title, link, platforms, date))
    return output, True, None


class Collector:
    def __init__(self, now):
        self.now = now
        previous = json.loads(STATE.read_text()) if STATE.exists() else {}
        if previous and previous.get("schema") != 1:
            raise ValueError("unsupported state schema")
        self.sources = previous.get("sources", {})
        self.items = previous.get("items", {})
        self.catalogs = previous.get("catalogs", {})
        self.recent_limit = {"reddit": 24, "developer_activity": 10}
        self.default_limit = 15

    def collect(self, source, get):
        previous = self.sources.get(source, {})
        now = iso(self.now)
        health = {"last_success": previous.get("last_success"), "checked_at": now,
                  "newest_item": previous.get("newest_item"), "received": 0, "new_items": 0}
        try:
            items, complete, detail = get(previous.get("last_success"))
        except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError,
                ElementTree.ParseError) as error:
            if isinstance(error, HTTPError):
                error.close()
            health.update(status="error", error=str(error)[:200],
                          consecutive_errors=previous.get("consecutive_errors", 0) + 1)
        else:
            for entry in items:
                key = entry["id"]
                existing = self.items.get(key)
                if existing is None:
                    health["new_items"] += 1
                else:
                    entry["platforms"] = sorted(set(entry["platforms"] + existing["platforms"]))
                entry["first_seen_at"] = existing["first_seen_at"] if existing else now
                sources = set(existing.get("sources", [])) if existing else set()
                entry["sources"] = sorted(sources | {source})
                self.items[key] = entry
            dates = [row["published_at"] for row in items if row["published_at"]]
            if health["newest_item"]:
                dates.append(health["newest_item"])
            health.update(status="ok" if complete else "partial", received=len(items),
                          newest_item=max(dates, default=None), consecutive_errors=0)
            if complete:
                health["last_success"] = now
            if detail:
                health["detail"] = detail[:200]
        self.sources[source] = health
        print(f"{source}: {health['status']}, {health['received']} returned, {health['new_items']} new")

    def catalog(self, source, platform):
        def read(_):
            items, versions = catalog_items(source, platform, self.catalogs.get(source))
            self.catalogs[source] = versions
            return items, True, None
        self.collect(source, read)

    def write(self):
        recent, releases = [], []
        for key, entry in list(self.items.items()):
            first_seen = timestamp(entry["first_seen_at"])
            published = timestamp(entry["published_at"])
            # Catalog additions are dated by discovery. Old apps can still be new to a catalog.
            moment = first_seen if entry["kind"].startswith("catalog_") else (published or first_seen)
            retention = RELEASE_DAYS if entry["kind"] == "release" else RECENT_DAYS
            if self.now - moment > timedelta(days=retention):
                del self.items[key]
                continue
            if entry["kind"] == "release":
                releases.append(entry)
            if self.now - moment <= timedelta(days=RECENT_DAYS):
                recent.append(entry)

        ranked = sorted(recent, key=lambda entry: (
            entry["first_seen_at"] if entry["kind"].startswith("catalog_")
            else entry["published_at"] or entry["first_seen_at"]
        ), reverse=True)
        entries, discussion_links, counts = [], defaultdict(list), defaultdict(int)
        primary_platforms = defaultdict(set)
        for entry in ranked:
            if entry["kind"] in ("release", "video"):
                primary_platforms[canonical(entry["url"])].update(entry["platforms"])
        reddit_groups = {}
        for entry in ranked:
            if entry["kind"] != "reddit":
                continue
            target = entry.get("linked_url")
            key = canonical(target) if target else None
            if key in primary_platforms:
                discussion_links[key].append(entry["url"])
            remaining = set(entry["platforms"]) - primary_platforms.get(key, set())
            if not remaining:
                continue
            crosspost = entry.get("crosspost_id")
            group = ("reddit:" + crosspost) if crosspost else entry["id"]
            if group in reddit_groups:
                first = reddit_groups[group]
                first["discussion_urls"].append(entry["url"])
                first["platforms"] = sorted(set(first["platforms"]) | remaining)
            else:
                reddit_groups[group] = dict(entry, platforms=sorted(remaining), discussion_urls=[])
        candidates = [entry for entry in ranked if entry["kind"] != "reddit"]
        candidates.extend(reddit_groups.values())
        candidates.sort(key=lambda entry: (
            entry["first_seen_at"] if entry["kind"].startswith("catalog_")
            else entry["published_at"] or entry["first_seen_at"]
        ), reverse=True)
        for entry in candidates:
            selected_platforms = []
            for platform in entry["platforms"]:
                bucket = (platform, entry["kind"])
                if counts[bucket] < self.recent_limit.get(entry["kind"], self.default_limit):
                    counts[bucket] += 1
                    selected_platforms.append(platform)
            if selected_platforms:
                record = dict(entry, platforms=selected_platforms)
                # Co-locate known cross-source discussion links with the primary reporting metadata.
                if entry["kind"] != "reddit":
                    links = discussion_links.get(canonical(entry["url"]))
                    if links:
                        record["discussion_urls"] = links[:5]
                entries.append(record)

        generated_at = iso(self.now)
        release_history = sorted(releases, key=lambda row: row["published_at"], reverse=True)
        save_json(PUBLIC / "research.json", {
            "schema": 1, "generated_at": generated_at, "lookback_days": RECENT_DAYS,
            "sources": self.sources, "items": entries,
        })
        save_json(PUBLIC / "releases.json", {
            "schema": 1, "generated_at": generated_at, "lookback_days": RELEASE_DAYS,
            "items": release_history,
        })
        save_json(STATE, {"schema": 1, "sources": self.sources,
                          "catalogs": self.catalogs, "items": self.items})
        if os.environ.get("GITHUB_STEP_SUMMARY"):
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
                summary.write(f"## Console research\n\n{len(entries)} research items; "
                              f"{len(releases)} retained releases.\n\n")
                summary.write("| Source | Status | Returned | New |\n|---|---|---:|---:|\n")
                for source, health in self.sources.items():
                    summary.write(f"| {source} | {health['status']} | "
                                  f"{health['received']} | {health['new_items']} |\n")


def save_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")


def main():
    now = datetime.now(UTC)
    collector = Collector(now)
    for subreddit, platform in SUBREDDITS.items():
        source = f"reddit/{subreddit}"
        collector.collect(source, lambda previous: reddit_items(source, subreddit, platform, now, previous))
    for platform, repos in PROJECTS.items():
        for repo in repos:
            source = f"releases/{repo}"
            collector.collect(source, lambda previous: github_releases(source, repo, platform, now, previous))
            source = f"commits/{repo}"
            collector.collect(source, lambda _: github_activity(source, repo, platform, now))
        for number, query in enumerate(DISCOVERY[platform], 1):
            source = f"discovery/{platform}/{number}"
            collector.collect(source, lambda _: github_discovery(source, query, platform, now))
    collector.catalog("catalog/ProsperoStore", "ps5")
    collector.catalog("catalog/Emulation Revival", "xbox")
    for source, url, platforms, pattern in FORUM_FEEDS:
        collector.collect(source, lambda _: xml_items(source, url, "forum", platforms, pattern, now))
    for channel, (channel_id, platforms) in VIDEOS.items():
        source = f"video/{channel}"
        url = "https://www.youtube.com/xml/feeds/videos.xml?" + urlencode({"channel_id": channel_id})
        pattern = r"\b(?:ps5|playstation 5|switch 2|xbox|dev mode|benchmark|gameplay|emulat\w*)\b"
        collector.collect(source, lambda _: xml_items(source, url, "video", platforms, pattern, now))
    collector.write()


if __name__ == "__main__":
    main()
