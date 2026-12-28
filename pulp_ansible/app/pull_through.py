"""
Pull-through caching for collections.

A distribution with a CollectionRemote serves, besides the content of its repository, whatever the
remote offers: the Galaxy v3 views merge the upstream metadata into the local one, and the content
app downloads a missing tarball, saves it and adds it to the repository.
"""

import asyncio
import json
import logging
import os
import re
import tarfile
import time
from urllib.parse import urljoin

import yaml
from aiohttp.web import HTTPBadGateway
from django.core.cache import cache

log = logging.getLogger(__name__)

# Seconds an upstream answer is used before upstream is asked again.
FRESH_SECONDS = 300
# Seconds an upstream answer is kept, to be served while upstream is not available.
STALE_SECONDS = 7 * 24 * 3600

NAME = r"[A-Za-z0-9_]+"
VERSION = r"[A-Za-z0-9_.+-]+"
ARTIFACT_FILENAME = re.compile(
    rf"(?P<namespace>{NAME})-(?P<name>{NAME})-(?P<version>{VERSION})\.tar\.gz"
)


def collections_root(remote):
    """
    Return the upstream URL of the collections of one repository, with a trailing slash.

    The remote URL is either an API root such as https://galaxy.ansible.com/api/, or it names the
    repository itself (.../api/v3/plugin/ansible/content/<repository>/).
    """
    url = remote.url.rstrip("/") + "/"
    if "/content/" not in url:
        url += "v3/plugin/ansible/content/published/"
    return url + "collections/"


def artifact_url(remote, filename):
    """Return the upstream URL of a collection tarball, or None if the name is none."""
    if not ARTIFACT_FILENAME.fullmatch(filename):
        return None
    return collections_root(remote) + "artifacts/" + filename


def _read_json(path):
    """Return the content of a downloaded document and remove the download."""
    try:
        with open(path) as fp:
            return json.load(fp)
    finally:
        os.unlink(path)


def _close_session(remote, downloader):
    """Close the connections of a synchronous download, which nothing else does."""
    session = getattr(downloader, "session", None)  # a file:// download has none
    if session:
        asyncio.get_event_loop().run_until_complete(session.close())
        # A closed session cannot be used again: the next download needs a new factory.
        remote.__dict__.pop("download_factory", None)


def _fetch_json(remote, url):
    """
    Return the parsed upstream document, or None if there is none.

    Upstream answers are cached. If upstream cannot be asked, the last answer is served.
    """
    key = f"pulp_ansible:pull_through:{remote.pk}:{url}"
    cached = cache.get(key)
    if cached and time.time() - cached[0] < FRESH_SECONDS:
        return cached[1]

    downloader = remote.get_downloader(url=url, silence_errors_for_response_status_codes={404})
    # A client is waiting: fail fast and fall back to what is known.
    downloader.max_retries = 0
    try:
        data = _read_json(downloader.fetch().path)
    except FileNotFoundError:
        data = None
    except Exception as exc:
        log.warning("Pull-through: cannot read %s: %s", url, exc)
        return cached[1] if cached else None
    finally:
        _close_session(remote, downloader)

    cache.set(key, (time.time(), data), STALE_SECONDS)
    return data


def verify_download(downloader, remote, remote_artifact):
    """
    Let a tarball download fail unless it has the checksum that upstream announces.

    Only pull-through downloads lack a checksum: a sync stores it with the RemoteArtifact. The
    content app builds the downloader synchronously, so upstream is asked when the download starts.
    """
    root = collections_root(remote) + "artifacts/"
    if remote_artifact.sha256 or not remote_artifact.url.startswith(root):
        return
    filename = remote_artifact.url.removeprefix(root)
    match = ARTIFACT_FILENAME.fullmatch(filename)
    if not match:
        return
    url = _index_url(remote, match["namespace"], match["name"], "versions", match["version"])
    run = downloader.run

    async def run_verified(extra_data=None):
        try:
            result = await remote.get_downloader(url=url).run()
            sha256 = _read_json(result.path)["artifact"]["sha256"]
        except Exception as exc:
            log.warning("Pull-through: no checksum for %s: %s", filename, exc)
            raise HTTPBadGateway(reason="Upstream does not announce the checksum of the file")
        # The expected digest of the downloader is checked, the one of the RemoteArtifact saved.
        remote_artifact.sha256 = sha256
        downloader.expected_digests = {"sha256": sha256}
        return await run(extra_data=extra_data)

    downloader.run = run_verified


def _index_url(remote, namespace, name, *parts):
    if not (re.fullmatch(NAME, namespace) and re.fullmatch(NAME, name)):
        return None
    if not all(re.fullmatch(VERSION, part) for part in parts if part != "versions"):
        return None
    path = "/".join(("index", namespace, name) + parts)
    return f"{collections_root(remote)}{path}/"


def get_collection(remote, namespace, name):
    """Return the upstream metadata of a collection."""
    url = _index_url(remote, namespace, name)
    return url and _fetch_json(remote, url)


def get_version(remote, namespace, name, version):
    """Return the upstream metadata of one collection version."""
    url = _index_url(remote, namespace, name, "versions", version)
    return url and _fetch_json(remote, url)


def get_versions(remote, namespace, name):
    """Return the upstream list entries of all versions of a collection."""
    url = _index_url(remote, namespace, name, "versions")
    versions = []
    next_url = url and url + "?limit=100"
    while next_url:
        page = _fetch_json(remote, next_url)
        if not page:
            break
        versions.extend(page["data"])
        next_link = page["links"]["next"]
        next_url = next_link and urljoin(next_url, next_link)
    return versions


def read_collection_tarball(file_obj):
    """
    Return the CollectionVersion fields that a collection tarball holds.

    Unlike an upload this does not run the importer: it is too slow for a download request, so
    ``contents`` and ``docs_blob`` stay empty.
    """
    with tarfile.open(fileobj=file_obj, mode="r") as tar:
        manifest = json.load(tar.extractfile("MANIFEST.json"))
        files = json.load(tar.extractfile("FILES.json"))
        try:
            runtime = yaml.safe_load(tar.extractfile("meta/runtime.yml")) or {}
        except KeyError:
            runtime = {}

    info = manifest["collection_info"]
    fields = {
        key: info.get(key)
        for key in (
            "namespace",
            "name",
            "version",
            "authors",
            "dependencies",
            "description",
            "documentation",
            "homepage",
            "issues",
            "license",
            "repository",
            "tags",
        )
    }
    fields.update(manifest=manifest, files=files, requires_ansible=runtime.get("requires_ansible"))
    # Let the defaults of the model prevail over empty values.
    return {key: value for key, value in fields.items() if value is not None}
