"""Extract: the only module that uses the network.

Everything downloaded is kept in the cache folder, so a second run needs no network at all.
"""

from __future__ import annotations

import hashlib
import io
import logging
import time
import zipfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from itertools import batched
from pathlib import Path

import httpx

from largest_banks.errors import CheckFailed, SourceUnavailable
from largest_banks.files import write_atomically
from largest_banks.log import event
from largest_banks.settings import PinnedRevision

WIKIPEDIA_API = "https://en.wikipedia.org/w/api.php"
ECB_HISTORY = "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip"
USER_AGENT = "largest-banks-etl/1.0"  # says what is calling, and nothing about who

ATTEMPTS = 5
LONGEST_WAIT = 120.0  # seconds; a source that asks for more counts as unavailable
REVISIONS_PER_REQUEST = 50  # the limit of the API


def new_client() -> httpx.Client:
    return httpx.Client(headers={"User-Agent": USER_AGENT}, timeout=30, follow_redirects=True)


@dataclass(frozen=True)
class Fetcher:
    client: httpx.Client
    cache: Path
    sleep: Callable[[float], None] = time.sleep

    def revisions(self, pins: Sequence[PinnedRevision]) -> dict[int, str]:
        """The wikitext of every pinned revision, each checked against its SHA-256."""
        texts = {}
        missing = []
        for pin in pins:
            path = self._revision_path(pin)
            if path.exists() and _sha256(content := path.read_bytes()) == pin.sha256:
                texts[pin.revision] = content.decode("utf-8")
            else:
                missing.append(pin)
        for batch in batched(missing, REVISIONS_PER_REQUEST):
            texts |= self._download(batch)
        event("extracted", source="wikipedia", revisions=len(pins), downloaded=len(missing))
        return texts

    def euro_rates(self, last: date) -> str:
        """The history of the ECB's reference rates as CSV, one line for every working day.

        The file grows every day. The cached copy is named after the last date that is needed,
        so a newer list makes the pipeline download a newer file.
        """
        path = self.cache / "ecb" / f"eurofxref-hist_for_{last}.zip"
        cached = path.exists()
        content = path.read_bytes() if cached else self._get(ECB_HISTORY).content
        try:
            with zipfile.ZipFile(io.BytesIO(content)) as archive:
                text = archive.read(archive.namelist()[0]).decode("utf-8")
        except zipfile.BadZipFile as error:
            raise SourceUnavailable("the answer of the ECB is not a zip file") from error
        if not cached:
            write_atomically(path, content)
        event("extracted", source="ecb", files=1, downloaded=int(not cached))
        return text

    def _revision_path(self, pin: PinnedRevision) -> Path:
        return self.cache / "wikipedia" / f"{pin.revision}.wikitext"

    def _download(self, pins: Sequence[PinnedRevision]) -> dict[int, str]:
        response = self._get(
            WIKIPEDIA_API,
            {
                "action": "query",
                "prop": "revisions",
                "revids": "|".join(str(pin.revision) for pin in pins),
                "rvprop": "ids|content",
                "rvslots": "main",
                "format": "json",
                "formatversion": "2",
            },
        )
        try:
            answer = response.json()
        except ValueError as error:
            raise SourceUnavailable("the answer of Wikipedia is not JSON") from error
        found = {
            revision["revid"]: revision["slots"]["main"].get("content")
            for page in answer.get("query", {}).get("pages", [])
            for revision in page.get("revisions", [])
        }
        texts = {}
        for pin in pins:
            text = found.get(pin.revision)
            if text is None:
                raise SourceUnavailable(f"Wikipedia does not return revision {pin.revision}")
            if (actual := _sha256(text.encode("utf-8"))) != pin.sha256:
                raise CheckFailed(
                    f"revision {pin.revision} has the SHA-256 {actual}, expected {pin.sha256}"
                )
            write_atomically(self._revision_path(pin), text)
            texts[pin.revision] = text
        return texts

    def _get(self, url: str, params: Mapping[str, str] | None = None) -> httpx.Response:
        """One GET request. Waits and repeats when the source is busy or the line is bad."""
        for attempt in range(1, ATTEMPTS + 1):
            wait = 2.0**attempt
            try:
                response = self.client.get(url, params=params)
            except httpx.TransportError as error:
                reason = type(error).__name__
            else:
                if response.is_success:
                    return response
                reason = f"HTTP {response.status_code}"
                if response.status_code != 429 and response.status_code < 500:
                    break  # our request is wrong, repeating it would not help
                wait = _retry_after(response) or wait
            if attempt == ATTEMPTS or wait > LONGEST_WAIT:
                break
            event("retry", logging.WARNING, url=url, reason=reason, wait_seconds=wait)
            self.sleep(wait)
        raise SourceUnavailable(f"{url} failed with {reason} after {attempt} attempt(s)")


def _retry_after(response: httpx.Response) -> float | None:
    """The seconds that a busy server asks us to wait. The other form, a date, is ignored."""
    value = response.headers.get("Retry-After", "")
    return float(value) if value.isdigit() else None


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()
