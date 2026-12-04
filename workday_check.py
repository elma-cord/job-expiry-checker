"""Workday jobs checked through Workday's own job API, paced per company site (Elma, 3 Dec 2026).

Why: Workday sites sit behind Cloudflare, which refuses (HTTP 429) a computer that sends too many requests to one
company's site. Opening every Workday job in a full browser sends several requests per job, so busy sites (Citi,
RELX, Interpublic...) refused us and thousands of jobs ended as "page could not be read".

How it works now:
  * one small JSON request per job: GET https://{tenant}.{wdN}.myworkdayjobs.com/wday/cxs/{tenant}/{site}/job/...
      - 200 with jobPostingInfo            -> ACTIVE
      - 403 "S22 permission denied" / 404  -> the job page is gone; confirmed by Workday's job search:
            search by the req ID and by the title; not found by either -> EXPIRED (hard proof)
            found -> ACTIVE (the job moved to a new link)
  * each company site has its own queue: at most one request at a time and GAP_S seconds between requests,
    so a site sees a slow trickle instead of a burst. Different sites run side by side.
  * HTTP 429 from a site: that site waits (60s, then 120s, 240s...) and its jobs are tried again later in the run.
    A job still not read after MAX_TRIES stays CHECK_MANUALLY with evidence "Workday API: not read", and is never
    removed because of that.
"""
import asyncio
import json
import re
import time
from datetime import datetime, timezone
from urllib.parse import urlparse

import aiohttp

GAP_S = 3.0           # seconds between two requests to the same company site
COOLDOWN_S = 60       # first wait after a 429 from a site (doubles each time, up to MAX_COOLDOWN_S)
MAX_COOLDOWN_S = 600
MAX_TRIES = 4         # tries per job before giving up for this run
MAX_PARALLEL_SITES = 12
TIME_BUDGET_S = 170 * 60  # the whole Workday step stops after this; jobs not read by then stay CHECK_MANUALLY (4 Dec 2026)
TIMEOUT_S = 25
NOT_READ_PREFIX = "Workday API: not read"

URL_RE = re.compile(
    r"^https?://(?P<tenant>[^./]+)\.(?P<wd>wd\d+)\.myworkdayjobs\.com/"
    r"(?:(?:[a-z]{2}-[A-Z]{2}|[a-z]{2})/)?(?P<site>[^/?#]+)/(?:details/|job/)(?P<rest>[^?#]*)",
)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0.0.0 Safari/537.36",
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.9",
    "Content-Type": "application/json",
}


def is_workday(url):
    return bool(URL_RE.match((url or "").strip()))


def parse(url):
    m = URL_RE.match(url.strip())
    if not m:
        return None
    t, wd, site, rest = m.group("tenant"), m.group("wd"), m.group("site"), m.group("rest").strip("/")
    last = rest.split("/")[-1]
    title, req = (last.split("_", 1) + [""])[:2] if "_" in last else (last, "")
    req = re.sub(r"-\d{1,2}$", "", req)  # drop a copy suffix like -1, keep R-15340
    base = f"https://{t}.{wd}.myworkdayjobs.com/wday/cxs/{t}/{site}"
    is_details = "/details/" in url
    return {
        "host": f"{t}.{wd}.myworkdayjobs.com",
        "detail_api": f"{base}/job/{rest}" if not is_details else f"{base}/job/{rest}",
        "search_api": f"{base}/jobs",
        "last": last.lower(),
        "req": req,
        "title": title.replace("-", " ").strip(),
    }


class Site:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_at = 0.0
        self.cooldown = COOLDOWN_S
        self.n429 = 0
        self.nreq = 0


class RateLimited(Exception):
    pass


async def _request(session, site, method, url, body=None):
    """One request to a company site, respecting its gap and cooldown. Raises RateLimited on 429."""
    async with site.lock:
        wait = site.next_at - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        site.nreq += 1
        try:
            async with session.request(method, url, data=json.dumps(body) if body is not None else None,
                                       timeout=aiohttp.ClientTimeout(total=TIMEOUT_S)) as r:
                status = r.status
                text = await r.text(errors="replace")
        finally:
            site.next_at = time.monotonic() + GAP_S
        if status == 429:
            site.n429 += 1
            site.next_at = time.monotonic() + site.cooldown
            site.cooldown = min(site.cooldown * 2, MAX_COOLDOWN_S)
            raise RateLimited()
        site.cooldown = COOLDOWN_S
        return status, text


def _found(postings, p):
    for j in postings or []:
        path = (j.get("externalPath") or "").lower()
        if path and path.rstrip("/").split("/")[-1] == p["last"]:
            return True
        blob = json.dumps(j).lower()
        if p["req"] and p["req"].lower() in blob:
            return True
    return False


async def _in_search(session, site, p):
    """True if Workday's job search still lists the job (by req ID, then by title). None if search failed."""
    terms = [t for t in (p["req"], p["title"]) if t]
    ok = False
    for term in terms:
        status, text = await _request(session, site, "POST", p["search_api"],
                                      {"appliedFacets": {}, "limit": 20, "offset": 0, "searchText": term})
        if status != 200:
            continue
        ok = True
        try:
            if _found(json.loads(text).get("jobPostings"), p):
                return True
        except ValueError:
            continue
    return False if ok else None


def _row(url, status, evidence, reason, code=""):
    return {"url": url, "final_url": url, "domain": urlparse(url).netloc, "status_code": code,
            "status": status, "evidence": evidence, "reason": reason,
            "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}


async def _check(session, site, url, p):
    status, text = await _request(session, site, "GET", p["detail_api"])
    if status == 200:
        try:
            info = json.loads(text).get("jobPostingInfo")
        except ValueError:
            info = None
        if info and info.get("posted") is not False and info.get("canApply") is not False:
            return _row(url, "ACTIVE", f"Workday API: job is live ({info.get('postedOn') or 'open'})",
                        "Workday's job API returns the job.", 200)
    gone_signal = status in (403, 404, 410) or (status == 200)
    if not gone_signal:
        return _row(url, "CHECK_MANUALLY", f"{NOT_READ_PREFIX} (HTTP {status})",
                    "Workday's job API gave an unexpected answer.", status)
    listed = await _in_search(session, site, p)
    if listed is True:
        return _row(url, "ACTIVE", "Workday API: job page moved but the job is still in the company's job search",
                    "Still listed in Workday job search.", status)
    if listed is None:
        return _row(url, "CHECK_MANUALLY", f"{NOT_READ_PREFIX} (job search failed)",
                    "The job page is gone but the job search could not be read.", status)
    return _row(url, "EXPIRED",
                f"Workday API: job page gone (HTTP {status}) and not in the company's job search "
                f"(req {p['req'] or '-'}, title '{p['title'][:60]}')",
                "Gone from the job system.", status)


async def check_workday(urls, log=print):
    """Check Workday URLs. Returns one result row per URL (same fields as check_jobs.check_one)."""
    sites, todo, results = {}, [], {}
    for u in urls:
        p = parse(u)
        if not p:
            results[u] = _row(u, "CHECK_MANUALLY", f"{NOT_READ_PREFIX} (link format not recognised)",
                              "Workday link format not recognised.")
            continue
        sites.setdefault(p["host"], Site())
        todo.append((u, p))
    by_site = {}
    for u, p in todo:
        by_site.setdefault(p["host"], []).append((u, p))
    log(f"Workday API: {len(todo)} jobs on {len(by_site)} company sites (gap {GAP_S}s per site)")

    done = [0]
    total = len(todo)
    deadline = time.monotonic() + TIME_BUDGET_S

    async def run_site(host, jobs, session):
        site = sites[host]
        queue = [(u, p, 0) for u, p in jobs]
        while queue:
            u, p, tries = queue.pop(0)
            if time.monotonic() > deadline:
                results[u] = _row(u, "CHECK_MANUALLY", f"{NOT_READ_PREFIX} (time budget used up)",
                                  "The Workday step ran out of time; try again next run.")
                done[0] += 1
                continue
            try:
                results[u] = await _check(session, site, u, p)
            except RateLimited:
                tries += 1
                if tries < MAX_TRIES:
                    queue.append((u, p, tries))
                    continue
                results[u] = _row(u, "CHECK_MANUALLY", f"{NOT_READ_PREFIX} (site kept refusing: HTTP 429)",
                                  "Workday rate-limited us; try again next run.", 429)
            except Exception as e:  # network error: retry like a 429, without the cooldown
                tries += 1
                if tries < MAX_TRIES:
                    queue.append((u, p, tries))
                    continue
                results[u] = _row(u, "CHECK_MANUALLY", f"{NOT_READ_PREFIX} ({type(e).__name__})",
                                  "Could not reach Workday.")
            done[0] += 1
            r = results[u]
            log(f"  [WD {done[0]}/{total}] {host} -> {r['status']} ({r['evidence'][:70]})")

    sem = asyncio.Semaphore(MAX_PARALLEL_SITES)
    connector = aiohttp.TCPConnector(limit=MAX_PARALLEL_SITES * 2, ssl=False)
    async with aiohttp.ClientSession(connector=connector, headers=HEADERS) as session:
        async def bound(host, jobs):
            async with sem:
                await run_site(host, jobs, session)
        # biggest sites first so they don't set the finishing time
        order = sorted(by_site.items(), key=lambda kv: -len(kv[1]))
        await asyncio.gather(*(bound(h, j) for h, j in order))

    n429 = sum(s.n429 for s in sites.values())
    nreq = sum(s.nreq for s in sites.values())
    nbudget = sum(1 for r in results.values() if "time budget" in r["evidence"])
    log(f"Workday API done: {nreq} requests, {n429} refused (429), {nbudget} not read (time budget)")
    return [results[u] for u in urls]
