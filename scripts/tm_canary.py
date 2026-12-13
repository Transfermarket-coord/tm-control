#!/usr/bin/env python3
"""tm_canary v2 - runs INSIDE the dcaribou scraper image so it uses the SAME http client (impit) and headers as the real scraper.
Makes at most 2 requests (competition page, then its schedule page). No game pages. Prints ONE json line on stdout, always exits 0.
stdin : one competition record (json line, as in competitions_raw.jsonl)
env   : CANARY_SEASON (label), CANARY_BASE_URL (tests only), CANARY_MIN_BYTES (default 20000; a real TM competition page is ~150-250 KB)
verdict: PASS | EMPTY_PAGE | NO_FOOTER | NO_P1 | REQ_FAILED | ERROR
         | CHALLENGED (v2): page is not a real TM page - HTTP status != 200, or smaller than CANARY_MIN_BYTES, or empty <title>, or a bot-check phrase.
           Audit 13 Dec 2026: GitHub runners got HTTP 202, 2395 bytes, empty title -> v1 called it NO_FOOTER (soft) and the run failed open.
"""
import asyncio, json, os, sys, time

FLAGS = ("just a moment", "attention required", "access denied", "captcha", "verify you are human", "unusual traffic", "are you a robot")


def challenge_reason(d, min_bytes):
    if d.get("status") not in (200, None):
        return "status %s" % d.get("status")
    if d.get("flags"):
        return "flags %s" % ",".join(d["flags"])
    if min_bytes and (d.get("bytes") or 0) < min_bytes:
        return "bytes %s < %s" % (d.get("bytes"), min_bytes)
    if not d.get("title"):
        return "empty title"
    return None


def main() -> int:
    res = {"ts": int(time.time()), "comp": None, "season": None, "p1": {}, "p2": {}, "links": None, "verdict": "ERROR", "error": None, "why": None}
    try:
        parent = json.loads(sys.stdin.readline())
        season = int(os.environ["CANARY_SEASON"])
        res["comp"] = (parent.get("href") or "").strip("/").split("/")[-1]
        res["season"] = season
        asyncio.run(asyncio.wait_for(_go(parent, season, res), 150))
    except Exception as e:  # noqa: BLE001 - canary must never crash the run
        res["error"] = ("%s: %s" % (type(e).__name__, e))[:200]
    print(json.dumps(res, sort_keys=True), flush=True)
    return 0


async def _go(parent, season, res):
    from crawlee import Request
    from tfmkt.common import DEFAULT_BASE_URL, create_crawler, seasonize_href

    base = os.environ.get("CANARY_BASE_URL") or DEFAULT_BASE_URL
    try:
        min_bytes = int(os.environ.get("CANARY_MIN_BYTES", "20000"))
    except ValueError:
        min_bytes = 20000
    crawler, failures = create_crawler()

    def describe(context):
        sel = context.selector
        html = sel.get() or ""
        low = html.lower()
        resp = getattr(context, "http_response", None)
        return {"status": getattr(resp, "status_code", None), "bytes": len(html.encode("utf-8", "ignore")),
                "title": ((sel.css("title::text").get() or "").strip())[:80], "flags": [f for f in FLAGS if f in low]}

    @crawler.router.handler("p1")
    async def p1(context):
        res["p1"] = describe(context)
        why = challenge_reason(res["p1"], min_bytes)
        if why:
            res["verdict"], res["why"] = "CHALLENGED", "p1 " + why
            return
        sel = context.selector
        nxt = None
        for fl in sel.css("div.footer-links"):
            text = fl.xpath("a//text()").get()
            if text and text.strip() in ["All fixtures & results", "All games"]:
                nxt = fl.xpath("a/@href").get()
                break
        if not nxt:
            links = sel.xpath('//a[contains(@href, "/gesamtspielplan/")]')
            if links:
                nxt = links[0].xpath("@href").get()
        if nxt:
            await context.add_requests([Request.from_url(url=base + nxt, label="p2")])
        else:
            res["verdict"] = "NO_FOOTER"

    @crawler.router.handler("p2")
    async def p2(context):
        res["p2"] = describe(context)
        why = challenge_reason(res["p2"], 0)  # schedule pages can be small; size is not checked here
        if why:
            res["verdict"], res["why"] = "CHALLENGED", "p2 " + why
            return
        res["links"] = len(context.selector.css("a.ergebnis-link"))
        res["verdict"] = "PASS" if res["links"] > 0 else "EMPTY_PAGE"

    url = seasonize_href(parent, season, base)
    await crawler.run([Request.from_url(url=url, label="p1")])
    if failures:
        res["error"] = "; ".join("%s %s" % (u[-60:], str(e)[:60]) for u, e in failures[:2])
        if res["verdict"] == "ERROR":
            res["verdict"] = "REQ_FAILED"
    if res["verdict"] == "ERROR" and not res["p1"]:
        res["verdict"] = "NO_P1"


if __name__ == "__main__":
    sys.exit(main())
