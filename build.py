"""US Financial System Health dashboard.

Pulls free public data (FRED from the St. Louis Fed, prices from Yahoo Finance
with Stooq as a backup), scores the system, and writes a static web page to
./site. Uses only Python's standard library: nothing to install.

Run locally:            python build.py
Run with sample data:   MOCK=1 python build.py

Color rule used everywhere: green = healthy, yellow = caution, red = stress.
A tile's color shows where a reading IS. The arrow next to it shows which way
it moved over the last month, colored by whether that move is good or bad.
"""
import bisect, csv, datetime as dt, html, io, json, math, os, random, re, statistics, struct, time, urllib.parse, urllib.request, zlib

OUT = "site"
NOW = dt.datetime.now(dt.timezone.utc)
TODAY = NOW.date()
MONTH_AGO = TODAY - dt.timedelta(days=28)
MOCK = os.environ.get("MOCK") == "1"
FRED_KEY = os.environ.get("FRED_API_KEY", "").strip()
REPO = os.environ.get("GITHUB_REPOSITORY", "")
NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "").strip()   # set as a GitHub secret to turn on phone alerts
UA = {"User-Agent": "Mozilla/5.0 (personal dashboard; contact via GitHub)"}
R, Y, G, N = "RED", "YELLOW", "GREEN", "NODATA"

# =========================================================================== data access

T0 = time.time()
FETCH_BUDGET = 420   # seconds. After this, stop waiting on the network and finish with saved copies, so a slow source
                     # can never push the run past GitHub's 10-minute limit (which cancels it and publishes nothing).
HOST_FAILS = {}      # consecutive failures per host this run: after 3 a host gets one quick try, after 6 it is skipped
import threading, concurrent.futures
_PACE_LOCK, _PACE_NEXT = threading.Lock(), {}
PACE = {"api.stlouisfed.org": 0.6, "fred.stlouisfed.org": 0.25}   # seconds between requests: FRED's API allows 120/min

def _pace(host):
    gap = PACE.get(host)
    if not gap: return
    with _PACE_LOCK:
        now = time.time(); t = max(now, _PACE_NEXT.get(host, 0.0)); _PACE_NEXT[host] = t + gap
    if t > now: time.sleep(t - now)

def pmap(fn, items, workers=6):
    """Run fn over items in parallel threads; returns {item: result}. Downloads overlap instead of queueing."""
    items = list(items)
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        return dict(zip(items, ex.map(fn, items)))

def http(url, tries=3):
    host = urllib.parse.urlsplit(url).netloc
    if time.time() - T0 > FETCH_BUDGET:
        raise TimeoutError("skipped: this run's time budget for downloads was used up")
    f = HOST_FAILS.get(host, 0)
    if f >= 6:
        raise ConnectionError(f"skipped: {host} kept failing this run")
    tries, tmo = (1, 10) if f >= 3 else (tries, 20)
    err = None
    for i in range(tries):
        try:
            _pace(host)
            t1, buf = time.time(), []
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=tmo) as r:
                while True:   # read in chunks so a server that trickles bytes can't stall the run
                    chunk = r.read(65536)
                    if not chunk: break
                    buf.append(chunk)
                    if time.time() - t1 > tmo * 3: raise TimeoutError(f"{host} too slow (over {tmo * 3}s)")
            out = b"".join(buf).decode("utf-8", "replace")
            HOST_FAILS[host] = 0
            return out
        except urllib.error.HTTPError as e:
            err = e
            if e.code in (400, 401, 403, 404, 410): raise   # won't fix itself on a retry, and the host is up
            if e.code == 429:                                # rate limited: slow this host down for everyone
                with _PACE_LOCK: PACE[host] = min(2.0, PACE.get(host, 0.3) * 2)
                time.sleep(3)
        except Exception as e:
            err = e
        if i < tries - 1:
            if time.time() - T0 > FETCH_BUDGET: break
            time.sleep(2 * (i + 1))
    HOST_FAILS[host] = HOST_FAILS.get(host, 0) + 1
    raise err

FRED_CACHE = {}     # last good copy of every FRED series, from the previous published fred_cache.json
FRED_GOT = {}       # what this run will save as the next fred_cache.json
CACHE_MAX_AGE = 21  # days: older saved copies are not used

def load_fred_cache():
    if MOCK or not (REPO and "/" in REPO): return {}
    owner, repo = REPO.split("/", 1)
    try:
        j = json.loads(http(f"https://{owner.lower()}.github.io/{repo}/fred_cache.json", tries=2))
        return j.get("s", {}) if isinstance(j, dict) else {}
    except Exception as e:
        print(f"No FRED cache yet ({e})")
        return {}

def cache_pack(rows):
    """[(date, val)] -> [first_ordinal, [day gaps], [values]] (compact JSON)."""
    o = [d.toordinal() for d, _ in rows]
    return [o[0], [b - a for a, b in zip(o, o[1:])], [round(v, 6) for _, v in rows]]

def cache_unpack(p):
    o, out = p[0], []
    for i, v in enumerate(p[2]):
        if i: o += p[1][i - 1]
        out.append((dt.date.fromordinal(o), v))
    return out

def _fred_rows(series_id, start, use_api):
    if use_api:
        q = urllib.parse.urlencode({"series_id": series_id, "api_key": FRED_KEY,
                                    "file_type": "json", "observation_start": start})
        obs = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + q))["observations"]
        rows = [(o["date"], o["value"]) for o in obs]
    else:
        rows = list(csv.reader(io.StringIO(http(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}&cosd={start}"))))[1:]
    out = []
    for d, v in rows:
        try:
            out.append((dt.date.fromisoformat(d), float(v)))
        except ValueError:
            pass
    return out

def fred(series_id, days=1200):
    """List of (date, float) ascending. Tries both FRED endpoints, then the last good saved copy. Empty list on failure."""
    if MOCK:
        out = mock_fred(series_id, days)
        hlog("FRED", series_id, bool(out), out[-1][0] if out else None, n=len(out))
        FRED_GOT[series_id] = out
        return out
    start_d = TODAY - dt.timedelta(days=days); start = start_d.isoformat()
    err = "no observations"
    for use_api in ([True, False] if FRED_KEY else [False]):
        try:
            out = _fred_rows(series_id, start, use_api)
            if out:
                hlog("FRED", series_id, True, out[-1][0], n=len(out))
                FRED_GOT[series_id] = out
                return out
        except Exception as e:
            err = str(e)[:90]
            print(f"FRED {series_id} failed via {'API' if use_api else 'CSV'}: {e}")
    # both live routes failed: fall back to the last good copy, if it's recent enough
    try:
        old = cache_unpack(FRED_CACHE[series_id]) if series_id in FRED_CACHE else []
    except Exception:
        old = []
    if old and (TODAY - old[-1][0]).days <= CACHE_MAX_AGE:
        out = [r for r in old if r[0] >= start_d]
        FRED_GOT[series_id] = old
        HEALTH[("FRED", series_id)] = dict(src="FRED", name=series_id, ok=True, last=out[-1][0], n=len(out), cached=True,
                                           note=f"Live download failed ({err}), so this uses the last good copy, through {out[-1][0].strftime('%b %-d')}. It retries every hour.")
        return out
    hlog("FRED", series_id, False, note=err)
    return []

STOOQ = {"GC=F": "xauusd", "SI=F": "xagusd", "BTC-USD": "btcusd", "JPY=X": "usdjpy", "EURUSD=X": "eurusd"}

def prices(sym):
    """dict(price, prev, closes, series[(date, close)], high52, src) or None."""
    if MOCK:
        p = mock_prices(sym)
        hlog("Yahoo", sym, True, p["series"][-1][0], n=len(p["series"]))
        return p
    try:
        j = json.loads(http(f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}?range=1y&interval=1d"))
        r = j["chart"]["result"][0]; m = r["meta"]
        q = r["indicators"]["quote"][0]
        rows = [(dt.datetime.fromtimestamp(t, dt.timezone.utc).date(), c, h)
                for t, c, h in zip(r["timestamp"], q["close"], q["high"]) if c is not None]
        closes = [c for _, c, _ in rows]
        price = m.get("regularMarketPrice") or closes[-1]
        mkt_day = dt.datetime.fromtimestamp(m.get("regularMarketTime", 0) or 0, dt.timezone.utc).date()
        prev = closes[-2] if rows[-1][0] == mkt_day and len(closes) > 1 else closes[-1]
        hi = m.get("fiftyTwoWeekHigh") or max(h for _, _, h in rows if h is not None)
        series = [(d, c) for d, c, _ in rows]
        if series[-1][0] == mkt_day: series[-1] = (mkt_day, price)
        hlog("Yahoo", sym, True, series[-1][0], n=len(series))
        return {"price": price, "prev": prev, "closes": closes, "series": series,
                "high52": max(hi, price), "src": "Yahoo Finance"}
    except Exception as e:
        print(f"Yahoo {sym} failed: {e}; trying Stooq")
    try:
        s = STOOQ.get(sym, sym.lower().replace("-", ".") + ".us")
        rows = list(csv.DictReader(io.StringIO(http(f"https://stooq.com/q/d/l/?s={s}&i=d"))))
        rows = [r for r in rows if r.get("Close") not in (None, "", "N/D")][-260:]
        series = [(dt.date.fromisoformat(r["Date"]), float(r["Close"])) for r in rows]
        closes = [c for _, c in series]
        hlog("Yahoo", sym, True, series[-1][0], note="Yahoo failed; using the Stooq backup (end of day)", n=len(series))
        return {"price": closes[-1], "prev": closes[-2], "closes": closes, "series": series,
                "high52": max(float(r["High"]) for r in rows), "src": "Stooq (end of day)"}
    except Exception as e:
        print(f"Stooq {sym} failed: {e}")
        hlog("Yahoo", sym, False, note="Yahoo and Stooq both failed")
        return None

def ebp():
    """Gilchrist-Zakrajsek excess bond premium from the Fed (monthly CSV). Returns (ebp_series, recession_prob_series)."""
    if MOCK:
        random.seed("ebp"); e, pr = [], []
        for i in range(60):
            d = TODAY - days(30 * (59 - i)); v = 0.05 + 0.25 * math.sin(i / 7) + random.gauss(0, 0.05)
            e.append((d, v)); pr.append((d, 0.25 + v * 0.3))
        return e, pr
    try:
        text = http("https://www.federalreserve.gov/econres/notes/feds-notes/ebp_csv.csv")
        rows = list(csv.reader(io.StringIO(text.lstrip("\ufeff"))))
        head = [h.strip().lower() for h in rows[0]]
        di = next(i for i, h in enumerate(head) if "date" in h)
        ei = next(i for i, h in enumerate(head) if h == "ebp" or ("ebp" in h and "prob" not in h))
        pi = next((i for i, h in enumerate(head) if "prob" in h), None)
        e, pr = [], []
        for r in rows[1:]:
            if len(r) <= ei: continue
            raw = r[di].strip(); d = None
            for f in ("%Y-%m-%d", "%m/%d/%Y", "%Y-%m", "%b %Y", "%Y%m"):
                try: d = dt.datetime.strptime(raw, f).date(); break
                except ValueError: pass
            if not d: continue
            try: e.append((d, float(r[ei])))
            except ValueError: continue
            if pi is not None:
                try: pr.append((d, float(r[pi])))
                except ValueError: pass
        return e, pr
    except Exception as ex:
        print(f"EBP failed: {ex}")
        return [], []

def prices_long(sym):
    """Monthly (date, close) history, as long as Yahoo has it. Used for the red-zone percentiles."""
    if MOCK:
        random.seed(sym + "L"); x, out = 20.0, []
        for i in range(12 * 70):
            x *= 1 + random.gauss(0.006, 0.042); out.append((dt.date(1956, 1, 1) + dt.timedelta(days=int(i * 30.44)), x))
        return out
    try:
        j = json.loads(http(f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}?range=max&interval=1mo"))
        r = j["chart"]["result"][0]
        return [(dt.datetime.fromtimestamp(t, dt.timezone.utc).date(), c)
                for t, c in zip(r["timestamp"], r["indicators"]["quote"][0]["close"]) if c is not None]
    except Exception as e:
        print(f"Yahoo long {sym} failed: {e}")
        return []

# ---- DailyJobCuts.com: a hand-curated daily list of announced US layoffs. No data feed, so we read the
# pages once a day (reusing the copy we published earlier that day) and tally announced cuts by week.
MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"]
DJC_SLUGS = [["jan"], ["feb"], ["mar", "march"], ["apr", "april"], ["may"], ["june", "jun"], ["july", "jul"], ["aug"],
             ["sept", "sep"], ["oct"], ["nov"], ["dec"]]
DATE_RE = re.compile(r"^(" + "|".join(MONTHS) + r")\s+(\d{1,2})\s*,\s*(\d{4})")
EST_RE = re.compile(r"(\w{3,9})\.?\s+U\.?S\.?\s+Layoff\s+Est\.?\s*-\s*([\d,]+)", re.I)
DJC_NOT_CUTS = re.compile(r"(?i)\bhir(e|es|ed|ing)\b|\bto add\b|\badding\b|\bnew jobs\b")
DJC_ABROAD = re.compile(r"(?i)\(\s*(international|global|worldwide|europe|uk|u\.k\.|england|germany|france|canada|india|china|japan|"
                        r"australia|ireland|mexico|netherlands|sweden|switzerland|israel|korea|brazil|spain|italy|singapore|denmark|finland|poland)\s*\)")
DJC_SITES = re.compile(r"(?i)\d\s+(?:\w+\s)?(stores?|locations?|restaurants?|branch(es)?|sites?|plants?|clinics?|offices?)\b")
DJC_CAP = 5000   # one giant announcement (often global or spread over years) shouldn't swing the weekly read

def djc_parse(page):
    t = re.sub(r"(?is)<(script|style).*?</\1>", " ", page)
    t = re.sub(r"(?i)<br\s*/?>|</(p|li|div|tr|td|h\d|ul|table)>", "\n", t)
    t = html.unescape(re.sub(r"<[^>]+>", " ", t))
    entries, ests, day = [], {}, None
    for m in EST_RE.finditer(t):
        ests[m.group(1)[:3].title()] = int(m.group(2).replace(",", ""))
    for raw in t.split("\n"):
        line = re.sub(r"\s+", " ", raw).strip()
        if not line: continue
        low = line.lower()
        m = DATE_RE.match(line)
        if m:
            try: day = dt.date(int(m.group(3)), MONTHS.index(m.group(1)) + 1, int(m.group(2)))
            except ValueError: day = None
            continue
        # No section tracking: the site's headings come and go (the hiring list is now an image), and a stray nav word
        # used to switch off whole pages. Hiring news is dropped by keyword; closings count, since they cut jobs too.
        if day is None or " - " not in line or " est." in low: continue
        name, rest = line.split(" - ", 1)
        if name.lower().startswith("update") or rest.strip().startswith("+") or len(name) > 90: continue
        if DJC_NOT_CUTS.search(rest) and not re.search(r"(?i)lay\s?off|cut", rest): continue   # e.g. "AI helped avoid 9,500 hires"
        if DJC_ABROAD.search(name): continue    # DJC tags non-US cuts; claims and DJC's own estimate are US-only
        jobs = None
        if DJC_SITES.search(rest) and not re.search(r"(?i)job|employee|worker|staff|layoff|position", rest):
            entries.append((day, name.strip(), None)); continue      # "12 stores" is a count of locations, not jobs
        jm = re.search(r"(?i)(\d{1,3}(?:,\d{3})+|\d+)\+?\s*(?:\w+\s)?(jobs|employees|workers|positions|layoffs|staff)", rest)
        if jm:   # "closing 2 plants, 500 jobs" -> 500
            entries.append((day, name.strip(), int(jm.group(1).replace(",", "")))); continue
        for n in re.finditer(r"(\d{1,3}(?:,\d{3})+|\d+)(\+)?", rest):
            after = rest[n.end():n.end() + 9].lower()
            if after.lstrip().startswith(("%", "percent")): break
            v = int(n.group(1).replace(",", ""))
            if 1990 <= v <= 2040 and "," not in n.group(1): continue
            jobs = v; break
        entries.append((day, name.strip(), jobs))
    return entries, ests

def djc():
    if MOCK:
        random.seed("djc"); out = []
        for i in range(100):
            d = TODAY - days(i)
            if d.weekday() < 5:
                for k in range(random.randint(2, 8)):
                    out.append((d, f"Co{i}-{k}", random.choice([None, random.randint(20, 900)])))
        return dict(entries=out, ests={"Sep": 13156, "Oct": 13956, "Nov": 12503}, fetched=str(TODAY), ok=True)
    if REPO and "/" in REPO:
        owner, repo = REPO.split("/", 1)
        try:
            prev = json.loads(http(f"https://{owner.lower()}.github.io/{repo}/djc.json", tries=1))
            if prev.get("fetched") == str(TODAY) and prev.get("entries"):
                prev["entries"] = [(dt.date.fromisoformat(d), n, j) for d, n, j in prev["entries"]]
                print("DailyJobCuts: reusing today's copy"); return prev
        except Exception:
            pass
    urls = ["https://www.dailyjobcuts.com/"]
    y, m = TODAY.year, TODAY.month
    for _ in range(3):
        m -= 1
        if m == 0: y, m = y - 1, 12
        urls.append([f"https://www.dailyjobcuts.com/layoffs-{slug}.htm" for slug in DJC_SLUGS[m - 1]])
    seen, entries, ests = set(), [], {}
    for u in urls:
        for url in ([u] if isinstance(u, str) else u):
            try:
                page = http(url, tries=2)
            except Exception:
                continue
            es, est = djc_parse(page); ests.update(est)
            for d, n, j in es:
                if (d, n) not in seen and d <= TODAY:
                    seen.add((d, n)); entries.append((d, n, j))
            break
    ok = len(entries) >= 20
    print(f"DailyJobCuts: {len(entries)} entries parsed" + ("" if ok else " (too few; tile hidden)"))
    return dict(entries=entries, ests=ests, fetched=str(TODAY), ok=ok)

def djc_weeks(dj, n=13):
    """Last n Monday-start weeks: list of dict(start, jobs, count, partial)."""
    this_mon = TODAY - days(TODAY.weekday())
    weeks = []
    for k in range(n - 1, -1, -1):
        a = this_mon - days(7 * k); b = a + days(6)
        es = [e for e in dj["entries"] if a <= e[0] <= b]
        weeks.append(dict(start=a, jobs=sum(e[2] or 0 for e in es), jobs_c=sum(min(e[2] or 0, DJC_CAP) for e in es),
                          count=len(es), partial=(k == 0)))
    # weeks we probably failed to read: no entries at all, or far fewer than a typical week
    counts = sorted(w["count"] for w in weeks if not w["partial"] and w["count"] > 0)
    med = counts[len(counts) // 2] if counts else 0
    for w in weeks:
        w["gap"] = (not w["partial"]) and (w["count"] == 0 or (med > 0 and w["count"] < 0.35 * med))
    return weeks

DJC_MON = [m[:3] for m in MONTHS]

def est_months(ests):
    """DailyJobCuts' own US layoff estimates for the last 3 completed months, oldest first: [(first of month, jobs)]."""
    out = []
    for k in range(1, 4):
        mm, yy = TODAY.month - k, TODAY.year
        if mm <= 0: mm += 12; yy -= 1
        v = (ests or {}).get(DJC_MON[mm - 1])
        if num(v) and v > 0: out.append((dt.date(yy, mm, 1), v))
    return sorted(out)

def layoff_trend(weeks, dj):
    """Announced-layoff trend. Primary: DJC's own monthly US estimate (latest completed month vs the two before).
    Fallback: our weekly tally, skipping weeks we failed to read and capping single announcements."""
    res = dict(trend=None, chg=None, src=None, wchg=None, mchg=None, months=[], big=[], gaps=0, tone="grey", cur=None)
    full = [w for w in weeks if not w["partial"]]
    res["gaps"] = sum(1 for w in full if w.get("gap"))
    rec = [w for w in full[-4:] if not w.get("gap")]; base = [w for w in full[-12:-4] if not w.get("gap")]
    if len(rec) >= 2 and len(base) >= 4:
        ra = sum(w["jobs_c"] for w in rec) / len(rec); ba = sum(w["jobs_c"] for w in base) / len(base)
        if ba: res["wchg"] = ra / ba - 1
        res["ra"] = ra
    ms = est_months(dj.get("ests"))
    res["months"] = ms
    pm = (TODAY.replace(day=1) - days(1)).replace(day=1)   # last completed month; older months alone would be stale
    if ms and ms[-1][0] == pm:
        if len(ms) >= 3: res["mchg"] = ms[-1][1] / ((ms[-2][1] + ms[-3][1]) / 2) - 1
        elif len(ms) == 2: res["mchg"] = ms[-1][1] / ms[-2][1] - 1
    cur = (dj.get("ests") or {}).get(DJC_MON[TODAY.month - 1])
    res["cur"] = cur if num(cur) and cur > 0 else None
    cut = TODAY - days(28)
    res["big"] = sorted([e for e in dj.get("entries", []) if e[0] >= cut and (e[2] or 0) >= DJC_CAP], key=lambda e: -e[2])[:3]
    if num(res["mchg"]): chg, src = res["mchg"], "monthly"
    elif num(res["wchg"]): chg, src = res["wchg"], "weekly"
    else: return res
    res.update(chg=chg, src=src, trend="Rising" if chg >= 0.20 else "Easing" if chg <= -0.15 else "Steady",
               tone="red" if chg >= 0.20 else "yellow" if chg >= 0.10 else "green")
    return res

# White-collar fields on Indeed (postings index, Feb 1 2020 = 100), the jobs most exposed to AI.
WHITE_COLLAR = [("IHLIDXUSTPSOFTDEVE", "Software development"), ("IHLIDXUSTPITOPHE", "IT operations & helpdesk"),
                ("IHLIDXUSTPMECO", "Media & communications"), ("IHLIDXUSTPMARK", "Marketing"),
                ("IHLIDXUSTPCUSTSERV", "Customer service"), ("IHLIDXUSTPADMIASSI", "Administrative assistance"),
                ("IHLIDXUSTPHUMARESO", "Human resources"), ("IHLIDXUSTPACCO", "Accounting"),
                ("IHLIDXUSTPBAFI", "Banking & finance"), ("IHLIDXUSTPLEGA", "Legal")]

# ---- prediction markets (Kalshi + Polymarket), free public data, no keys
KALSHI_HOSTS = ["https://api.elections.kalshi.com/trade-api/v2", "https://external-api.kalshi.com/trade-api/v2"]
# Polymarket watch list: (label, search words, words that must all appear in the question, words that win ties)
POLY_WATCH = [("US recession", "US recession", ["recession"], ["2027"]),
              ("Bitcoin to $40k (Howell's risk case)", "Bitcoin 40,000", ["bitcoin", "40"], ["dip", "below", "2026", "2027"]),
              ("Strait of Hormuz", "Strait of Hormuz", ["hormuz"], ["normal", "reopen"])]
MON3 = {m: i + 1 for i, m in enumerate(["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"])}

def _f(x):
    try: return float(x)
    except (TypeError, ValueError): return None

def kalshi_prob(m):
    for a, b in [("yes_bid_dollars", "yes_ask_dollars"), ("yes_bid", "yes_ask")]:
        lo, hi = _f(m.get(a)), _f(m.get(b))
        if num(lo, hi) and hi > 0:
            p = (lo + hi) / 2
            return p / 100 if p > 1.0001 else p
    for k in ("last_price_dollars", "last_price"):
        v = _f(m.get(k))
        if num(v): return v / 100 if v > 1.0001 else v
    return None

def fed_bucket(label):
    t = label.lower().replace(" ", "")
    if "maintain" in t or "hold" in t or "nochange" in t or "unchanged" in t: return "hold"
    big = ">25" in t or "50" in t or "morethan25" in t
    if "hike" in t or "raise" in t or "increase" in t: return "hike_big" if big else "hike25"
    if "cut" in t or "lower" in t or "decrease" in t: return "cut_big" if big else "cut25"
    return None

def kalshi_fed():
    """Next three FOMC meetings: list of dict(date, label, odds{bucket: p}, volume)."""
    if MOCK:
        base = [dict(hike_big=0.08, hike25=0.89, hold=0.03, cut25=0.0, cut_big=0.0),
                dict(hike_big=0.03, hike25=0.31, hold=0.62, cut25=0.04, cut_big=0.0),
                dict(hike_big=0.01, hike25=0.15, hold=0.66, cut25=0.17, cut_big=0.01)]
        ds = [dt.date(2026, 12, 9), dt.date(2027, 1, 27), dt.date(2027, 3, 17)]
        return [dict(date=d, label=d.strftime("%b %-d"), odds=o, ticker="mock") for d, o in zip(ds, base)]
    for host in KALSHI_HOSTS:
        try:
            j = json.loads(http(f"{host}/markets?series_ticker=KXFEDDECISION&status=open&limit=200", tries=2))
            ev, closes = {}, {}
            for m in j.get("markets", []):
                et = m.get("event_ticker") or ""
                lab = m.get("yes_sub_title") or m.get("subtitle") or m.get("title") or ""
                b, p = fed_bucket(lab), kalshi_prob(m)
                if not b or not num(p): continue
                ev.setdefault(et, {}).setdefault(b, 0.0); ev[et][b] += p
                ct = (m.get("close_time") or m.get("expected_expiration_time") or "")[:10]
                if ct: closes[et] = min(closes.get(et, ct), ct)
            out = []
            for et, odds in ev.items():
                mm = re.search(r"-(\d{2})([A-Z]{3})(\d{2})?$", et)
                if not mm or mm.group(2) not in MON3: continue
                d = dt.date(2000 + int(mm.group(1)), MON3[mm.group(2)], int(mm.group(3)) if mm.group(3) else 15)
                try:
                    cd = dt.date.fromisoformat(closes[et])
                    if abs((cd - d).days) <= 31: d = cd
                except Exception:
                    pass
                tot = sum(odds.values()) or 1
                out.append(dict(date=d, label=d.strftime("%b %-d, %Y"), odds={k: v / tot for k, v in odds.items()}, ticker=et))
            out.sort(key=lambda x: x["date"])
            if out: return out[:3]
        except Exception as e:
            print(f"Kalshi {host} failed: {e}")
    return []

def poly_watch():
    """Returns list of dict(label, question, p_yes, end, volume, url)."""
    if MOCK:
        return [dict(label="US recession", question="US recession by end of 2027?", p=0.24, end="2027-12-31", volume=850000, url=""),
                dict(label="Bitcoin to $40k (Howell's risk case)", question="Will Bitcoin dip to $40,000 by December 31, 2026?", p=0.11, end="2026-12-31", volume=2.1e6, url=""),
                dict(label="Strait of Hormuz", question="Strait of Hormuz traffic returns to normal by December 31?", p=0.20, end="2026-12-31", volume=1.5e6, url="")]
    out = []
    for label, q, must, prefer in POLY_WATCH:
        try:
            j = json.loads(http("https://gamma-api.polymarket.com/public-search?" + urllib.parse.urlencode({"q": q, "limit_per_type": 20}), tries=2))
            cands = []
            for ev in j.get("events", []) or []:
                for m in ev.get("markets", []) or []:
                    qq = (m.get("question") or "").lower()
                    if m.get("closed") or not all(w in qq for w in must): continue
                    try:
                        outs = json.loads(m.get("outcomes") or "[]"); prs = [float(x) for x in json.loads(m.get("outcomePrices") or "[]")]
                    except Exception:
                        continue
                    if "Yes" not in outs or len(prs) != len(outs): continue
                    endd = (m.get("endDate") or ev.get("endDate") or "")[:10]
                    if endd and endd < str(TODAY): continue
                    vol = _f(m.get("volume")) or _f(m.get("volumeNum")) or 0
                    score = sum(1 for w in prefer if w in qq) * 1e9 + vol
                    cands.append((score, dict(label=label, question=m.get("question"), p=prs[outs.index("Yes")], end=endd, volume=vol,
                                              url=f"https://polymarket.com/event/{ev.get('slug')}" if ev.get("slug") else "")))
            if cands:
                out.append(max(cands, key=lambda c: c[0])[1])
        except Exception as e:
            print(f"Polymarket '{q}' failed: {e}")
    return out

# ---- history: one snapshot every few hours, carried forward through the published site
def load_history():
    if MOCK:
        return []
    if REPO and "/" in REPO:
        owner, repo = REPO.split("/", 1)
        try:
            h = json.loads(http(f"https://{owner.lower()}.github.io/{repo}/history.json", tries=2))
            if isinstance(h, list): return h
        except Exception as e:
            print(f"No previous history ({e}); starting fresh")
    return []

def save_history(hist, snap):
    hist = [h for h in hist if isinstance(h, dict) and "t" in h]
    if hist:
        last_t = dt.datetime.fromisoformat(hist[-1]["t"])
        if (NOW - last_t).total_seconds() < 3 * 3600: hist[-1] = snap
        else: hist.append(snap)
    else:
        hist.append(snap)
    cutoff = NOW - dt.timedelta(days=120)
    return [h for h in hist if dt.datetime.fromisoformat(h["t"]) >= cutoff]

# =========================================================================== sample data (testing only)

MOCK_BASE = {
    "DGS10": 5.1, "DGS30": 5.45, "DGS2": 4.35, "DFII10": 2.85, "T10Y3M": 0.8, "SOFR": 4.42, "IORB": 4.40,
    "BAMLH0A0HYM2": 3.45, "BAMLC0A0CM": 0.95, "BAMLH0A3HYC": 13.2, "DRTSCILM": 2.0, "NFCI": -0.48,
    "STLFSI4": -0.85, "VIXCLS": 23.0, "DTWEXBGS": 128.0, "DCOILBRENTEU": 92.0, "DFF": 4.58,
    "WALCL": 6.5e6, "SAHMREALTIME": 0.07, "ICSA": 205000, "CCSA": 1.70e6, "U6RATE": 7.9,
    "PSAVERT": 3.8, "DRCCLACBS": 2.9, "T10YIE": 2.2, "CPIAUCSL": 330.0, "A091RC1Q027SBEA": 1250.0,
    "FGRECPT": 5600.0, "FYFSGDA188S": -5.8, "GFDEGDQ188S": 121.0, "DEXJPUS": 152.0,
    "IRLTLT01JPM156N": 1.95, "WFRBST01134": 31.0, "WFRBSB50215": 2.5, "LNS14000036": 8.6,
    "CES6054150001": 2550.0, "USINFO": 2900.0, "TEMPHELPS": 2500.0, "JTSQUR": 1.9,
    "CUSR0000SAF11": 320.0, "CUSR0000SAH1": 420.0, "CUSR0000SEHF01": 290.0, "CUSR0000SAS4": 520.0, "AHETPI": 31.5,
    "UMCSENT": 54.0, "DRCRELEXFACBS": 1.6, "T10Y2Y": 0.55, "RIFSPPFAAD90NB": 4.35, "DTB3": 4.20,
    "DRTSCLCC": 4.0, "NFCICREDIT": -0.3, "NFCILEVERAGE": -0.2, "IC4WSA": 210000, "JTSLDR": 1.0,
    "IHLIDXUS": 106.0, "IHLIDXUSTPSOFTDEVE": 81.7, "TDSP": 11.3, "BCNSDODNS": 2.1e7, "CMDEBT": 1.9e4,
    "CSUSHPINSA": 330.0, "GDP": 31000.0, "IHLIDXUSTPITOPHE": 70.0, "IHLIDXUSTPMECO": 67.2, "IHLIDXUSTPMARK": 78.0,
    "IHLIDXUSTPCUSTSERV": 87.5, "IHLIDXUSTPADMIASSI": 92.2, "IHLIDXUSTPHUMARESO": 99.3, "IHLIDXUSTPACCO": 107.5,
    "IHLIDXUSTPBAFI": 107.2, "IHLIDXUSTPLEGA": 125.3, "WTREGEN": 850000.0, "RRPONTSYD": 8.0, "WRESBAL": 3.05e6,
    "ECBASSETSW": 6.2e6, "WMTSECL1": 2.6e6, "DPSACBW027SBOG": 19900.0, "DPSSCBW027SBOG": 5715.0, "CORALACBS": 0.66, "DRBLACBS": 1.3,
    "MEDLISPRIUS": 420000.0, "PRIREDCOUUS": 394000.0, "ACTLISCOUUS": 1.08e6, "MSACSR": 9.1, "MORTGAGE30US": 6.6,
    "BAMLEMCBPIOAS": 1.94, "PFOODINDEXM": 137.0, "TTLCONS": 2.16e6, "PRRESCONS": 8.6e5, "PNRESCONS": 7.4e5,
    "HOUST": 1300.0, "USCONS": 8300.0, "TRUCKD11": 113.7, "FRGSHPUSM649NCIS": 1.056, "CES4348400001": 1520.0, "WLCFLPCL": 9125.0, "DEXCHUS": 6.67, "GDPNOW": 1.6, "DEXUSEU": 1.15, "JPNASSETS": 7.4e6, "THREEFYTP10": 0.95, "USALOLITOAASTSAM": 100.96,
    "NOCDFSA066MSFRBPHI": -0.4, "NOCDINA066MNFRBNY": 9.9, "PERMIT": 1295.0, "SUBLPDRCSN": 8.8, "STDSAUTO": -2.1,
    "NFCIRISK": -0.53, "NCBEILQ027S": 8.3e7,
    "WSHOBL": 580660.0, "WSHOSHO": 6.47e6, "WLCFLL": 9284.0, "WORAL": 1.0, "SWPT": 146.0, "RPONTSYD": 8.2, "RPONTTLD": 9.5, "RPONMBSD": 1.0,
    "SOFR99": 4.58, "TASACBW027SBOG": 4827.0, "T5YIFR": 2.13, "IOER": 0.5, "INDPRO": 103.5, "RRSFS": 228000.0,
    "PAYEMS": 160500.0, "W875RX1": 17400.0, "IRLTLT01ITM156N": 3.55, "IRLTLT01FRM156N": 3.45, "IRLTLT01DEM156N": 2.70}
MOCK_STEP = {"WALCL": 7, "ICSA": 7, "CCSA": 7, "NFCI": 7, "STLFSI4": 7, "DRCCLACBS": 91, "DRTSCILM": 91,
             "A091RC1Q027SBEA": 91, "FGRECPT": 91, "GFDEGDQ188S": 91, "FYFSGDA188S": 365,
             "WFRBST01134": 91, "WFRBSB50215": 91, "DRCRELEXFACBS": 91, "DRTSCLCC": 91, "NFCICREDIT": 7,
             "NFCILEVERAGE": 7, "IC4WSA": 7, "TDSP": 91, "BCNSDODNS": 91, "CMDEBT": 91, "GDP": 91,
             "WTREGEN": 7, "WRESBAL": 7, "ECBASSETSW": 7, "WMTSECL1": 7, "DPSACBW027SBOG": 7, "DPSSCBW027SBOG": 7, "CORALACBS": 91, "DRBLACBS": 91,
    "MEDLISPRIUS": 30, "PRIREDCOUUS": 30, "ACTLISCOUUS": 30, "MSACSR": 30, "MORTGAGE30US": 7, "PFOODINDEXM": 30, "TTLCONS": 30, "PRRESCONS": 30, "PNRESCONS": 30,
    "HOUST": 30, "USCONS": 30, "TRUCKD11": 30, "FRGSHPUSM649NCIS": 30, "CES4348400001": 30, "WLCFLPCL": 7, "GDPNOW": 91, "THREEFYTP10": 7, "SUBLPDRCSN": 91, "STDSAUTO": 91,
             "NFCIRISK": 7, "NCBEILQ027S": 91, "WSHOBL": 7, "WSHOSHO": 7, "WLCFLL": 7, "WORAL": 7, "SWPT": 7,
             "TASACBW027SBOG": 7}
MOCK_MONTHLY = {"U6RATE", "PSAVERT", "SAHMREALTIME", "CPIAUCSL", "IRLTLT01JPM156N", "LNS14000036",
                "CES6054150001", "USINFO", "TEMPHELPS", "JTSQUR", "CUSR0000SAF11", "CUSR0000SAH1",
                "CUSR0000SEHF01", "CUSR0000SAS4", "AHETPI", "UMCSENT", "JTSLDR", "CSUSHPINSA", "JPNASSETS",
                "USALOLITOAASTSAM", "NOCDFSA066MSFRBPHI", "NOCDINA066MNFRBNY", "PERMIT", "INDPRO", "RRSFS", "PAYEMS", "W875RX1",
                "IRLTLT01ITM156N", "IRLTLT01FRM156N", "IRLTLT01DEM156N"}
MOCK_TREND = {"CPIAUCSL": 0.0025, "CUSR0000SAF11": 0.0025, "CUSR0000SAH1": 0.003, "CUSR0000SEHF01": 0.004,
              "CUSR0000SAS4": 0.003, "AHETPI": 0.003, "CES6054150001": -0.002, "USINFO": -0.001, "TEMPHELPS": -0.004,
              "BCNSDODNS": 0.012, "CMDEBT": 0.013, "CSUSHPINSA": 0.004, "GDP": 0.012, "NCBEILQ027S": 0.02}

def mock_fred(sid, days):
    rnd = random.Random(sid)
    base = MOCK_BASE[sid]
    step = MOCK_STEP.get(sid, 30 if sid in MOCK_MONTHLY else 1)
    n = days // step
    out = []
    for i in range(n):
        d = TODAY - dt.timedelta(days=(n - i) * step)
        k = n - 1 - i
        if sid in MOCK_TREND:
            v = base * (1 - MOCK_TREND[sid]) ** k
        else:
            v = base + math.sin(i / 9) * abs(base) * 0.03 + rnd.gauss(0, abs(base) * 0.01 + 0.005)
        out.append((d, v))
    out[-1] = (out[-1][0], base)
    return out

def mock_prices(sym):
    rnd = random.Random(sym)
    p = {"GC=F": 3850, "SI=F": 47, "BTC-USD": 64500, "JPY=X": 152.0, "^MOVE": 104.0, "BZ=F": 93.0, "HG=F": 5.1, "EURUSD=X": 1.12, "CNY=X": 6.67, "TTF=F": 38.0, "NBIS": 95.0, "9984.T": 9800.0}.get(sym, rnd.uniform(30, 700))
    closes, x = [], 1.0
    drift = rnd.uniform(-0.0012, 0.0012)
    for _ in range(252):
        x *= 1 + rnd.gauss(drift, 0.013); closes.append(x)
    k = p / closes[-1]; closes = [c * k for c in closes]
    series = [(TODAY - dt.timedelta(days=int((251 - i) * 1.45)), c) for i, c in enumerate(closes)]
    return {"price": p, "prev": closes[-2], "closes": closes, "series": series,
            "high52": max(closes) * 1.01, "src": "sample"}

# =========================================================================== helpers

def last(s):
    return s[-1] if s else (None, None)

_AT_CACHE = {}

def at(s, d):
    """Value at or before date d (binary search; series are sorted by date)."""
    if not s: return None
    c = _AT_CACHE.get(id(s))
    if c is None or c[0] is not s or len(c[1]) != len(s):
        c = (s, [x[0] for x in s]); _AT_CACHE[id(s)] = c
    i = bisect.bisect_right(c[1], d)
    return s[i - 1][1] if i else None

def max_between(s, a, b):
    vals = [v for d, v in s if a <= d <= b]
    return max(vals) if vals else None

def min_between(s, a, b):
    vals = [v for d, v in s if a <= d <= b]
    return min(vals) if vals else None

def join(a, b, fn):
    """Combine two date series on a's dates."""
    out, j, bv = [], 0, None
    for d, v in a:
        while j < len(b) and b[j][0] <= d:
            bv = b[j][1]; j += 1
        if bv is not None:
            try: out.append((d, fn(v, bv)))
            except ZeroDivisionError: pass
    return out

def num(*xs):
    return all(isinstance(x, (int, float)) and not math.isnan(x) for x in xs)

def days(n):
    return dt.timedelta(days=n)

def pct(v, signed=True, nd=1):
    if not num(v): return "n/a"
    return f"{'+' if signed and v > 0 else ''}{v*100:.{nd}f}%"

def money(v):
    if not num(v): return "n/a"
    return f"${v:,.0f}" if v >= 1000 else f"${v:,.2f}"

def level(v, direction, y, r):
    """Status from a level. direction 'up' = higher is worse."""
    if not num(v): return N
    if direction == "up":
        return R if v >= r else Y if v >= y else G
    return R if v <= r else Y if v <= y else G

def worst(*sts):
    for s in (R, Y, G):
        if s in sts: return s
    return N

# =========================================================================== system gauges (full list)

def fmt(v, unit, signed=False):
    if not num(v): return "n/a"
    sg = "+" if signed and v > 0 else ""
    if unit == "pct": return f"{sg}{v*100:.1f}%"
    if unit == "%": return f"{sg}{v:.2f}%"
    if unit == "$": return f"{sg}${v:,.2f}"
    if unit == "bp": return f"{sg}{v:.0f} bp"
    if unit == "k": return f"{sg}{v:,.0f}k"
    if unit == "M": return f"{sg}{v:.2f}M"
    if unit == "net %": return f"{sg}{v:.1f}%"
    if unit == "x": return f"{sg}{v:.2f}x"
    if unit == "$B": return f"{sg}${v:,.1f}B"
    if unit == "pp": return f"{sg}{v * 100:.1f} pts"
    if unit == "Mbbl": return f"{sg}{v:,.0f}M bbl"
    if unit == "eur": return f"{sg}\u20ac{v:,.0f}"
    return f"{sg}{v:.2f}"

def g_level(sid, scale=1.0):
    return lambda S, t: (at(S[sid], t) * scale) if num(at(S[sid], t)) else None

def g_spread(a, b):
    return lambda S, t: (at(S[a], t) - at(S[b], t)) * 100 if num(at(S[a], t), at(S[b], t)) else None

def g_ratio(a, b):
    return lambda S, t: at(S[a], t) / at(S[b], t) if num(at(S[a], t), at(S[b], t)) else None

def g_change(sid, n):
    return lambda S, t: at(S[sid], t) / at(S[sid], t - days(n)) - 1 if num(at(S[sid], t), at(S[sid], t - days(n))) else None

def g_cpi6(S, t):
    a, b = at(S["CPIAUCSL"], t), at(S["CPIAUCSL"], t - days(170))
    return (a / b) ** 2 - 1 if num(a, b) else None

# (category, name, spark series, value fn(S, t), unit, direction, yellow, red, meaning)
GAUGES = [
    ("Rates & Treasuries", "10-yr Treasury yield", "DGS10", g_level("DGS10"), "%", "up", 4.5, 5.0, "Cost of money for Washington and mortgages."),
    ("Rates & Treasuries", "30-yr Treasury yield", "DGS30", g_level("DGS30"), "%", "up", 4.75, 5.25, "Long-end stress: buyers demanding more to hold US debt."),
    ("Rates & Treasuries", "10-yr real yield (TIPS)", "DFII10", g_level("DFII10"), "%", "up", 2.0, 2.5, "How tight money is after inflation."),
    ("Rates & Treasuries", "10-yr minus 3-mo curve", "T10Y3M", g_level("T10Y3M"), "pts", "down", 0.5, 0.0, "Below 0 (inverted) has come before recessions."),
    ("Rates & Treasuries", "2-yr to 10-yr curve", "T10Y2Y", g_level("T10Y2Y"), "pts", "down", 0.25, 0.0, "Below 0 = inverted. A fast re-steepening as short rates fall (see next row) often marks recession onset."),
    ("Rates & Treasuries", "SOFR minus IORB", "SOFR", g_spread("SOFR", "IORB"), "bp", "up", 0.5, 5, "Above 0 means banks are short of cash: plumbing stress."),
    ("Rates & Treasuries", "Foreign central banks' Treasuries, 3-mo", "WMTSECL1", g_change("WMTSECL1", 91), "pct", "down", -0.01, -0.03, "Treasuries the NY Fed holds for foreign central banks, vs 3 months ago. Falling = the world quietly selling US debt (Gromen's thesis)."),
    ("Rates & Treasuries", "Commercial paper spread", "X:CP", g_level("X:CP"), "bp", "up", 30, 60, "90-day financial commercial paper vs T-bills. Spikes when lenders hoard cash (2008, 2020)."),
    ("Credit", "High-yield bond spread", "BAMLH0A0HYM2", g_level("BAMLH0A0HYM2"), "%", "up", 4.0, 5.0, "Fear in risky corporate debt. The key crash tell."),
    ("Credit", "Investment-grade spread", "BAMLC0A0CM", g_level("BAMLC0A0CM"), "%", "up", 1.3, 1.8, "Stress in blue-chip corporate debt."),
    ("Credit", "CCC junk spread", "BAMLH0A3HYC", g_level("BAMLH0A3HYC"), "%", "up", 9, 12, "Weakest borrowers. Cracks show here first."),
    ("Credit", "CCC vs high-yield ratio", "X:CCCHY", g_level("X:CCCHY"), "x", "up", 3.0, 3.5, "How much worse the weakest borrowers are doing than junk overall. Rising = stress concentrating at the bottom."),
    ("Credit", "Excess bond premium", "X:EBP", g_level("X:EBP"), "pts", "up", 0.25, 0.75, "Credit spreads beyond expected defaults: pure investor fear. Gilchrist and Zakrajsek found it among the best recession predictors (Fed data, monthly)."),
    ("Credit", "Banks tightening business loans", "DRTSCILM", g_level("DRTSCILM"), "net %", "up", 10, 25, "Fed loan officer survey. Credit crunch gauge."),
    ("Credit", "Banks tightening credit cards", "DRTSCLCC", g_level("DRTSCLCC"), "net %", "up", 10, 25, "Fed loan officer survey, consumer side."),
    ("Credit", "Banks tightening CRE loans", "SUBLPDRCSN", g_level("SUBLPDRCSN"), "net %", "up", 10, 25, "Fed loan officer survey: office, retail and other commercial property loans."),
    ("Credit", "Banks tightening auto loans", "STDSAUTO", g_level("STDSAUTO"), "net %", "up", 10, 25, "Fed loan officer survey: car loans."),
    ("Banks", "Small-bank deposits, 3-mo", "DPSSCBW027SBOG", g_change("DPSSCBW027SBOG", 91), "pct", "down", 0.0, -0.02, "Deposits at smaller US banks vs 3 months ago. In 2023 the run hit small and regional banks first."),
    ("Banks", "Regional banks vs S&P, 3-mo", "X:KRESPY", g_change("X:KRESPY", 91), "pct", "down", -0.05, -0.12, "Regional bank stocks (KRE) relative to the S&P 500. A sharp lag = the market pricing loan losses before they're reported."),
    ("Banks", "Bank loan charge-offs", "CORALACBS", g_level("CORALACBS"), "%", "up", 0.8, 1.2, "Share of all bank loans written off as losses (quarterly, annualized). 2009 peaked near 3%."),
    ("Banks", "Business loan delinquency", "DRBLACBS", g_level("DRBLACBS"), "%", "up", 1.5, 2.5, "Bank business loans 30+ days late (quarterly). Where private-credit-style borrowers show up first in bank data."),
    ("Banks", "Bank deposits, 3-mo", "DPSACBW027SBOG", g_change("DPSACBW027SBOG", 91), "pct", "down", 0.0, -0.02, "All US bank deposits vs 3 months ago. A drop is how the 2023 bank runs first showed up."),
    ("Banks", "Fed discount window loans", "WLCFLPCL", g_level("WLCFLPCL", 0.001), "$B", "up", 8, 25, "Emergency borrowing by banks from the Fed (primary credit). Normally a few billion; it hit $153B in March 2023."),
    ("Conditions", "Chicago Fed financial conditions", "NFCI", g_level("NFCI"), "", "up", -0.3, 0.0, "Above 0 = tighter than average."),
    ("Conditions", "St. Louis Fed stress index", "STLFSI4", g_level("STLFSI4"), "", "up", 0.0, 1.0, "Above 0 = above-normal stress."),
    ("Conditions", "NFCI risk component", "NFCIRISK", g_level("NFCIRISK"), "", "up", -0.2, 0.0, "Risk part of the Chicago Fed index: volatility and funding risk. Above 0 = tighter than average."),
    ("Conditions", "NFCI credit component", "NFCICREDIT", g_level("NFCICREDIT"), "", "up", -0.2, 0.0, "Credit part of the Chicago Fed index. Above 0 = tighter than average."),
    ("Conditions", "NFCI leverage component", "NFCILEVERAGE", g_level("NFCILEVERAGE"), "", "up", -0.1, 0.25, "Leverage part of the Chicago Fed index. Rising = leverage building."),
    ("Conditions", "VIX", "VIXCLS", g_level("VIXCLS"), "", "up", 20, 27, "Fear gauge for stocks. Under 20 calm, 20-27 nervous, 27+ stressed, 40+ panic (panic is usually near the bottom, not the start)."),
    ("Conditions", "VIX curve (1-mo vs 3-mo)", "X:VIXT", g_level("X:VIXT"), "x", "up", 0.95, 1.0, "Above 1.0 = inverted: traders paying up for protection right now. Often leads selloffs."),
    ("Conditions", "Market breadth, 3-mo", "X:BREADTH", g_change("X:BREADTH", 90), "pct", "down", -0.03, -0.06, "Equal-weight vs cap-weight S&P (RSP vs SPY). Falling = fewer stocks carrying the index."),
    ("Dollar & oil", "Broad dollar, 3-mo change", "DTWEXBGS", g_change("DTWEXBGS", 90), "pct", "up", 0.02, 0.04, "A fast-rising dollar squeezes global dollar borrowers."),
    ("Global", "Chinese yuan, 3-mo change", "X:CNY", g_change("X:CNY", 91), "pct", "up", 0.02, 0.04, "Yuan per dollar vs 3 months ago. A fast rise means China is letting its currency fall: the 2015 shock channel."),
    ("Dollar & oil", "Brent crude", "DCOILBRENTEU", g_level("DCOILBRENTEU"), "$", "up", 85, 100, "War and supply strain. Feeds inflation."),
    ("Global", "Emerging-market corporate spread", "BAMLEMCBPIOAS", g_level("BAMLEMCBPIOAS"), "%", "up", 2.5, 3.5, "Extra yield on emerging-market company bonds. Weaker countries crack first when the dollar is strong."),
    ("Global", "European natural gas (TTF)", "X:TTF", g_level("X:TTF"), "eur", "up", 50, 80, "Euros per MWh. Europe's energy shock channel; it hit 340 in 2022. Hits France and Germany hardest."),
    ("Global", "Global food prices, 1 yr", "PFOODINDEXM", g_change("PFOODINDEXM", 365), "pct", "up", 0.08, 0.15, "IMF world food price index vs a year ago (monthly). Food spikes drive unrest and inflation abroad."),
    ("Global", "Strategic Petroleum Reserve", "X:SPR", g_level("X:SPR", 0.001), "Mbbl", "down", 350, 300, "America's emergency oil stock. It peaked at 727M bbl in 2009. Below 300M, there's little left to cushion the next supply shock."),
    ("Europe", "Euro area stress (ECB CISS)", "X:CISS_EA", g_level("X:CISS_EA"), "", "up", 0.15, 0.35, "The ECB's own systemic stress index, 0 to 1, across bonds, stocks, money markets, FX and banks. 2011-12 peaked near 0.7; 2022 near 0.35."),
    ("Europe", "France stress (ECB CISS)", "X:CISS_FR", g_level("X:CISS_FR"), "", "up", 0.15, 0.35, "The same stress index for France alone. Daily, so it moves before the monthly bond-spread data."),
    ("Europe", "France vs Germany 10-yr spread", "X:FRDE", g_level("X:FRDE"), "pts", "up", 0.9, 1.5, "Extra yield investors demand to hold French debt over German. It peaked near 1.9 pts in late 2011."),
    ("Europe", "Italy vs Germany 10-yr spread", "X:ITDE", g_level("X:ITDE"), "pts", "up", 1.75, 2.5, "The 2011 crisis gauge. It peaked near 5.5 pts in November 2011."),
    ("Europe", "Euro vs dollar, 3-mo", "X:EUR", g_change("X:EUR", 91), "pct", "down", -0.03, -0.06, "A falling euro makes Europe's dollar debts harder to roll over. A strong dollar is how US stress gets exported to Europe."),
    ("Growth", "GDPNow, this quarter", "GDPNOW", g_level("GDPNOW"), "%", "down", 1.0, 0.0, "Atlanta Fed's running estimate of this quarter's GDP growth, annualized. Below 0 = the economy shrinking now, not just warning signs."),
    ("Growth", "ISM manufacturing PMI", "X:ISM", g_level("X:ISM"), "", "down", 50, 47.5, "The classic factory survey. Above 50 = expanding; below 47.5 has tended to line up with a shrinking overall economy."),
    ("Growth", "ISM manufacturing new orders", "X:ISMNO", g_level("X:ISMNO"), "", "down", 50, 47, "Orders lead production. The most forward-looking piece of the ISM."),
    ("Growth", "ISM services PMI", "X:ISMSVC", g_level("X:ISMSVC"), "", "down", 50, 48, "Services are most of the economy. Below 50 is rare outside recessions."),
    ("Growth", "OECD leading indicator", "USALOLITOAASTSAM", g_level("USALOLITOAASTSAM"), "", "down", 100.0, 99.0, "Free stand-in for the Conference Board LEI. 100 = trend growth; below and falling warns of recession."),
    ("Growth", "Philly Fed new orders", "NOCDFSA066MSFRBPHI", g_level("NOCDFSA066MSFRBPHI"), "", "down", 0, -10, "Factory new orders in the Philadelphia district. Below 0 = shrinking. A free ISM proxy."),
    ("Growth", "NY Fed new orders", "NOCDINA066MNFRBNY", g_level("NOCDINA066MNFRBNY"), "", "down", 0, -10, "Factory new orders in New York State. Below 0 = shrinking."),
    ("Growth", "Building permits, 1 yr", "PERMIT", g_change("PERMIT", 365), "pct", "down", -0.05, -0.15, "Housing permits vs a year ago. Housing usually turns before the economy does."),
    ("Housing", "Home prices, 1 yr (Case-Shiller)", "CSUSHPINSA", g_change("CSUSHPINSA", 365), "pct", "down", 0.0, -0.03, "National home prices vs a year ago (2-month lag). Falling prices hit the wealthy top of the K-shaped economy."),
    ("Housing", "Listing prices, 1 yr (Realtor.com)", "MEDLISPRIUS", g_change("MEDLISPRIUS", 365), "pct", "down", -0.01, -0.04, "Median asking price vs a year ago. Moves a couple of months before Case-Shiller."),
    ("Housing", "Price-cut share of listings, 1-yr change", "X:PRICECUT", lambda S, t: (at(S["X:PRICECUT"], t) - at(S["X:PRICECUT"], t - days(365))) if num(at(S["X:PRICECUT"], t), at(S["X:PRICECUT"], t - days(365))) else None,
        "pp", "up", 0.02, 0.05, "Share of homes for sale with a price cut, vs a year ago. Rising = sellers giving in."),
    ("Housing", "Homes for sale, 1 yr", "ACTLISCOUUS", g_change("ACTLISCOUUS", 365), "pct", "up", 0.10, 0.25, "Active listings vs a year ago. Inventory piling up is how price declines start."),
    ("Housing", "New homes for sale, months' supply", "MSACSR", g_level("MSACSR"), "", "up", 8.0, 9.5, "Months it would take to sell builders' inventory. About 6 is balanced; it hit 12 in 2008-09."),
    ("Housing", "30-yr mortgage rate", "MORTGAGE30US", g_level("MORTGAGE30US"), "%", "up", 6.75, 7.5, "Freddie Mac weekly average. Higher rates shrink what buyers can pay."),
    ("Construction & freight", "Construction spending, 1 yr", "TTLCONS", g_change("TTLCONS", 365), "pct", "down", 0.0, -0.04, "All US construction, public and private, vs a year ago (not inflation adjusted)."),
    ("Construction & freight", "Home building spending, 1 yr", "PRRESCONS", g_change("PRRESCONS", 365), "pct", "down", -0.03, -0.10, "Private residential construction vs a year ago."),
    ("Construction & freight", "Business building spending, 1 yr", "PNRESCONS", g_change("PNRESCONS", 365), "pct", "down", 0.0, -0.05, "Private nonresidential construction vs a year ago. Data centers are inside this, so it can look fine while offices, stores and warehouses shrink."),
    ("Construction & freight", "Housing starts, 1 yr", "HOUST", g_change("HOUST", 365), "pct", "down", -0.05, -0.15, "New homes started vs a year ago. Permits lead, starts confirm."),
    ("Construction & freight", "Construction jobs, 6-mo", "USCONS", g_change("USCONS", 182), "pct", "down", 0.0, -0.01, "Construction employment vs 6 months ago. Builders cut crews before the spending data turns."),
    ("Construction & freight", "Truck tonnage, 1 yr", "TRUCKD11", g_change("TRUCKD11", 365), "pct", "down", -0.02, -0.05, "Freight hauled by truck (American Trucking Associations). Construction materials are a big share."),
    ("Construction & freight", "Cass freight shipments, 1 yr", "FRGSHPUSM649NCIS", g_change("FRGSHPUSM649NCIS", 365), "pct", "down", -0.03, -0.08, "Shipments across all freight modes. Long-running recession tell."),
    ("Construction & freight", "Trucking jobs, 1 yr", "CES4348400001", g_change("CES4348400001", 365), "pct", "down", -0.01, -0.03, "Truck transportation employment vs a year ago."),
    ("Labor", "Sahm rule", "SAHMREALTIME", g_level("SAHMREALTIME"), "", "up", 0.3, 0.5, "0.5 or higher has historically meant recession."),
    ("Labor", "Initial jobless claims", "ICSA", g_level("ICSA", 0.001), "k", "up", 250, 300, "Weekly layoffs."),
    ("Labor", "Continuing claims", "CCSA", g_level("CCSA", 1e-6), "M", "up", 1.95, 2.1, "How hard it is to land the next job."),
    ("Labor", "U-6 underemployment", "U6RATE", g_level("U6RATE"), "%", "up", 8.5, 10, "Broad slack, including part-timers who want more work."),
    ("Households", "Personal savings rate", "PSAVERT", g_level("PSAVERT"), "%", "down", 4.5, 3.5, "Low = consumers running out of cushion."),
    ("Households", "Credit card delinquency", "DRCCLACBS", g_level("DRCCLACBS"), "%", "up", 3.0, 4.0, "Bank card loans 30+ days late (quarterly)."),
    ("Inflation", "CPI, 6-mo annualized", "CPIAUCSL", g_cpi6, "pct", "up", 0.03, 0.04, "Official inflation, recent pace."),
    ("Inflation", "10-yr breakeven inflation", "T10YIE", g_level("T10YIE"), "%", "up", 2.5, 3.0, "What bonds expect inflation to average."),
    ("Fiscal", "Federal interest / receipts", "A091RC1Q027SBEA", g_ratio("A091RC1Q027SBEA", "FGRECPT"), "pct", "up", 0.15, 0.20, "Share of tax revenue eaten by interest (Gromen's core point)."),
    ("Fiscal", "Federal deficit, % of GDP", "FYFSGDA188S", g_level("FYFSGDA188S"), "%", "down", -3, -6, "Annual, fiscal year. Negative = deficit."),
    ("Fiscal", "Federal debt, % of GDP", "GFDEGDQ188S", g_level("GFDEGDQ188S"), "%", "up", 100, 115, "Total public debt vs the economy."),
]

# =========================================================================== crisis core: the six lights
# Each takes (S, P, t) and returns dict(st, value, detail) as of date t.

def L_dollar(S, P, t):
    s = S["DTWEXBGS"]; v, v6, v3 = at(s, t), at(s, t - days(182)), at(s, t - days(91))
    hi = max_between(s, t - days(365), t)
    if not num(v, v6, v3, hi): return dict(st=N, value="n/a", detail="")
    c6, c3 = v / v6 - 1, v / v3 - 1
    st = R if (c6 >= 0.05 or v >= hi * 0.998) else Y if (c6 >= 0.025 or c3 >= 0.02) else G
    return dict(st=st, value=pct(c6), detail=f"6-mo change · {pct(v / hi - 1)} vs 52-wk high")

def L_us10(S, P, t):
    s = S["DGS10"]; v, v1 = at(s, t), at(s, t - days(30))
    if not num(v, v1): return dict(st=N, value="n/a", detail="")
    c = v - v1
    st = R if (v >= 5.5 or c >= 0.5) else Y if (v >= 4.75 or c >= 0.25) else G
    return dict(st=st, value=f"{v:.2f}%", detail=f"{c:+.2f} pts in 1 month")

def L_japan(S, P, t):
    ys = (P.get("JPY=X") or {}).get("series") or S["DEXJPUS"]
    u, u1 = at(ys, t), at(ys, t - days(30))
    j, j6 = at(S["IRLTLT01JPM156N"], t), at(S["IRLTLT01JPM156N"], t - days(182))
    sts, bits = [], []
    if num(u, u1):
        yen = u1 / u - 1  # positive = yen stronger vs dollar
        sts.append(R if yen >= 0.05 else Y if yen >= 0.025 else G); bits.append(f"Yen {pct(yen)} vs $ in 1 mo")
    if num(j, j6):
        jc = j - j6
        sts.append(R if jc >= 0.5 else Y if jc >= 0.25 else G); bits.append(f"JGB {jc:+.2f} pts in 6 mo")
    if not sts: return dict(st=N, value="n/a", detail="")
    return dict(st=worst(*sts), value=f"{j:.2f}%" if num(j) else "n/a", detail="Japan 10-yr · " + " · ".join(bits))

def L_credit(S, P, t):
    s = S["BAMLH0A0HYM2"]; v, v1 = at(s, t), at(s, t - days(30)); ccc = at(S["BAMLH0A3HYC"], t)
    vt = at(S["X:VIXT"], t)
    if not num(v, v1): return dict(st=N, value="n/a", detail="")
    c = v - v1
    st = R if (v >= 5 or c >= 1.0) else Y if (v >= 4 or c >= 0.5 or (num(ccc) and ccc >= 12) or (num(vt) and vt >= 1.0)) else G
    extra = f" · CCC {ccc:.1f}%" if num(ccc) else ""
    return dict(st=st, value=f"{v:.2f}%", detail=f"Junk spread, {c:+.2f} in 1 mo{extra}")

def L_funding(S, P, t):
    a, b = at(S["SOFR"], t), at(S["IORB"], t); cp = at(S["X:CP"], t)
    if not num(a, b): return dict(st=N, value="n/a", detail="")
    bp = (a - b) * 100
    st1 = R if bp >= 5 else Y if bp > 0.5 else G
    st2 = (R if cp >= 60 else Y if cp >= 30 else G) if num(cp) else N
    return dict(st=worst(st1, st2), value=f"{bp:+.0f} bp",
                detail="SOFR vs Fed reserve rate" + (f" \xb7 CP spread {cp:.0f} bp" if num(cp) else ""))

def fed_parts(S, t):
    ff, ff90 = at(S["DFF"], t), at(S["DFF"], t - days(90))
    two = at(S["DGS2"], t)
    c, c12 = at(S["CPIAUCSL"], t), at(S["CPIAUCSL"], t - days(365))
    ic = S["ICSA"]
    claims_now = [v for d, v in ic if t - days(28) < d <= t]
    claims_then = [v for d, v in ic if t - days(119) < d <= t - days(91)]
    hy, hy1 = at(S["BAMLH0A0HYM2"], t), at(S["BAMLH0A0HYM2"], t - days(30))
    tp, tp12 = at(S["TEMPHELPS"], t), at(S["TEMPHELPS"], t - days(365))
    p = dict(ff=ff, hike=(ff - ff90) if num(ff, ff90) else None, gap=(two - ff) if num(two, ff) else None,
             real=(ff - (c / c12 - 1) * 100) if num(ff, c, c12) else None,
             claims=(sum(claims_now) / len(claims_now)) / (sum(claims_then) / len(claims_then)) - 1 if claims_now and claims_then else None,
             hy=(hy - hy1) if num(hy, hy1) else None, temp=(tp / tp12 - 1) if num(tp, tp12) else None)
    det = []
    if num(p["claims"]) and p["claims"] >= 0.10: det.append("claims rising")
    if num(p["hy"]) and p["hy"] >= 0.5: det.append("spreads widening")
    if num(p["temp"]) and p["temp"] <= -0.03: det.append("temp jobs shrinking")
    p["deteriorating"] = det
    return p

def L_fed(S, P, t):
    p = fed_parts(S, t)
    if not num(p["ff"], p["hike"]): return dict(st=N, value="n/a", detail="")
    hiking = p["hike"] >= 0.2
    gap = p["gap"] if num(p["gap"]) else 0
    real = p["real"] if num(p["real"]) else 0
    if hiking and (gap <= -0.25 or p["deteriorating"]): st = R
    elif hiking or gap <= -0.5 or real >= 2.0: st = Y
    else: st = G
    act = f"Hiked {p['hike']:+.2f} in 90 days" if hiking else f"Cut {p['hike']:+.2f} in 90 days" if p["hike"] <= -0.2 else "On hold"
    return dict(st=st, value=f"{p['ff']:.2f}%", detail=f"Fed funds · {act.lower()}")

SHORT = {"dollar": "Dollar", "us10": "US 10Y", "japan": "Japan", "credit": "Credit", "funding": "Funding", "fed": "Fed"}
LIGHTS = [
    ("dollar", "Dollar wrecking ball", L_dollar, "Red: dollar up 5%+ in 6 months, or at (within 0.2% of) a 52-week high. Yellow: up 2.5%+ in 6 months or 2%+ in 3"),
    ("us10", "US 10-yr yield", L_us10, "Red: 5.5%+, or up 0.5 pt in a month"),
    ("japan", "Japan and the yen carry", L_japan, "Red: yen up 5%+ vs $ in a month, or Japan 10-yr up 0.5 pt in 6 months"),
    ("credit", "Credit spreads", L_credit, "Red: junk spread 5%+, or up 1 pt in a month. Yellow also if CCC spreads pass 12% or the VIX curve inverts"),
    ("funding", "Funding plumbing", L_funding, "Red: overnight rates 5+ bp above the Fed's reserve rate, or commercial paper 60+ bp over T-bills"),
    ("fed", "Fed policy error", L_fed, "Red: Fed hiking while the bond market or early data says stop"),
]

def regime_from(lights, S, t):
    """Missing lights count as their last known color (or yellow if never seen), and the regime is never GREEN while any is missing."""
    raw = [l["st"] for l in lights]
    if raw.count(N) >= 3: return "NO DATA"
    sts = [l.get("held") or (Y if l["st"] == N else l["st"]) for l in lights]
    reds, yels = sts.count(R), sts.count(Y)
    sahm, hy = at(S["SAHMREALTIME"], t), at(S["BAMLH0A0HYM2"], t)
    if reds >= 4 or (num(sahm) and sahm >= 0.5) or (num(hy) and hy >= 6): return "RED"
    if reds >= 2 or reds + 0.5 * yels >= 2: return "YELLOW"
    return "YELLOW" if N in raw else "GREEN"

# =========================================================================== main street (K-shape)

def yoy(S, sid, t):
    a, b = at(S[sid], t), at(S[sid], t - days(365))
    return a / b - 1 if num(a, b) else None

def _rows():
    rows = []
    def add(name, value, st, delta, worse, spark, asof, meaning, rule):
        rows.append(dict(name=name, value=value, st=st, delta=delta, worse=worse, spark=spark, asof=asof, meaning=meaning, rule=rule))
    return rows, add

def tail(S, sid, n=730):
    s = S[sid]; d = last(s)[0]
    return [v for dd, v in s if d and dd >= d - days(n)]

def jobs(S, P, dj):
    """Jobs and layoffs. Weekly and daily series show 3-month lines; monthly ones show 1 year."""
    rows, add = _rows()
    series_tail = lambda sid, n=100: tail(S, sid, n)
    v, v3 = at(S["IC4WSA"], TODAY), at(S["IC4WSA"], TODAY - days(91))
    if num(v, v3):
        c = v / v3 - 1
        add("Jobless claims, 4-wk avg", f"{v/1000:,.0f}k", R if (v >= 300000 or c >= 0.20) else Y if (v >= 250000 or c >= 0.10) else G,
            f"{pct(c)} in 3 mo", c > 0, series_tail("IC4WSA"), last(S["IC4WSA"])[0],
            "New unemployment filings, smoothed. The fastest official layoff gauge.", "Yellow at 250k or up 10% in 3 months; red at 300k or up 20%")
    v, v3 = at(S["CCSA"], TODAY), at(S["CCSA"], TODAY - days(91))
    if num(v, v3):
        c = v / v3 - 1
        add("Continuing claims", f"{v/1e6:.2f}M", R if (v >= 2.1e6 or c >= 0.10) else Y if (v >= 1.95e6 or c >= 0.05) else G,
            f"{pct(c)} in 3 mo", c > 0, series_tail("CCSA"), last(S["CCSA"])[0],
            "People still collecting. Rising = laid-off workers not finding jobs.", "Yellow at 1.95M or up 5% in 3 months; red at 2.1M or up 10%")
    v, v1 = at(S["JTSLDR"], TODAY), at(S["JTSLDR"], TODAY - days(91))
    if num(v, v1):
        add("Layoff rate (JOLTS)", f"{v:.1f}%", level(v, "up", 1.2, 1.5), f"{v - v1:+.1f} pts in 3 mo", v > v1,
            series_tail("JTSLDR", 400), last(S["JTSLDR"])[0], "Share of workers laid off or fired each month. Lags about 6 weeks.", "Yellow at 1.2%, red at 1.5%")
    for sid, nm, y, r, mean in [("IHLIDXUS", "Job postings, all (Indeed)", 100, 90, "New job ads vs Feb 2020 (=100). Hiring appetite in real time.")]:
        v, v3 = at(S[sid], TODAY), at(S[sid], TODAY - days(91))
        if num(v, v3):
            add(nm, f"{v:.0f}", level(v, "down", y, r), f"{pct(v / v3 - 1)} in 3 mo", v < v3, series_tail(sid), last(S[sid])[0],
                mean, f"Yellow under {y}, red under {r}")
    # young adults
    v, v1 = at(S["LNS14000036"], TODAY), at(S["LNS14000036"], TODAY - days(365))
    if num(v, v1):
        add("Unemployment, ages 20-24", f"{v:.1f}%", level(v, "up", 8.0, 9.5), f"{v - v1:+.1f} pts in 1 yr", v > v1,
            series_tail("LNS14000036", 400), last(S["LNS14000036"])[0],
            "Entry-level hiring. Where AI hits first.", "Yellow at 8%, red at 9.5%")
    # AI displacement
    for sid, nm, mean in [("CES6054150001", "Computer systems jobs", "Coding and IT services employment. An early AI displacement read."),
                          ("USINFO", "Information sector jobs", "Media, software, telecom and data work.")]:
        c = yoy(S, sid, TODAY)
        if num(c):
            add(nm, f"{pct(c)} in 1 yr", R if c <= -0.02 else Y if c < 0 else G, None, c < 0,
                series_tail(sid, 400), last(S[sid])[0], mean, "Red: down 2%+ in a year. Yellow: any decline")
    c = yoy(S, "TEMPHELPS", TODAY)
    if num(c):
        add("Temp help jobs", f"{pct(c)} in 1 yr", R if c <= -0.05 else Y if c < 0 else G, None, c < 0,
            series_tail("TEMPHELPS", 400), last(S["TEMPHELPS"])[0], "Companies cut temps first. Has rolled over before every recession.",
            "Red: down 5%+ in a year. Yellow: any decline")
    v, v1 = at(S["JTSQUR"], TODAY), at(S["JTSQUR"], TODAY - days(365))
    if num(v, v1):
        add("Quits rate", f"{v:.1f}%", level(v, "down", 2.2, 1.9), f"{v - v1:+.1f} pts in 1 yr", v < v1,
            series_tail("JTSQUR", 400), last(S["JTSQUR"])[0], "Low = workers afraid to leave their jobs.", "Yellow under 2.2%, red under 1.9%")
    return rows

def main_street(S, P):
    rows, add = _rows()
    series_tail = lambda sid, n=730: tail(S, sid, n)

    # wealth split
    b, b1 = at(S["WFRBSB50215"], TODAY), at(S["WFRBSB50215"], TODAY - days(365)); top = at(S["WFRBST01134"], TODAY)
    if num(b, b1):
        c = b - b1
        add("Bottom 50%'s share of wealth", f"{b:.1f}%", R if c <= -0.3 else Y if c < 0 else G,
            f"{c:+.1f} pts in 1 yr", c < 0, series_tail("WFRBSB50215", 1500), last(S["WFRBSB50215"])[0],
            f"The top 1% hold {top:.1f}%. The clearest measure of the K." if num(top) else "The clearest measure of the K.",
            "Red: down 0.3+ pt in a year. Yellow: any decline")
    # necessities vs paychecks: the squeeze is prices for essentials outrunning ordinary workers' pay
    parts = [(nm, yoy(S, sid, TODAY)) for sid, nm in [("CUSR0000SAF11", "Groceries"), ("CUSR0000SAH1", "Shelter"),
                                                      ("CUSR0000SEHF01", "Electricity"), ("CUSR0000SAS4", "Transportation services")]]
    ok = [c for _, c in parts if num(c)]
    if ok:
        avg = sum(ok) / len(ok)
        pay = yoy(S, "AHETPI", TODAY)
        gap = avg - pay if num(pay) else None
        if num(gap):
            st = R if (avg >= 0.05 or gap >= 0.01) else Y if (avg >= 0.03 or gap >= 0) else G
            delta = f"vs pay {pct(pay)}: " + (f"pay ahead by {abs(gap)*100:.1f} pts" if gap < 0 else f"prices ahead by {gap*100:.1f} pts")
            value = f"{pct(avg)} in 1 yr"
            rule = "Yellow when essentials rise as fast as pay or hit 3% a year; red when they outrun pay by 1 pt or hit 5%"
        else:
            st, delta, value, rule = level(avg, "up", 0.03, 0.05), None, f"{pct(avg)} in 1 yr", "Yellow at 3%, red at 5% (wage data missing)"
        add("Essentials vs paychecks", value, st, delta, (gap >= 0) if num(gap) else True,
            series_tail("CUSR0000SEHF01"), last(S["CUSR0000SAF11"])[0],
            "Average yearly price rise for essentials (" + ", ".join(f"{nm} {pct(c)}" for nm, c in parts if num(c)) +
            ") against hourly pay for production and nonsupervisory workers, the bottom 80% of the workforce. "
            "Essentials still rise, but the squeeze only builds when they outrun paychecks. Bars show electricity.", rule)
    v, v1 = at(S["UMCSENT"], TODAY), at(S["UMCSENT"], TODAY - days(90))
    if num(v, v1):
        add("Consumer sentiment", f"{v:.0f}", level(v, "down", 75, 60), f"{v - v1:+.1f} in 3 mo", v < v1,
            series_tail("UMCSENT"), last(S["UMCSENT"])[0], "University of Michigan survey. How households feel.", "Yellow under 75, red under 60")
    v, v1 = at(S["DRCCLACBS"], TODAY), at(S["DRCCLACBS"], TODAY - days(365))
    if num(v, v1):
        add("Credit card delinquency", f"{v:.2f}%", level(v, "up", 3.0, 4.0), f"{v - v1:+.2f} pts in 1 yr", v > v1,
            series_tail("DRCCLACBS", 1500), last(S["DRCCLACBS"])[0], "Bank card loans 30+ days late.", "Yellow at 3%, red at 4%")
    v, v1 = at(S["DRCRELEXFACBS"], TODAY), at(S["DRCRELEXFACBS"], TODAY - days(365))
    if num(v, v1):
        add("Commercial real estate delinquency", f"{v:.2f}%", level(v, "up", 1.5, 3.0), f"{v - v1:+.2f} pts in 1 yr", v > v1,
            series_tail("DRCRELEXFACBS", 1500), last(S["DRCRELEXFACBS"])[0], "Bank CRE loans 30+ days late.", "Yellow at 1.5%, red at 3%")
    for sym, nm, mean in [("BIZD", "Private credit lenders (BIZD)", "Listed private credit funds. Falling prices = stress in private loans."),
                          ("KRE", "Regional banks (KRE)", "The banks most exposed to commercial real estate.")]:
        p = P.get(sym)
        if p:
            off = p["price"] / p["high52"] - 1
            m1 = p["price"] / p["closes"][-22] - 1 if len(p["closes"]) > 22 else None
            add(nm, f"{pct(off)} from high", R if off <= -0.15 else Y if off <= -0.07 else G,
                f"{pct(m1)} in 1 mo" if num(m1) else None, num(m1) and m1 < 0, p["closes"], TODAY, mean,
                "Yellow at 7% off the high, red at 15%")
    return rows

# =========================================================================== build-up risk (slow, 2-3 year horizon)

def ordinal(n):
    n = int(round(n)); suf = "th" if 10 <= n % 100 <= 20 else {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return f"{n}{suf}"

def pctile(hist, v):
    h = [x for x in hist if num(x)]
    return 100 * sum(1 for x in h if x <= v) / len(h) if h and num(v) else None

def three_yr(series, fn):
    """fn(v_now, v_3y_ago) on quarterly-ish points."""
    out = []
    for d, v in series:
        p = at(series, d - days(1095))
        if num(p) and d >= series[0][0] + days(1095): out.append((d, fn(v, p)))
    return out

def quarterly(series):
    q, seen = [], set()
    for d, v in series:
        k = (d.year, (d.month - 1) // 3)
        if k in seen: q[-1] = (d, v)
        else: seen.add(k); q.append((d, v))
    return q

def buildup(S, spx):
    rows, add = _rows()
    h = at(S["BAMLH0A0HYM2"], TODAY)
    if num(h):
        st = R if h <= 3.0 else Y if h <= 3.75 else G
        add("Credit complacency", f"junk spread {h:.2f}%", st, "lower = more complacent", "note", tail(S, "BAMLH0A0HYM2", 1095), last(S["BAMLH0A0HYM2"])[0],
            "This is the extra yield junk bonds pay over Treasuries. Here LOW is the warning: thin spreads mean investors are barely paid for risk, "
            "which leaves room for a sudden repricing. The long-run average is around 5%; the 2007 low was about 2.4%. (The crisis-core light reads "
            "the same spread the other way, for stress that is already happening.)",
            "Yellow at 3.75% or tighter, red at 3.0% or tighter")
    mc = quarterly(join(S["NCBEILQ027S"], S["GDP"], lambda a, b: a / 1000 / b * 100))
    if len(mc) > 40:
        pc = pctile([v for _, v in mc], mc[-1][1])
        add("Stock market value vs GDP", f"{mc[-1][1]:.0f}% of GDP", R if pc >= 95 else Y if pc >= 80 else G, f"{ordinal(pc)} pctile of history", "note",
            [v for _, v in mc][-40:], mc[-1][0], "US corporate equity value relative to the economy (the 'Buffett indicator'). High readings magnify the damage when credit turns.",
            "Yellow at the 80th percentile of history, red at the 95th")
    v, v1 = at(S["TDSP"], TODAY), at(S["TDSP"], TODAY - days(365))
    if num(v, v1):
        add("Household debt service", f"{v:.1f}% of income", level(v, "up", 10.5, 12.0), f"{v - v1:+.1f} pts in 1 yr", v > v1,
            tail(S, "TDSP", 3650), last(S["TDSP"])[0], "Mortgage and consumer debt payments as a share of disposable income.",
            "Yellow at 10.5%, red at 12% (the 2007 peak was about 13%)")
    gdp = S["GDP"]
    for nm, credit_id, asset, asset_nm in [("Business red zone", "BCNSDODNS", quarterly(spx), "stock returns"),
                                           ("Household red zone", "CMDEBT", quarterly(S["CSUSHPINSA"]), "home prices")]:
        ratio = quarterly(join(S[credit_id], gdp, lambda a, b: a / b))
        cg = three_yr(ratio, lambda a, b: a / b - 1)
        ag = three_yr(asset, lambda a, b: a / b - 1)
        if not cg or not ag: continue
        cp_, ap_ = pctile([x for _, x in cg], cg[-1][1]), pctile([x for _, x in ag], ag[-1][1])
        if not num(cp_, ap_): continue
        hot_c, hot_a = cp_ >= 80, ap_ >= 67
        st = R if (hot_c and hot_a) else Y if (hot_c or (cp_ >= 60 and hot_a)) else G
        word = "Red zone" if st == R else "Credit hot" if hot_c else "Assets hot" if hot_a else "Not hot"
        add(nm, word, st, f"credit {ordinal(cp_)} \xb7 {asset_nm.split()[0]} {ordinal(ap_)} pctile", "note", [x for _, x in cg][-40:], cg[-1][0],
            f"3-yr credit growth (vs GDP) is in the {ordinal(cp_)} percentile of history; 3-yr {asset_nm} in the {ordinal(ap_)}. "
            f"Greenwood and Shleifer found crisis odds jump from about 7% to 40% when both run hot. Line shows credit growth.",
            "Red: credit in the top 20% of history AND assets in the top third. Yellow: credit hot alone")
    return rows

# =========================================================================== recession watch (clusters, not single signals)

RW_SNAPNAME = {"Credit stress": "Credit stress building", "Leading index": "Leading index falling", "Factory orders": "Factory orders shrinking",
               "Building permits": "Building permits down 15%+", "Bank lending": "Banks tightening broadly", "Jobless claims": "Jobless claims up 15%+",
               "Sahm rule": "Sahm rule triggered"}

def recession_watch(S, t):
    """List of (name, lit, reading, near, rule). 'near' = not lit yet but most of the way there."""
    out = []
    a, b, c = at(S["T10Y3M"], t), at(S["T10Y2Y"], t), at(S["T10Y2Y"], t - days(91))
    two, two3 = at(S["DGS2"], t), at(S["DGS2"], t - days(91))
    resteep = num(b, c, two, two3) and (b - c >= 0.5 and two - two3 <= -0.5)
    inv = (num(a) and a < 0) or (num(b) and b < 0)
    out.append(("Yield curve", inv or resteep, ("inverted" if inv else "bull re-steepening" if resteep else "normal") + (f" (10y-3m {a:+.2f}, 2s10s {b:+.2f})" if num(a, b) else ""),
                bool((num(a) and a < 0.25) or (num(b) and b < 0.15)), "Lights if inverted (below 0), or re-steepening fast as short rates drop"))
    h, h3 = at(S["BAMLH0A0HYM2"], t), at(S["BAMLH0A0HYM2"], t - days(91)); e = at(S["X:EBP"], t)
    lit = (num(h, h3) and h - h3 >= 1.0) or (num(e) and e >= 0.5)
    out.append(("Credit stress", lit, (f"junk spread {h - h3:+.2f} pts in 3 mo" if num(h, h3) else "junk n/a") + (f", bond fear premium {e:+.2f}" if num(e) else ""),
                bool((num(h, h3) and h - h3 >= 0.5) or (num(e) and e >= 0.3)), "Lights if junk spreads widen 1+ pt in 3 months, or the bond fear premium tops 0.5"))
    l, l6 = at(S["USALOLITOAASTSAM"], t), at(S["USALOLITOAASTSAM"], t - days(182))
    out.append(("Leading index", num(l, l6) and l < 100 and l < l6 - 0.3, f"OECD index {l:.2f}, {l - l6:+.2f} in 6 mo" if num(l, l6) else "n/a",
                bool(num(l, l6) and (l < 100 or l < l6 - 0.15)), "Lights if the OECD index is below 100 and down 0.3+ in 6 months"))
    p_, n_ = at(S["NOCDFSA066MSFRBPHI"], t), at(S["NOCDINA066MNFRBNY"], t)
    vals = [v for v in (p_, n_) if num(v)]
    avg = sum(vals) / len(vals) if vals else None
    out.append(("Factory orders", num(avg) and avg < -5, f"Philly {p_:+.1f}, NY {n_:+.1f} (avg {avg:+.1f})" if num(p_, n_) else "n/a",
                bool(num(avg) and avg < 0), "Lights if Philly and NY Fed new orders average below -5"))
    pm, pm1 = at(S["PERMIT"], t), at(S["PERMIT"], t - days(365))
    py_ = pm / pm1 - 1 if num(pm, pm1) and pm1 else None
    out.append(("Building permits", num(py_) and py_ <= -0.15, f"{pct(py_)} vs a year ago" if num(py_) else "n/a",
                bool(num(py_) and py_ <= -0.10), "Lights if permits fall 15%+ from a year ago"))
    tight = [(nm, at(S[sid], t)) for sid, nm in [("DRTSCILM", "business"), ("SUBLPDRCSN", "CRE"), ("DRTSCLCC", "cards"), ("STDSAUTO", "autos")]]
    hot = [nm for nm, v in tight if num(v) and v >= 20]
    warm = [nm for nm, v in tight if num(v) and v >= 10]
    out.append(("Bank lending", len(hot) >= 2, f"{len(hot)} of 4 loan types at 20%+ net tightening" + (f" ({', '.join(hot)})" if hot else ""),
                bool(len(hot) >= 1 or len(warm) >= 2), "Lights if 2+ of 4 loan types show 20%+ of banks tightening"))
    ic, ic3 = at(S["IC4WSA"], t), at(S["IC4WSA"], t - days(91))
    icc = ic / ic3 - 1 if num(ic, ic3) and ic3 else None
    out.append(("Jobless claims", num(icc) and icc >= 0.15, f"{pct(icc)} in 3 mo" if num(icc) else "n/a",
                bool(num(icc) and icc >= 0.08), "Lights if the 4-week average rises 15%+ in 3 months"))
    sm = at(S["SAHMREALTIME"], t)
    out.append(("Sahm rule", num(sm) and sm >= 0.5, f"{sm:.2f}" if num(sm) else "n/a",
                bool(num(sm) and sm >= 0.3), "Lights at 0.50: unemployment up half a point from its low"))
    return [(n, bool(lit), r, bool(nr) and not lit, rule) for n, lit, r, nr, rule in out]

# =========================================================================== liquidity (Howell-style proxy) and hard-asset bottoms
# Michael Howell's Global Liquidity Index is proprietary. This is a free proxy built from central bank balance sheets:
#   US net liquidity = Fed balance sheet - Treasury cash (TGA) - reverse repo
#   + ECB balance sheet in dollars + Bank of Japan balance sheet in dollars.
# Howell finds liquidity leads Bitcoin by about 13 weeks; we chart that lead.

def liquidity(S):
    out_us, out_g = [], []
    for d, w in S["WALCL"]:
        tga, rrp = at(S["WTREGEN"], d), at(S["RRPONTSYD"], d)
        if not num(w, tga): continue
        us = (w - tga) / 1e6 - (rrp / 1e3 if num(rrp) else 0)
        out_us.append((d, us))
        ecb, eur, boj, jpy = at(S["ECBASSETSW"], d), at(S["DEXUSEU"], d), at(S["JPNASSETS"], d), at(S["DEXJPUS"], d)
        if num(ecb, eur, boj, jpy):
            out_g.append((d, us + ecb * eur / 1e6 + boj * 1e8 / jpy / 1e12))
    return out_us, out_g

def momentum(series, t, n):
    a, b = at(series, t), at(series, t - days(n))
    return a / b - 1 if num(a, b) and b else None

def liq_state(series, t):
    m6, m13 = momentum(series, t, 42), momentum(series, t, 91)
    m6p = momentum(series, t - days(42), 42)
    if not num(m6, m13): return "No data", N, m6, m13
    if m6 > 0 and m13 > 0: return "Rising", G, m6, m13
    if m6 > 0 or (num(m6p) and m6 > m6p and m6 > -0.002): return "Turning up", Y, m6, m13
    if m13 > 0: return "Rolling over", Y, m6, m13
    return "Falling", R, m6, m13

BOTTOM_CFG = {"BTC-USD": ("Bitcoin", 0.35), "GC=F": ("Gold", 0.12), "SI=F": ("Silver", 0.20)}

def bottom_score(p, washout, liq_ok, usd_ok):
    ser = p["series"]; price = p["price"]; closes = p["closes"]
    win = [c for d, c in ser if d >= TODAY - days(120)]
    peak, mdd = 0, 0
    for c in win:
        peak = max(peak, c); mdd = min(mdd, c / peak - 1)
    low30 = min([c for d, c in ser if d >= TODAY - days(30)] or [price])
    low180 = min([c for d, c in ser if d >= TODAY - days(180)] or [price])
    a20 = sum(closes[-20:]) / 20; a20p = sum(closes[-25:-5]) / 20; a50 = sum(closes[-50:]) / 50
    checks = [
        ("Washout", mdd <= -washout, f"fell {pct(mdd, False)} from a peak in the last 4 months (needs {washout*100:.0f}%+)"),
        ("Retest", low30 <= low180 * 1.10, "held at or above its 6-month low on a pullback in the last 30 days (a higher low counts)"),
        ("Turn", price > a20 and a20 > a20p, "back above a rising 20-day average"),
        ("Base", price > a50, "above its 50-day average"),
        ("Liquidity", liq_ok, "global liquidity proxy rising or turning up"),
        ("Dollar", usd_ok, "dollar 2%+ off its 90-day high"),
    ]
    n = sum(1 for c in checks if c[1])
    ok = {c[0]: c[1] for c in checks}
    if n >= 5 and ok["Washout"] and ok["Base"] and ok["Liquidity"]: tier, st = "Bottom confirmed: buy in size", G
    elif n >= 3: tier, st = "Bottoming: build a 1/3 position", Y
    else: tier, st = "No bottom yet", R
    return dict(n=n, checks=checks, tier=tier, st=st, mdd=mdd, blocked=[])

def trap_guards(core, S, P, capitulation, lay_trend):
    """Bull-trap guards. Each: (name, passed, reading, applies_to or None for all).
    A 'buy in size' signal is blocked while any guard that applies to the asset fails."""
    L = {l["key"]: l for l in core}
    g = []
    reg_red = sum(1 for l in core if l["st"] == R) >= 4
    g.append(("No crisis underway", not reg_red or capitulation,
              f"{sum(1 for l in core if l['st'] == R)} of 6 crisis lights red" + (" (capitulation already on)" if capitulation and reg_red else ""), None))
    hy = S["BAMLH0A0HYM2"]; v, v1 = at(hy, TODAY), at(hy, TODAY - days(30)); hmax = max_between(hy, TODAY - days(120), TODAY)
    widening = num(v, v1) and (v - v1 >= 0.5 or (v >= 5 and num(hmax) and hmax - v < 0.25))
    g.append(("Credit spreads not widening", num(v, v1) and not widening,
              f"junk spread {v:.2f}%, {v - v1:+.2f} in 1 mo" if num(v, v1) else "n/a", None))
    for key, nm in [("funding", "Funding markets calm"), ("dollar", "Dollar not spiking"), ("japan", "No yen carry unwind"), ("fed", "Fed not hiking into weakness")]:
        l = L.get(key)
        g.append((nm, bool(l) and l["st"] != R, f"{l['name']}: {WORD[l['st']].lower()}" if l else "n/a", None))
    mv = P.get("^MOVE")
    if mv:
        a, b = mv["price"], at(mv["series"], TODAY - days(30))
        g.append(("Bond market calm", a < 130 and (not num(b) or a - b < 20), f"MOVE {a:.0f}" + (f", {a - b:+.0f} in 1 mo" if num(b) else ""), None))
    vt = at(S["X:VIXT"], TODAY)
    g.append(("Stocks not in active panic", (not num(vt) or vt < 1.0) or capitulation,
              f"VIX curve {vt:.2f}x" + (" (inverted)" if num(vt) and vt >= 1 else "") if num(vt) else "n/a", None))
    c, c3 = at(S["IC4WSA"], TODAY), at(S["IC4WSA"], TODAY - days(91))
    jobs_bad = (num(c, c3) and c / c3 - 1 >= 0.15) or lay_trend == "Rising"
    g.append(("Layoffs not accelerating", not jobs_bad,
              (f"claims {pct(c / c3 - 1)} in 3 mo" if num(c, c3) else "claims n/a") + f", announced cuts {(lay_trend or 'n/a').lower()}",
              ("BTC-USD", "SI=F")))
    return g

FAIL_LABEL = {'No crisis underway': 'crisis underway', 'Credit spreads not widening': 'credit widening', 'Funding markets calm': 'funding stress', 'Dollar not spiking': 'dollar spike', 'No yen carry unwind': 'yen carry unwind', 'Fed not hiking into weakness': 'Fed hiking into weakness', 'Bond market calm': 'bond market stress', 'Stocks not in active panic': 'panic in stocks', 'Layoffs not accelerating': 'layoffs accelerating'}

def apply_guards(bottoms, guards):
    for b in bottoms:
        fails = [FAIL_LABEL.get(nm, nm) for nm, ok, _, who in guards if not ok and (who is None or b["sym"] in who)]
        b["blocked"] = fails
        if fails and b["st"] == G:
            b["tier"], b["st"] = "Bottom pattern, but blocked: 1/3 max", Y

# =========================================================================== watchlist logic

def tech(p):
    c = p["closes"]; price = p["price"]
    a20 = sum(c[-20:]) / len(c[-20:]); a200 = sum(c[-200:]) / len(c[-200:])
    lo, hi = min(c[-20:] + [price]), max(c[-20:] + [price])
    rng = (price - lo) / (hi - lo) if hi > lo else 0.5
    vs20 = price / a20 - 1
    trend = "Uptrend" if price >= a200 else "Downtrend"
    setup = "Oversold" if (rng <= 0.2 or vs20 <= -0.05) else "Overbought" if (rng >= 0.85 and vs20 >= 0.04) else "Neutral"
    m1 = price / c[-22] - 1 if len(c) > 22 else None
    return dict(a20=a20, a200=a200, rng=rng, vs20=vs20, trend=trend, setup=setup,
                off_high=price / p["high52"] - 1, day=price / p["prev"] - 1 if p["prev"] else None, m1=m1)

def price_status(m, t3=None):
    """Price tiles: green = above the 200-day and the vol-adjusted trend isn't bearish; red = below the 200-day and
    bearish or still falling; yellow = the two trend reads disagree."""
    if m["trend"] == "Uptrend":
        return G if (t3 != "Bearish" and (not num(m["m1"]) or m["m1"] > -0.05)) else Y
    return R if (t3 == "Bearish" or (num(m["m1"]) and m["m1"] < 0)) and t3 != "Bullish" else Y

def signal(regime, setup, trend):
    if regime == "NO DATA": return ("Awaiting data", "grey", "None")
    if regime == "RED":
        if setup == "Oversold": return ("Wait: falling knife", "yellow", "None")
        if setup == "Overbought": return ("Trim / raise cash", "red", "None")
        return ("No new buys", "red", "None")
    if regime == "YELLOW":
        if setup == "Oversold":
            return ("Nibble 1/3", "green", "1/3 of planned") if trend == "Uptrend" else ("Watch", "yellow", "None")
        if setup == "Overbought": return ("Trim", "red", "None")
        return ("Hold", "yellow", "None")
    if setup == "Oversold":
        return ("Buy dip", "green", "Full planned size") if trend == "Uptrend" else ("Nibble 1/3", "green", "1/3 of planned")
    if setup == "Overbought": return ("Hold, don't chase", "yellow", "None")
    return ("Hold / add", "green", "Up to 1/2 planned") if trend == "Uptrend" else ("Hold", "yellow", "None")

# =========================================================================== add-ons (Dec 2026)
# Trigger dials, liquidity ball, growth/inflation regime, trend signal, KISS-style sizing, positioning,
# signal track record, portfolio drift, catalyst calendar and data health.

# ---- data health: every fetch reports here
HEALTH = {}

def hlog(src, name, ok, last=None, note="", n=None):
    HEALTH[(src, name)] = dict(src=src, name=name, ok=bool(ok), last=last, note=note, n=n)

def jget(url, src, name, tries=2):
    """JSON from a URL; logs a failure to data health and returns None."""
    try:
        return json.loads(http(url, tries=tries))
    except Exception as e:
        print(f"{src} {name} failed: {e}")
        hlog(src, name, False, note=str(e)[:90])
        return None

def _fl(x):
    try:
        v = float(x)
        return None if math.isnan(v) else v
    except (TypeError, ValueError):
        return None

def mean_of(xs):
    xs = [x for x in xs if num(x)]
    return sum(xs) / len(xs) if xs else None

# ---- unit handling for Fed balance-sheet series: divide by this to get $ billions (checked against FRED, Dec 2026)
TO_B = {"WALCL": 1e3, "WTREGEN": 1e3, "WSHOBL": 1e3, "WSHOSHO": 1e3, "WLCFLL": 1e3, "WORAL": 1e3, "SWPT": 1e3,
        "WRESBAL": 1e3, "RRPONTSYD": 1.0, "RPONTSYD": 1.0, "RPONTTLD": 1.0, "RPONMBSD": 1.0, "TASACBW027SBOG": 1.0}

def lvl_b(S, sid, t):
    v = at(S.get(sid) or [], t)
    return v / TO_B[sid] if num(v) else None

def chg_b(S, sid, t, n=91):
    a, b = lvl_b(S, sid, t), lvl_b(S, sid, t - days(n))
    return a - b if num(a, b) else None

def mean_recent(series, t, n=5):
    vals = [v for d, v in series if d <= t][-n:]
    return sum(vals) / len(vals) if vals else None

def pser(P, sym):
    return (P.get(sym) or {}).get("series") or []

def dd_at(P, sym, t):
    """% below the trailing 52-week high as of date t (negative number)."""
    ser = pser(P, sym)
    v, hi = at(ser, t), max_between(ser, t - days(365), t)
    return (v / hi - 1) * 100 if num(v, hi) and hi else None

def chg_pct(ser, t, n):
    a, b = at(ser, t), at(ser, t - days(n))
    return (a / b - 1) * 100 if num(a, b) and b else None

# ---- extra free sources
FD = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/"

def fd_auctions():
    """Recent 10-, 20- and 30-year auctions: list of dict(date, term, dealer %, bid-to-cover), newest last."""
    if MOCK:
        random.seed("auc"); out = []
        for k in range(14):
            d = TODAY - days(9 * (14 - k)); out.append(dict(date=d, term=random.choice(["10-yr", "20-yr", "30-yr"]),
                                                            dealer=random.uniform(9, 19), btc=random.uniform(2.3, 2.6)))
        hlog("Treasury", "Auction results", True, out[-1]["date"], n=len(out)); return out
    q = f"filter=auction_date:gte:{(TODAY - days(240)).isoformat()},security_type:in:(Note,Bond)&sort=-auction_date&page[size]=300"
    j = jget(FD + "v1/accounting/od/auctions_query?" + q, "Treasury", "Auction results")
    out = []
    for r in (j or {}).get("data", []):
        term = r.get("original_security_term") or r.get("security_term") or ""
        m = re.match(r"(\d+)-Year", term)
        if not m or int(m.group(1)) < 10: continue
        tot = _fl(r.get("comp_accepted")) or _fl(r.get("total_accepted"))
        pdl = _fl(r.get("primary_dealer_accepted"))
        if not num(tot, pdl) or not tot: continue
        try: d = dt.date.fromisoformat(r["auction_date"][:10])
        except Exception: continue
        out.append(dict(date=d, term=f"{m.group(1)}-yr", dealer=pdl / tot * 100, btc=_fl(r.get("bid_to_cover_ratio"))))
    out.sort(key=lambda x: x["date"])
    if j is not None: hlog("Treasury", "Auction results", bool(out), out[-1]["date"] if out else None, n=len(out))
    return out

def dealer_share(auctions, t, k=3):
    a = [x for x in auctions if x["date"] <= t][-k:]
    return mean_of([x["dealer"] for x in a]) if a else None

def fd_upcoming():
    """Upcoming long-dated Treasury auctions: list of (date, label)."""
    if MOCK:
        return [(TODAY + days(8), "10-Year note auction ($39B)"), (TODAY + days(9), "30-Year bond auction ($22B)")]
    j = jget(FD + "v1/accounting/od/upcoming_auctions?sort=-record_date&page[size]=100", "Treasury", "Upcoming auctions")
    out, seen = [], set()
    for r in (j or {}).get("data", []):
        try: ad = dt.date.fromisoformat((r.get("auction_date") or "")[:10])
        except Exception: continue
        if ad < TODAY or r.get("security_type") not in ("Note", "Bond"): continue
        term = r.get("security_term") or ""
        m = re.match(r"(\d+)-Year", term)
        if not m or int(m.group(1)) < 9: continue
        key = (ad, term)
        if key in seen: continue
        seen.add(key)
        amt = _fl(r.get("offering_amt"))
        out.append((ad, f"{term} {r['security_type'].lower()} auction" + (f" (${amt/1e9:.0f}B)" if num(amt) else "")))
    if j is not None: hlog("Treasury", "Upcoming auctions", True, TODAY, n=len(out))
    return out

def fd_bills():
    """Monthly (date, bills share of marketable debt, total marketable $B)."""
    if MOCK:
        out = []
        for k in range(13):
            out.append((TODAY - days(30 * (12 - k)), 0.215 + 0.0012 * k, 31000 + 120 * k))
        hlog("Treasury", "Debt mix (bills share)", True, out[-1][0], n=len(out)); return out
    q = f"filter=record_date:gte:{(TODAY - days(420)).isoformat()}&page[size]=600"
    j = jget(FD + "v1/debt/mspd/mspd_table_1?" + q, "Treasury", "Debt mix (bills share)")
    by = {}
    for r in (j or {}).get("data", []):
        try: d = dt.date.fromisoformat(r["record_date"][:10])
        except Exception: continue
        v = _fl(r.get("total_mil_amt"))
        typ, cls = (r.get("security_type_desc") or "").strip(), (r.get("security_class_desc") or "").strip()
        if typ == "Marketable" and cls == "Bills": by.setdefault(d, {})["bills"] = v
        elif typ == "Total Marketable": by.setdefault(d, {})["tot"] = v
    out = sorted((d, x["bills"] / x["tot"], x["tot"] / 1e3) for d, x in by.items() if num(x.get("bills"), x.get("tot")) and x["tot"])
    if j is not None: hlog("Treasury", "Debt mix (bills share)", bool(out), out[-1][0] if out else None, n=len(out))
    return out

def stablecoins():
    """Daily (date, total stablecoin supply in $B), last ~2 years."""
    if MOCK:
        out = [(TODAY - days(700 - i), 220 + i * 0.12) for i in range(701)]
        hlog("DefiLlama", "Stablecoin supply", True, out[-1][0], n=len(out)); return out
    j = jget("https://stablecoins.llama.fi/stablecoincharts/all", "DefiLlama", "Stablecoin supply")
    out = []
    for e in j or []:
        try:
            out.append((dt.datetime.fromtimestamp(int(e["date"]), dt.timezone.utc).date(), float(e["totalCirculatingUSD"]["peggedUSD"]) / 1e9))
        except Exception:
            pass
    out = out[-800:]
    if j is not None: hlog("DefiLlama", "Stablecoin supply", bool(out), out[-1][0] if out else None, n=len(out))
    return out

# ---- euro area 10-yr yields for the Euro stress dial: Stooq daily when it answers, FRED's monthly OECD averages as backup
EU_YIELDS = {"IT": ("10ity.b", "IRLTLT01ITM156N"), "FR": ("10fry.b", "IRLTLT01FRM156N"), "DE": ("10dey.b", "IRLTLT01DEM156N")}

def stooq_daily(sym):
    rows = list(csv.DictReader(io.StringIO(http(f"https://stooq.com/q/d/l/?s={sym}&i=d", tries=2))))
    out = []
    for r in rows:
        try: out.append((dt.date.fromisoformat(r["Date"]), float(r["Close"])))
        except (KeyError, TypeError, ValueError): pass
    return [x for x in out if x[0] >= TODAY - days(800)]

def eu_spreads(S):
    """Italy and France 10-yr yields minus Germany's, in percentage points."""
    daily = {}
    if not MOCK:
        for k, (sym, _) in EU_YIELDS.items():
            try: daily[k] = stooq_daily(sym)
            except Exception as e:
                print(f"Stooq {sym} failed: {e}"); daily[k] = []
    fresh = all(len(daily.get(k) or []) > 60 and (TODAY - daily[k][-1][0]).days <= 7 for k in EU_YIELDS)
    if fresh:
        src, label = daily, "Stooq (daily)"
        hlog("Stooq", "Euro 10-yr yields", True, min(daily[k][-1][0] for k in EU_YIELDS), n=len(daily["DE"]))
    else:
        src, label = {k: S.get(fid) or [] for k, (_, fid) in EU_YIELDS.items()}, "FRED (OECD monthly avg)"
        hlog("Stooq", "Euro 10-yr yields", True, None,
             note="Daily Italy, France and Germany yields didn't load, so the Euro stress spreads use FRED's monthly averages, which run a few weeks behind")
    sp = lambda a: join(src[a], src["DE"], lambda x, y: x - y)
    return dict(it=sp("IT"), fr=sp("FR"), src=label)

# ISM Manufacturing and Services PMI. ISM pulled its data from FRED in 2016, so we read the monthly headline numbers
# from ISM's public report pages and keep our own history in ism.json (published with the site).
ISM_KEYS = {"mfg": ("pmi", r"Manufacturing PMI(?:®|&reg;|&#174;)?\s*(?:registered|at)\s*([\d.]+)"),
            "mfg_no": ("pmi", r"New Orders Index\s*(?:registered|was at|came in at|at)\s*([\d.]+)"),
            "svc": ("services", r"Services PMI(?:®|&reg;|&#174;)?\s*(?:registered|at)\s*([\d.]+)")}
MONTHS = ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"]

def ism():
    """dict key -> [(date, value)] for mfg, mfg_no (new orders), svc. Dates are the 1st of the survey month."""
    if MOCK:
        random.seed("ism"); out = {}
        for k, b in (("mfg", 52.0), ("mfg_no", 53.0), ("svc", 53.5)):
            out[k] = [(dt.date(TODAY.year - (1 if TODAY.month - i <= 0 else 0), (TODAY.month - i - 1) % 12 + 1, 1), b + random.gauss(0, 1.5)) for i in range(24, 0, -1)]
        for k in out: hlog("ISM", k, True, out[k][-1][0], n=len(out[k]))
        return out
    store = {}
    if REPO and "/" in REPO:
        owner, repo = REPO.split("/", 1)
        try: store = json.loads(http(f"https://{owner.lower()}.github.io/{repo}/ism.json", tries=1)) or {}
        except Exception: store = {}
    seed = {"mfg": {"2026-10": 55.5, "2026-11": 55.4}, "mfg_no": {"2026-10": 55.5, "2026-11": 56.9}, "svc": {}}   # from ISM's Dec 1, 2026 release
    store = {k: {**seed[k], **dict(store.get(k) or {})} for k in ISM_KEYS}
    y, m = TODAY.year, TODAY.month
    for back in (1, 2):                     # last month's report, then the one before (reports come out the 1st-3rd business day)
        mm, yy = m - back, y
        if mm <= 0: mm, yy = mm + 12, y - 1
        tag = f"{yy}-{mm:02d}"
        if all(tag in store[k] for k in ISM_KEYS): continue
        for page in ("pmi", "services"):
            try:
                h = http(f"https://www.ismworld.org/supply-management-news-and-reports/reports/ism-report-on-business/{page}/{MONTHS[mm - 1]}/", tries=1)
            except Exception as e:
                print(f"ISM {page} {tag}: {e}"); continue
            if str(yy) not in h[:200000]: continue          # the page still shows last year's report for this month
            txt = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", h))
            for k, (pg, rx) in ISM_KEYS.items():
                if pg != page or tag in store[k]: continue
                mt = re.search(rx, txt, re.I)
                if mt:
                    try:
                        v = float(mt.group(1))
                        if 25 < v < 80: store[k][tag] = v
                    except ValueError: pass
    out = {}
    for k in ISM_KEYS:
        ser_ = sorted((dt.date(int(t[:4]), int(t[5:7]), 1), v) for t, v in store[k].items())
        out[k] = ser_
        hlog("ISM", {"mfg": "Manufacturing PMI", "mfg_no": "Manufacturing new orders", "svc": "Services PMI"}[k],
             bool(ser_), ser_[-1][0] if ser_ else None, n=len(ser_), note="" if ser_ else "report page didn't parse")
    ISM_STORE.update({k: {f"{d_.year}-{d_.month:02d}": v for d_, v in out[k]} for k in out})
    return out
ISM_STORE = {}

# EIA weekly Strategic Petroleum Reserve stocks (thousand barrels). Not on FRED; parsed from EIA's history table.
def eia_spr():
    name = "Strategic Petroleum Reserve"
    if MOCK:
        out = [(TODAY - days(7 * k), 400000 - 1000 * (60 - k) * 2.2) for k in range(60, -1, -1)]
        hlog("EIA", name, True, out[-1][0], n=len(out)); return out
    try:
        h = http("https://www.eia.gov/dnav/pet/hist/LeafHandler.ashx?n=PET&s=WCSSTUS1&f=W", tries=2)
        out = []
        for row in re.findall(r"<tr[^>]*>(.*?)</tr>", h, re.S | re.I):
            cells = [re.sub(r"<[^>]+>|&nbsp;", "", c).strip() for c in re.findall(r"<td[^>]*>(.*?)</td>", row, re.S | re.I)]
            if not cells or not re.match(r"^\d{4}-[A-Za-z]{3}$", cells[0]): continue
            yr = int(cells[0][:4])
            for k in range(1, len(cells) - 1, 2):
                dmd, val = cells[k], cells[k + 1].replace(",", "")
                if re.match(r"^\d{2}/\d{2}$", dmd) and re.match(r"^\d+(\.\d+)?$", val):
                    m, dd = int(dmd[:2]), int(dmd[3:])
                    y = yr - 1 if (cells[0][5:].lower() == "jan" and m == 12) else yr
                    try: out.append((dt.date(y, m, dd), float(val)))
                    except ValueError: pass
        out = sorted(set(out))[-260:]
        hlog("EIA", name, bool(out), out[-1][0] if out else None, n=len(out), note="" if out else "table didn't parse")
        return out
    except Exception as e:
        print(f"EIA SPR failed: {e}"); hlog("EIA", name, False, note=str(e)[:90]); return []

# ECB Composite Indicator of Systemic Stress (CISS): daily, free, no key
def ecb_ciss(area):
    name = f"Stress index ({'euro area' if area == 'U2' else area})"
    if MOCK:
        random.seed("ciss" + area)
        out = [(TODAY - days(800 - i), 0.08 + 0.04 * math.sin(i / 40) + random.gauss(0, 0.01)) for i in range(0, 800, 1)]
        hlog("ECB", name, True, out[-1][0], n=len(out)); return out
    url = (f"https://data-api.ecb.europa.eu/service/data/CISS/D.{area}.Z0Z.4F.EC.SS_CIN.IDX"
           f"?format=csvdata&startPeriod={(TODAY - days(800)).isoformat()}")
    try:
        out = []
        for r in csv.DictReader(io.StringIO(http(url, tries=2))):
            try: out.append((dt.date.fromisoformat(r["TIME_PERIOD"][:10]), float(r["OBS_VALUE"])))
            except (KeyError, TypeError, ValueError): pass
        out.sort()
        hlog("ECB", name, bool(out), out[-1][0] if out else None, n=len(out), note="" if out else "no observations")
        return out
    except Exception as e:
        print(f"ECB CISS {area} failed: {e}"); hlog("ECB", name, False, note=str(e)[:90]); return []

# CFTC weekly futures positioning (Commitments of Traders), free Socrata API
CFTC_MKTS = [("sp", "S&P 500 futures", "13874A", "gpe5-46if", "lev_money_positions_long", "lev_money_positions_short", "Hedge funds"),
             ("ust", "10-yr Treasury futures", "043602", "gpe5-46if", "lev_money_positions_long", "lev_money_positions_short", "Hedge funds"),
             ("yen", "Japanese yen futures", "097741", "gpe5-46if", "lev_money_positions_long", "lev_money_positions_short", "Hedge funds"),
             ("gold", "Gold futures", "088691", "72hh-3qpy", "m_money_positions_long_all", "m_money_positions_short_all", "Money managers")]
POS_NOTE = {"sp": "Net position as % of open interest. Crowded long means more fuel for a drop; crowded short means squeeze risk.",
            "ust": "A record net short is the Treasury basis trade. A fast unwind can spike yields, as in March 2020.",
            "yen": "Crowded short yen means the carry trade is crowded; a yen jump forces selling everywhere, as in August 2024.",
            "gold": "Crowded long means pullback risk. Crowded short has often marked good entry points."}

def cftc():
    out = {}
    for key, name, code, ds, fl_, fs_, who in CFTC_MKTS:
        if MOCK:
            random.seed("cftc" + key); base = {"sp": -12, "ust": -35, "yen": -2, "gold": 26}[key]; ser = []
            for k in range(160):
                ser.append((TODAY - days(7 * (159 - k)), base + 8 * math.sin(k / 11) + random.gauss(0, 2)))
            out[key] = dict(name=name, who=who, series=ser); hlog("CFTC", name, True, ser[-1][0], n=len(ser)); continue
        url = f"https://publicreporting.cftc.gov/resource/{ds}.json?" + urllib.parse.urlencode(
            {"cftc_contract_market_code": code, "$order": "report_date_as_yyyy_mm_dd DESC", "$limit": 170}, quote_via=urllib.parse.quote)
        j = jget(url, "CFTC", name)
        ser = []
        for r in j or []:
            try:
                d = dt.date.fromisoformat(r["report_date_as_yyyy_mm_dd"][:10]); oi = float(r["open_interest_all"])
                if oi > 0: ser.append((d, (float(r[fl_]) - float(r[fs_])) / oi * 100))
            except Exception:
                pass
        ser.sort()
        if j is not None: hlog("CFTC", name, bool(ser), ser[-1][0] if ser else None, n=len(ser))
        if ser: out[key] = dict(name=name, who=who, series=ser)
    return out

def pos_read(p, t=None):
    if not p: return None
    ser = [x for x in p["series"] if t is None or x[0] <= t]
    if len(ser) < 30: return None
    last_d, v = ser[-1]
    win = [x for d, x in ser if d >= last_d - days(3 * 365)]
    pctl = sum(1 for x in win if x <= v) / len(win) * 100
    v4 = at(ser, last_d - days(28))
    if pctl >= 90: flag = "Crowded long" if v > 0 else "Least short in 3 yrs"
    elif pctl <= 10: flag = "Crowded short" if v < 0 else "Least long in 3 yrs"
    else: flag = "Normal"
    return dict(v=v, pctl=pctl, d4=(v - v4) if num(v4) else None, flag=flag, asof=last_d)

# ---- 3-state trend signal (a free stand-in for 42 Macro's VAMS, which is proprietary)
def trend3(series, t=None):
    """Volatility-adjusted momentum. Returns (state, z63, z21); state is Bullish, Neutral, Bearish or None."""
    closes = [c for d, c in series if (t is None or d <= t) and num(c) and c > 0]
    if len(closes) < 70: return None, None, None
    rets = [math.log(closes[i] / closes[i - 1]) for i in range(len(closes) - 63, len(closes))]
    sd = statistics.pstdev(rets) or 1e-9
    z63 = math.log(closes[-1] / closes[-64]) / (sd * math.sqrt(63))
    z21 = math.log(closes[-1] / closes[-22]) / (sd * math.sqrt(21))
    st = "Bullish" if (z63 >= 0.5 and z21 > -0.5) else "Bearish" if (z63 <= -0.5 and z21 < 0.5) else "Neutral"
    return st, z63, z21

TREND_TONE = {"Bullish": "green", "Neutral": "yellow", "Bearish": "red", None: "grey"}

# ---- growth / inflation regime (42 Macro's GRID, rebuilt from free FRED data)
GROWTH_IDS = [("INDPRO", "Industrial production"), ("RRSFS", "Real retail sales"), ("PAYEMS", "Payrolls"),
              ("W875RX1", "Real income ex transfers")]
REGIMES = ["Goldilocks", "Reflation", "Inflation", "Deflation"]
RISK_ON = ("Goldilocks", "Reflation")
REGIME_TONE = {"Goldilocks": "green", "Reflation": "green", "Inflation": "red", "Deflation": "yellow", None: "grey"}
REGIME_NOTE = {"Goldilocks": "Growth speeding up, inflation cooling. Best for stocks, especially tech and long bonds.",
               "Reflation": "Growth and inflation both speeding up. Good for stocks, commodities and cyclicals; bad for bonds.",
               "Inflation": "Growth slowing while inflation speeds up. Hardest regime for stocks and bonds; gold and commodities hold up.",
               "Deflation": "Growth and inflation both slowing. Bonds, the dollar and defensive sectors lead; stocks struggle."}

def _yoy_chg(s):
    """Monthly series -> list of (date, yoy %, 3-month change in yoy, pts)."""
    out = []
    for i in range(15, len(s)):
        a0, a12, b0, b12 = s[i][1], s[i - 12][1], s[i - 3][1], s[i - 15][1]
        if a12 and b12:
            y1, y0 = (a0 / a12 - 1) * 100, (b0 / b12 - 1) * 100
            out.append((s[i][0], y1, y1 - y0))
    return out

def _z(seq, k):
    if k < 0 or k >= len(seq): return None
    win = seq[max(0, k - 120):k + 1]
    sd = statistics.pstdev(win) if len(win) > 12 else None
    return seq[k] / sd if sd else None

def quad(g, i):
    return ("Goldilocks" if i < 0 else "Reflation") if g >= 0 else ("Inflation" if i >= 0 else "Deflation")

def grid(S):
    comps = [(nm, _yoy_chg(S.get(sid) or [])) for sid, nm in GROWTH_IDS]
    comps = [(nm, yc) for nm, yc in comps if len(yc) > 30]
    cpi = _yoy_chg(S.get("CPIAUCSL") or [])
    if not comps or len(cpi) < 30: return None
    trail = []
    for k in range(7):
        gz = [_z([c for _, _, c in yc], len(yc) - 1 - k) for _, yc in comps]
        gz = [z for z in gz if num(z)]
        iz = _z([c for _, _, c in cpi], len(cpi) - 1 - k)
        if gz and num(iz): trail.append((sum(gz) / len(gz), iz, cpi[len(cpi) - 1 - k][0]))
    if not trail: return None
    g, i, asof = trail[0]
    return dict(g=g, i=i, regime=quad(g, i), trail=trail, asof=asof,
                parts=[(nm, yc[-1][1], yc[-1][2], yc[-1][0]) for nm, yc in comps],
                cpi=(cpi[-1][1], cpi[-1][2], cpi[-1][0]))

# Market vote: which regime are markets trading like? (Goldilocks, Reflation, Inflation, Deflation); +1 should rise, -1 should fall, 0 no vote
VOTE = [("SPY", "S&P 500", (1, 1, -1, -1)), ("QQQ", "Nasdaq 100", (1, 0, -1, -1)), ("IWM", "Small caps", (1, 1, -1, -1)),
        ("TLT", "Long Treasuries", (1, -1, -1, 1)), ("GLD", "Gold", (0, 1, 1, 1)), ("DBC", "Commodities", (0, 1, 1, -1)),
        ("X:USD", "Dollar", (-1, -1, 1, 1)), ("HYG", "Junk bonds", (1, 1, -1, -1)), ("BTC-USD", "Bitcoin", (1, 1, -1, -1)),
        ("XLU", "Utilities", (0, -1, 1, 1)), ("XLE", "Energy", (-1, 1, 1, -1)), ("HG=F", "Copper", (1, 1, 0, -1))]

def market_vote(trend_of, t=None):
    rows, score, cnt = [], [0.0] * 4, [0] * 4
    for sym, nm, exp in VOTE:
        st = trend_of(sym, t)
        rows.append((nm, st, exp))
        if st is None: continue
        sg = {"Bullish": 1, "Neutral": 0, "Bearish": -1}[st]
        for k in range(4):
            if exp[k]:
                cnt[k] += 1; score[k] += 1 if sg == exp[k] else 0
    if not any(cnt): return None
    share = [score[k] / cnt[k] if cnt[k] else 0 for k in range(4)]
    best = max(range(4), key=lambda k: (share[k], score[k]))
    return dict(regime=REGIMES[best], share=share, agree=int(score[best]), of=cnt[best], rows=rows)

# ---- KISS-style sizing (42 Macro publishes the rules in outline: max 60% stocks, 30% gold, 10% bitcoin)
TM = {"Bullish": 1.0, "Neutral": 0.5, "Bearish": 0.0}

def kiss_alloc(mreg, tr_stock, tr_gold, tr_bond, tr_btc, stress):
    if not mreg: return None
    smax = 60 if mreg in RISK_ON else 30
    def_name, tr_def = ("Treasuries", tr_bond) if mreg == "Deflation" else ("Gold", tr_gold)
    stocks = smax * TM.get(tr_stock or "Neutral", 0.5)
    brake = stress == "RED" and stocks > smax * 0.5
    if brake: stocks = smax * 0.5
    dfn = 30 * TM.get(tr_def or "Neutral", 0.5)
    btc = 10 * TM.get(tr_btc or "Neutral", 0.5)
    return dict(stocks=stocks, smax=smax, dfn=dfn, def_name=def_name, btc=btc, cash=100 - stocks - dfn - btc,
                brake=brake, tr_stock=tr_stock, tr_def=tr_def, tr_btc=tr_btc, tr_gold=tr_gold, mreg=mreg)

# ---- trigger dials: each input reads 0 when calm, 70 at its red line, 100 at a crisis extreme
def sc_in(v, calm, red, ext):
    if not num(v): return None
    if red < calm: v, calm, red, ext = -v, -calm, -red, -ext
    if v <= calm: return 0.0
    if v <= red: return 70 * (v - calm) / (red - calm)
    return min(100.0, 70 + 30 * (v - red) / (ext - red))

def _sofr_gap(c, t, sid):
    a, b = at(c["S"].get(sid) or [], t), at(c["S"].get("IORB") or [], t)
    return (a - b) * 100 if num(a, b) else None

def _brent(c, t):
    v = at(pser(c["P"], "BZ=F"), t)
    return v if num(v) else at(c["S"].get("DCOILBRENTEU") or [], t)

def _brent_chg(c, t):
    ser = pser(c["P"], "BZ=F") or c["S"].get("DCOILBRENTEU") or []
    return chg_pct(ser, t, 30)

def _yen_1m(c, t):
    ys = pser(c["P"], "JPY=X") or c["S"].get("DEXJPUS") or []
    u, u1 = at(ys, t), at(ys, t - days(30))
    return (u1 / u - 1) * 100 if num(u, u1) and u else None

def _jgb_6m(c, t):
    s = c["S"].get("IRLTLT01JPM156N") or []
    a, b = at(s, t), at(s, t - days(182))
    return a - b if num(a, b) else None

def _yen_crowd(c, t):
    r = pos_read((c.get("cftc") or {}).get("yen"), t)
    return 100 - r["pctl"] if r else None

def _eu_sp(key):
    return lambda c, t: at((c.get("eu") or {}).get(key) or [], t)

def _eu_src(c):
    return (c.get("eu") or {}).get("src") or "n/a"

def _eur_3m(c, t):
    return chg_pct(pser(c["P"], "EURUSD=X") or c["S"].get("DEXUSEU") or [], t, 91)

DIALS = [
    ("credit", "Private credit", [
        ("CCC junk spread", lambda c, t: at(c["S"].get("BAMLH0A3HYC") or [], t), 8, 12, 20, "pct", "FRED (ICE BofA)", "The weakest borrowers crack first."),
        ("BIZD, listed private-credit funds", lambda c, t: dd_at(c["P"], "BIZD", t), -5, -20, -40, "off", "Yahoo", ""),
        ("Alt managers (OWL, ARES, APO, BX)", lambda c, t: mean_of([dd_at(c["P"], s, t) for s in ("OWL", "ARES", "APO", "BX")]), -10, -40, -60, "off", "Yahoo", "Fund gating news shows up here first."),
        ("Leveraged loans (BKLN)", lambda c, t: dd_at(c["P"], "BKLN", t), -1, -6, -12, "off", "Yahoo", "")]),
    ("funding", "Funding plumbing", [
        ("SOFR vs the Fed's reserve rate", lambda c, t: _sofr_gap(c, t, "SOFR"), 0, 5, 25, "bp", "FRED", "Above 0 means cash is getting scarce."),
        ("Top 1% of repo trades vs reserve rate", lambda c, t: _sofr_gap(c, t, "SOFR99"), 5, 25, 75, "bp", "FRED (SOFR 99th pct)", "Catches spikes the average hides."),
        ("Commercial paper spread", lambda c, t: at(c["S"].get("X:CP") or [], t), 10, 60, 120, "bp0", "FRED", ""),
        ("Fed repo window use, 5-day avg", lambda c, t: mean_recent(c["S"].get("RPONTTLD") or c["S"].get("RPONTSYD") or [], t), 0, 25, 75, "B", "FRED (NY Fed)", "Banks borrowing cash from the Fed's standing repo window, all collateral types. Some use around month-end is routine.")]),
    ("ai", "AI debt", [
        ("Nvidia", lambda c, t: dd_at(c["P"], "NVDA", t), -10, -40, -60, "off", "Yahoo", ""),
        ("Semiconductors (SMH)", lambda c, t: dd_at(c["P"], "SMH", t), -10, -35, -50, "off", "Yahoo", ""),
        ("Oracle, most indebted hyperscaler", lambda c, t: dd_at(c["P"], "ORCL", t), -10, -45, -65, "off", "Yahoo", "Capex runs about twice its operating cash flow."),
        ("CoreWeave, leveraged AI cloud", lambda c, t: dd_at(c["P"], "CRWV", t), -20, -60, -80, "off", "Yahoo", "The canary for debt-funded data centers."),
        ("Nebius, leveraged AI cloud", lambda c, t: dd_at(c["P"], "NBIS", t), -20, -60, -80, "off", "Yahoo", "Another debt-funded GPU cloud. Moves with CoreWeave."),
        ("SoftBank, OpenAI's biggest backer", lambda c, t: dd_at(c["P"], "9984.T", t), -10, -45, -65, "off", "Yahoo (Tokyo)",
         "Free stand-in for its credit default swaps, which aren't free. Its debt-funded OpenAI stake makes it the market's AI-credit bellwether."),
        ("Investment-grade spread", lambda c, t: at(c["S"].get("BAMLC0A0CM") or [], t), 0.8, 1.5, 2.5, "pct", "FRED (ICE BofA)", "AI is about 30% of new high-grade bond supply.")]),
    ("treasury", "Treasury market", [
        ("10-yr yield", lambda c, t: at(c["S"].get("DGS10") or [], t), 4.25, 5.5, 6.25, "pct", "FRED", "Red line matches your US 10Y crisis light."),
        ("10-yr term premium", lambda c, t: at(c["S"].get("THREEFYTP10") or [], t), 0.25, 1.25, 2.0, "pct", "FRED (Kim-Wright)", ""),
        ("MOVE, bond volatility", lambda c, t: at(pser(c["P"], "^MOVE"), t), 80, 140, 180, "n", "Yahoo", ""),
        ("Dealers stuck with long auctions", lambda c, t: dealer_share(c.get("auctions") or [], t), 10, 20, 30, "pct1", "Treasury Fiscal Data", "Share of the last three 10-30 year auctions left to dealers. High = weak demand.")]),
    ("oil", "Oil shock", [
        ("Brent crude", _brent, 75, 100, 140, "$", "Yahoo / FRED", "Red line matches your Brent gauge."),
        ("Brent, 1-month change", _brent_chg, 0, 25, 50, "chg", "Yahoo / FRED", ""),
        ("5y5y inflation expectations", lambda c, t: at(c["S"].get("T5YIFR") or [], t), 2.2, 2.8, 3.2, "pct", "FRED", "Whether markets think an oil spike will stick.")]),
    ("yen", "Yen carry", [
        ("Yen vs dollar, 1 month", _yen_1m, 0, 5, 10, "yen", "Yahoo / FRED", "A fast yen rise forces carry trades to unwind."),
        ("Japan 10-yr, 6-month change", _jgb_6m, 0, 0.5, 1.0, "pts", "FRED (OECD)", ""),
        ("Japan 10-yr yield", lambda c, t: at(c["S"].get("IRLTLT01JPM156N") or [], t), 1.5, 3.25, 4.0, "pct", "FRED (OECD)", "Higher yields pull Japanese money home."),
        ("How crowded the yen short is", _yen_crowd, 50, 90, 99, "pctl", "CFTC", "Hedge funds' net yen position vs the last 3 years.")]),
    ("euro", "Euro stress", [
        ("France stress index (ECB CISS)", lambda c, t: at(c["S"].get("X:CISS_FR") or [], t), 0.10, 0.35, 0.60, "idx", "ECB (daily)",
         "The ECB's own stress gauge for France, 0 to 1. Daily, so it moves before the monthly spread data."),
        ("France vs Germany, 10-yr", _eu_sp("fr"), 0.6, 1.5, 2.5, "sp", _eu_src, "The likeliest weak link this cycle. It peaked near 1.9 pts in late 2011."),
        ("Italy vs Germany, 10-yr", _eu_sp("it"), 1.25, 2.5, 4.5, "sp", _eu_src, "The 2011 crisis gauge. It peaked near 5.5 pts in November 2011."),
        ("European banks (EUFN)", lambda c, t: dd_at(c["P"], "EUFN", t), -5, -20, -40, "off", "Yahoo", ""),
        ("French banks (BNP, SocGen, Credit Agricole)", lambda c, t: mean_of([dd_at(c["P"], s, t) for s in ("BNP.PA", "GLE.PA", "ACA.PA")]), -10, -30, -50, "off", "Yahoo",
         "They hold a lot of French government debt, so a bond selloff hits them directly: the 2011 doom loop."),
        ("Euro vs dollar, 3 months", _eur_3m, 0, -6, -12, "eur", "Yahoo / FRED", "A falling euro makes Europe's dollar debts harder to roll over."),
        ("Fed swap lines in use", lambda c, t: lvl_b(c["S"], "SWPT", t), 1, 5, 50, "B", "FRED (Fed H.4.1)",
         "Dollars the Fed lends to foreign central banks, the ECB first. A jump means Europe is short of dollars. Same reading as nozzle 6.")]),
]

def fmt_in(v, unit):
    if not num(v): return "n/a"
    return {"pct": f"{v:.2f}%", "pct1": f"{v:.1f}%", "off": f"{v:.1f}% off high", "bp": f"{v:+.0f} bp", "bp0": f"{v:.0f} bp",
            "B": f"${v:.1f}B", "n": f"{v:.0f}", "idx": f"{v:.2f}", "$": f"${v:.0f}", "chg": f"{v:+.1f}%", "yen": f"{v:+.1f}%",
            "pts": f"{v:+.2f} pts", "pctl": f"{v:.0f} of 100", "sp": f"{v:.2f} pts", "eur": f"{v:+.1f}%"}.get(unit, f"{v:.2f}")

def fmt_red(r, unit):
    return {"pct": f"{r:g}%", "pct1": f"{r:g}%", "off": f"{r:g}%", "bp": f"{r:g} bp", "bp0": f"{r:g} bp", "B": f"${r:g}B",
            "n": f"{r:g}", "$": f"${r:g}", "chg": f"+{r:g}%", "yen": f"+{r:g}%", "pts": f"+{r:g} pts", "pctl": f"{r:g}",
            "sp": f"{r:g} pts", "eur": f"{r:g}%"}.get(unit, f"{r:g}")

def dial_eval(spec, ctx, t):
    rows = []
    for nm, fn, calm, red, ext, unit, src, note in spec:
        try: v = fn(ctx, t)
        except Exception: v = None
        rows.append(dict(name=nm, v=v, s=sc_in(v, calm, red, ext), red=red, unit=unit, src=src(ctx) if callable(src) else src, note=note))
    ss = [r["s"] for r in rows if num(r["s"])]
    if len(ss) < 2: return None, rows
    return 0.5 * max(ss) + 0.5 * sum(ss) / len(ss), rows

def dial_zone(s):
    if not num(s): return "grey", "No data"
    return ("red", "Firing") if s >= 70 else ("yellow", "Building") if s >= 40 else ("green", "Calm")

def funding_window(t):
    if (t.month == 12 and t.day >= 15) or (t.month == 1 and t.day <= 5): return "Year-end window: Dec 15 to Jan 5"
    if t.month in (3, 6, 9) and t.day >= 24: return "Quarter-end window"
    return ""

def manual_flags():
    out = []
    if os.path.exists("triggers.txt"):
        for line in open("triggers.txt"):
            s = line.split("#")[0].strip()
            if not s: continue
            k, _, note = s.partition(":")
            out.append((k.strip().upper(), note.strip()))
    return out

def ai_read(ctx):
    """Is the AI selloff still only in the stocks, or has it reached the debt?"""
    P, S = ctx["P"], ctx["S"]
    dds = [x for x in (dd_at(P, s_, TODAY) for s_ in ("ORCL", "CRWV", "NBIS", "9984.T")) if num(x)]
    ig, ig1 = at(S.get("BAMLC0A0CM") or [], TODAY), at(S.get("BAMLC0A0CM") or [], TODAY - days(30))
    if not dds or not num(ig, ig1): return ""
    avg = sum(dds) / len(dds); dig = ig - ig1
    credit = "stressed" if ig >= 1.5 else "widening" if (dig >= 0.15 or ig >= 1.2) else "calm"
    lead = f"The leveraged AI borrowers (Oracle, CoreWeave, Nebius, SoftBank) average {abs(avg):.0f}% below their highs"
    cr = f"high-grade spreads {ig:.2f}% ({dig:+.2f} in a month)"
    if avg > -25:
        return f"{lead}: stocks holding up, {cr}."
    if credit == "calm":
        return f"{lead}, but {cr}: the stocks are giving, the debt hasn't yet. Watch for spreads widening 0.15+ in a month."
    if credit == "widening":
        return f"{lead} and {cr}: stocks and credit are now falling together. This is how stock losses turn into a funding problem."
    return f"{lead} and {cr}: AI credit is under real stress. Expect it to spread to the wider bond market."

def trigger_dials(ctx):
    dials = []
    for key, name, spec in DIALS:
        s, rows = dial_eval(spec, ctx, TODAY)
        s0, _ = dial_eval(spec, ctx, MONTH_AGO)
        top = max((r for r in rows if num(r["s"])), key=lambda r: r["s"], default=None)
        near = ""
        if top:
            past = top["s"] >= 70
            near = f'{top["name"]} {fmt_in(top["v"], top["unit"])}' + (f', past its {fmt_red(top["red"], top["unit"])} red line' if past else f'; red line is {fmt_red(top["red"], top["unit"])}')
        tag = ""
        if key == "funding":
            tag = funding_window(TODAY)
            sr = srf_read(ctx["S"], TODAY)
            if not tag and sr and sr["calendar"] and sr["pk"] >= 15: tag = "Repo-window use so far is month-end borrowing"
            if sr and sr["hot"]: tag = "Repo-window use outside month-end"
        dials.append(dict(key=key, name=name, s=s, s0=s0, rows=rows, near=near, tag=tag, read=ai_read(ctx) if key == "ai" else ""))
    valid = [d_ for d_ in dials if num(d_["s"])]
    valid.sort(key=lambda d_: -d_["s"])
    dials = valid + [d_ for d_ in dials if not num(d_["s"])]
    nred = sum(1 for d_ in valid if d_["s"] >= 70); nconv = sum(1 for d_ in valid if d_["s"] >= 55)
    nconv0 = sum(1 for d_ in dials if num(d_["s0"]) and d_["s0"] >= 55)
    if not valid: status, tone = "No data", "grey"
    elif nred >= 2: status, tone = "Crisis conditions", "red"
    elif nconv >= 3: status, tone = "Converging", "yellow"
    elif nred == 1: status, tone = "One trigger firing", "red"
    elif any(d_["s"] >= 40 for d_ in valid): status, tone = "Building", "yellow"
    else: status, tone = "Calm", "green"
    return dict(dials=dials, nred=nred, nconv=nconv, nconv0=nconv0, status=status, tone=tone, flags=manual_flags())

# ---- liquidity ball: every nozzle that adds or drains dollars
BALL_LADDER = ["Deflating fast", "Deflating", "Leak slowing", "Holding", "Reinflating"]
BALL_TONE = {"Deflating fast": "red", "Deflating": "red", "Leak slowing": "yellow", "Holding": "yellow", "Reinflating": "green", "No data": "grey"}
BALL_NEXT = {"Deflating fast": "Next step up: Deflating, when the 13-week drop shrinks to under 5%.",
             "Deflating": "Next step up: Leak slowing, when the 6-week pace is less than half the 13-week pace.",
             "Leak slowing": "Next step up: Holding, when the 13-week change gets back within 1% either way.",
             "Holding": "Next step up: Reinflating, when the total rises 1%+ over 13 weeks.",
             "Reinflating": "Top of the ladder. Watch for it slipping back under +1%.", "No data": ""}

def ball_state(m13, m6):
    if not num(m13): return "No data"
    if m13 <= -0.05: return "Deflating fast"
    if m13 <= -0.01: return "Leak slowing" if num(m6) and m6 / 6 > (m13 / 13) * 0.5 else "Deflating"
    if m13 < 0.01: return "Holding"
    return "Reinflating"

def month_turn(d):
    """Last 4 and first 2 calendar days of a month: settlement days when some repo-window use is routine."""
    end = ((d.replace(day=28) + days(4)).replace(day=1) - days(1)).day
    return d.day >= end - 3 or d.day <= 2

def srf_read(S, t):
    """Daily use of the Fed's standing repo window (all collateral). FRED's weekly balance-sheet repo line is a
    Wednesday snapshot, so overnight borrowing repaid before Wednesday never shows there."""
    src = "RPONTTLD" if S.get("RPONTTLD") else "RPONTSYD"
    rp = [(d, v) for d, v in (S.get(src) or []) if d <= t and num(v)]
    if not rp: return None
    last5 = rp[-5:]
    pk_d, pk = max(last5, key=lambda x: x[1])
    yr = [x for x in rp if x[0].year == rp[-1][0].year]
    ym_d, ym = max(yr, key=lambda x: x[1])
    mbs = dict(S.get("RPONMBSD") or []).get(pk_d)
    off = [v for d, v in last5 if not month_turn(d)]
    big = [d for d, v in last5 if v >= 5]
    r = dict(last=rp[-1][1], last_d=rp[-1][0], avg5=sum(v for _, v in last5) / len(last5), pk=pk, pk_d=pk_d, ym=ym, ym_d=ym_d,
             mbs=(mbs / pk if num(mbs) and pk > 0 else None), off_max=max(off) if off else 0.0,
             calendar=bool(big) and all(month_turn(d) for d in big), all_collateral=(src == "RPONTTLD"))
    r["hot"] = r["off_max"] >= 15 or r["avg5"] >= 30
    return r

def balloon(S, us_liq, g_liq, bills, stable, fp):
    t = TODAY
    ch = lambda sid: chg_b(S, sid, t)
    walcl, tbill, swaps, loans, repo = ch("WALCL"), ch("WSHOBL"), ch("SWPT"), ch("WLCFLL"), ch("WORAL")
    emer = (loans or 0) + (repo or 0) if (num(loans) or num(repo)) else None
    runoff = walcl - (tbill or 0) - (emer or 0) - (swaps or 0) if num(walcl) else None
    tga = -ch("WTREGEN") if num(ch("WTREGEN")) else None
    rrp_lvl = lvl_b(S, "RRPONTSYD", t)
    rrp = -ch("RRPONTSYD") if num(ch("RRPONTSYD")) else None
    us_d = (at(us_liq, t) - at(us_liq, t - days(91))) * 1000 if num(at(us_liq, t), at(us_liq, t - days(91))) else None
    g_d = (at(g_liq, t) - at(g_liq, t - days(91))) * 1000 if num(at(g_liq, t), at(g_liq, t - days(91))) else None
    foreign = g_d - us_d if num(g_d, us_d) else None
    usd = chg_pct(S.get("DTWEXBGS") or [], t, 91)
    tb = None
    if bills:
        last_d, sh, tot = bills[-1]
        prev = [b for b in bills if b[0] <= last_d - days(80)]
        if prev: tb = (sh - prev[-1][1]) * tot
    banks = ch("TASACBW027SBOG")
    stab = (at(stable, t) - at(stable, t - days(91))) if num(at(stable, t), at(stable, t - days(91))) else None
    emer_lvl = (lvl_b(S, "WLCFLL", t) or 0) + (lvl_b(S, "WORAL", t) or 0)
    srf = srf_read(S, t)
    srf_txt = ""
    if srf:
        srf_txt = (f" Daily repo window: ${srf['last']:.1f}B on {srf['last_d'].strftime('%b %-d')}, 5-day average ${srf['avg5']:.0f}B"
                   + (f", peak ${srf['pk']:.1f}B on {srf['pk_d'].strftime('%b %-d')}" + (f" ({srf['mbs']:.0%} against mortgage bonds)" if num(srf['mbs']) else "")
                      if srf['pk'] >= 5 and srf['pk_d'] != srf['last_d'] else "")
                   + (f"; biggest day of {srf['ym_d'].year}: ${srf['ym']:.1f}B on {srf['ym_d'].strftime('%b %-d')}" if srf['ym'] >= 5 else "") + "."
                   + (" Heavy use outside month-end: banks need cash." if srf["hot"] else " Mostly month-end borrowing so far; it matters if it continues after the 2nd." if srf["calendar"] and srf["pk"] >= 15 else ""))
    swap_lvl = lvl_b(S, "SWPT", t)
    # (num, key, name, what it is, flow $B, stealth, group, shut threshold $B)
    N_ = [(1, "runoff", "Fed balance sheet (QT and runoff)", "Everything the Fed holds except the stealth lines below. Negative means bonds maturing without replacement.", runoff, False, "o", 10),
          (2, "tga", "Treasury cash account (TGA)", "Treasury spending down its cash adds money; refilling it drains.", tga, False, "o", 10),
          (3, "rrp", "Reverse repo", "Money-fund cash parked at the Fed. Draining it adds liquidity." + (" Nearly empty now." if num(rrp_lvl) and rrp_lvl < 50 else ""), rrp, False, "o", 10),
          (4, "bills", "Fed bill buying", "Called “reserve management,” not QE. Same effect on reserves.", tbill, True, "s", 10),
          (5, "emer", "Emergency lending", "Fed loans and repo on its balance sheet" + (f", now ${emer_lvl:.0f}B" if num(emer_lvl) else "") + " (Wednesday snapshot). A spike means banks need cash." + srf_txt, emer, True, "s", 2),
          (6, "swaps", "Dollar swap lines", "Dollars lent to foreign central banks" + (f", now ${swap_lvl:.1f}B" if num(swap_lvl) else "") + ". Opens in a global dollar squeeze.", swaps, True, "s", 2),
          (7, "tbills", "More bills, fewer bonds", "Treasury shifting borrowing to short bills leaves less duration for markets to absorb. Shown as the dollars moved into bills over 3 months; counts as stealth support above $100B.", tb, True, "s", 25),
          (8, "banks", "Banks buying Treasuries", "Looser capital rules let banks soak up government bonds.", banks, True, "s", 10),
          (9, "stable", "Stablecoins buying T-bills", "New buyers of short-term government debt.", stab, True, "s", 10),
          (10, "foreign", "Foreign central banks, in $", "ECB and Bank of Japan balance sheets. They shrink in dollar terms when the dollar rises.", foreign, False, "g", 25)]
    noz = []
    for n_, key, nm, desc, flow, stl, grp, th in N_:
        st = None if not num(flow) else "feed" if flow >= th else "leak" if flow <= -th else "shut"
        noz.append(dict(n=n_, key=key, name=nm, desc=desc, flow=flow, stealth=stl, group=grp, st=st,
                        val=(("$0B" if abs(flow) < 0.5 else f"{'+' if flow > 0 else '&#8722;'}${abs(flow):,.0f}B") if num(flow) else "n/a")))
    ust = None if not num(usd) else "leak" if usd >= 1 else "feed" if usd <= -1 else "shut"
    noz.append(dict(n=11, key="usd", name="Dollar", desc="A rising dollar tightens credit for everyone who borrows in dollars.", flow=None,
                    stealth=False, group="g", st=ust, val=(f"{usd:+.1f}% in 3 mo" if num(usd) else "n/a"), mag=abs(usd or 0) * 50))
    lq = g_liq if len(g_liq) > 20 else us_liq
    m13, m6 = momentum(lq, t, 91), momentum(lq, t, 42)
    state = ball_state(m13, m6)
    state0 = ball_state(momentum(lq, MONTH_AGO, 91), momentum(lq, MONTH_AGO, 42))
    official_easing = num(fp.get("hike")) and fp["hike"] <= -0.2
    stealth_hits = [x for x in noz if x["stealth"] and num(x["flow"]) and x["flow"] >= (100 if x["key"] == "tbills" else 25)]
    if ((num(emer_lvl) and emer_lvl >= 10) or (srf and srf["hot"])) and not any(x["key"] == "emer" for x in stealth_hits):
        stealth_hits.append(next(x for x in noz if x["key"] == "emer"))
    if num(swap_lvl) and swap_lvl >= 5 and not any(x["key"] == "swaps" for x in stealth_hits): stealth_hits.append(next(x for x in noz if x["key"] == "swaps"))
    stealth_total = sum(x["flow"] for x in noz if x["stealth"] and num(x["flow"]) and x["flow"] > 0)
    stealth_on = bool(stealth_hits) and not official_easing
    cnt = {k: sum(1 for x in noz if x["st"] == k) for k in ("leak", "feed", "shut")}
    return dict(noz=noz, state=state, state0=state0, m13=m13, m6=m6, level=last(lq)[1] if lq else None, global_=lq is g_liq,
                us_d=us_d, g_d=g_d, foreign=foreign, cnt=cnt, stealth_on=stealth_on, stealth_hits=[x["name"] for x in stealth_hits],
                stealth_total=stealth_total, official_easing=official_easing, us_m13=momentum(us_liq, t, 91), srf=srf)

def facility_scan(S):
    """Anything new on the Fed's weekly balance sheet? Returns (available, flags[(date, text)])."""
    need = ["WALCL", "WSHOSHO", "WLCFLL", "WORAL", "SWPT"]
    if any(len(S.get(s) or []) < 10 for s in need): return False, []
    flags = []
    dates = [d for d, _ in S["WALCL"]][-5:]
    for d in dates[1:]:
        p = d - days(7)
        def wk(sid):
            a, b = lvl_b(S, sid, d), lvl_b(S, sid, p)
            return a - b if num(a, b) else 0.0
        resid = wk("WALCL") - wk("WSHOSHO") - wk("WLCFLL") - wk("WORAL") - wk("SWPT")
        if abs(resid) >= 10: flags.append((d, f"{'+' if resid > 0 else '-'}${abs(resid):,.0f}B moved on the Fed's balance sheet outside securities, loans, repo and swaps"))
        if wk("WLCFLL") >= 10: flags.append((d, f"Fed lending jumped ${wk('WLCFLL'):,.0f}B in one week"))
    return True, flags

# ---- signal track record: how the crisis lights and regime did since 2000
BT_IDS = ["DTWEXBGS", "DGS10", "DEXJPUS", "IRLTLT01JPM156N", "BAMLH0A0HYM2", "BAMLH0A3HYC", "SOFR", "IORB", "IOER",
          "RIFSPPFAAD90NB", "DTB3", "DFF", "DGS2", "CPIAUCSL", "ICSA", "TEMPHELPS", "SAHMREALTIME"]
BT_START = dt.date(2000, 1, 7)

def gspc_daily():
    """S&P 500 daily closes since 2000 (Yahoo), for the track record."""
    if MOCK:
        random.seed("gspc"); x, out, d = 1400.0, [], dt.date(1999, 6, 1)
        while d <= TODAY:
            if d.weekday() < 5:
                shock = -0.03 if random.random() < 0.004 else 0
                x *= 1 + random.gauss(0.0003, 0.011) + shock; out.append((d, x))
            d += days(1)
        hlog("Yahoo", "^GSPC (history)", True, out[-1][0], n=len(out)); return out
    try:
        j = json.loads(http("https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC?period1=930000000&period2="
                            + str(int(time.time())) + "&interval=1d", tries=2))
        r = j["chart"]["result"][0]
        out = [(dt.datetime.fromtimestamp(t, dt.timezone.utc).date(), c) for t, c in zip(r["timestamp"], r["indicators"]["quote"][0]["close"]) if c]
        hlog("Yahoo", "^GSPC (history)", bool(out), out[-1][0] if out else None, n=len(out))
        return out
    except Exception as e:
        print(f"Yahoo ^GSPC history failed: {e}"); hlog("Yahoo", "^GSPC (history)", False, note=str(e)[:90]); return []

def big_drops(ser, th=0.15):
    out, peak, peak_d, in_dd, trough_d, depth = [], None, None, False, None, 0
    for d, v in ser:
        if peak is None or v > peak:
            if in_dd: out.append((peak_d, trough_d, depth)); in_dd = False
            peak, peak_d = v, d; continue
        x = v / peak - 1
        if x <= -th:
            if not in_dd: in_dd, trough_d, depth = True, d, x
            elif x < depth: trough_d, depth = d, x
    if in_dd: out.append((peak_d, trough_d, depth))
    return [x for x in out if x[0] >= BT_START]

def track_record(S, spx):
    if len(spx) < 1000: return None
    SL = dict(S)
    SL["IORB"] = sorted([x for x in (S.get("IOER") or []) if x[0] < dt.date(2021, 7, 29)] + (S.get("IORB") or []))
    SL["X:CP"] = join(SL.get("RIFSPPFAAD90NB") or [], SL.get("DTB3") or [], lambda a, b: (a - b) * 100)
    SL["X:VIXT"] = []
    weeks, d = [], BT_START
    while d <= TODAY - days(7):
        weeks.append(d); d += days(7)
    stat = {key: [] for key, *_ in LIGHTS}; reg = []
    for t in weeks:
        ls = []
        for key, name, fn, rule in LIGHTS:
            try: st = fn(SL, {}, t)["st"]
            except Exception: st = N
            stat[key].append(st); ls.append(dict(st=st))
        reg.append(regime_from(ls, SL, t))
    sd = [x[0] for x in spx]
    def fwd_dd(t, n=182):
        i0 = bisect.bisect_right(sd, t) - 1
        if i0 < 0: return None
        p0 = spx[i0][1]; i1 = bisect.bisect_right(sd, t + days(n))
        if i1 <= i0 + 1 or spx[-1][0] < t + days(n): return None
        return min(v for _, v in spx[i0 + 1:i1]) / p0 - 1
    def fwd_ret(t, n=182):
        a, b = at(spx, t), at(spx, t + days(n))
        return b / a - 1 if num(a, b) and spx[-1][0] >= t + days(n) else None
    drops = big_drops(spx)
    def score(name, flags):
        idx = [i for i, f in enumerate(flags) if f is not None]
        if not idx: return None
        since = weeks[idx[0]]
        red = [i for i in idx if flags[i]]
        eps, last_red = [], -99
        for i in red:
            if i - last_red > 4: eps.append(i)
            last_red = i
        hits = [i for i in eps if num(fwd_dd(weeks[i])) and fwd_dd(weeks[i]) <= -0.10]
        judged = [i for i in eps if num(fwd_dd(weeks[i]))]
        drops_in = [x for x in drops if x[0] >= since]
        caught = 0
        for pk, tr, dp in drops_in:
            if any(flags[i] for i in idx if pk - days(91) <= weeks[i] <= pk + days(45)): caught += 1
        fr = [fwd_ret(weeks[i]) for i in red]; fr = [x for x in fr if num(x)]
        fa = [fwd_ret(weeks[i]) for i in idx]; fa = [x for x in fa if num(x)]
        yrs = max(0.5, (weeks[idx[-1]] - since).days / 365.25)
        hr = len(hits) / len(judged) if judged else None
        cr = caught / len(drops_in) if drops_in else None
        if not eps: verdict, tone = "Never triggered", "grey"
        elif len(judged) < 3 or yrs < 8: verdict, tone = "Too little history", "grey"
        elif num(hr, cr) and hr >= 0.5 and cr >= 0.5: verdict, tone = "Trust it", "green"
        elif num(cr) and cr >= 0.5: verdict, tone = "Early but noisy", "yellow"
        elif num(hr) and hr >= 0.5: verdict, tone = "Rare but reliable", "yellow"
        else: verdict, tone = "Weak on its own", "red"
        return dict(name=name, since=since, eps=len(eps), judged=len(judged), hits=len(hits), hr=hr, caught=caught, ndrops=len(drops_in),
                    cr=cr, fwd_red=sum(fr) / len(fr) if fr else None, fwd_all=sum(fa) / len(fa) if fa else None,
                    wk_yr=len(red) / yrs, verdict=verdict, tone=tone)
    rows = []
    for key, name, fn, rule in LIGHTS:
        rows.append(score(name, [None if s == N else s == R for s in stat[key]]))
    rows.append(score("Overall regime RED", [None if r == "NO DATA" else r == "RED" for r in reg]))
    rows.append(score("Overall regime YELLOW or RED", [None if r == "NO DATA" else r in ("RED", "YELLOW") for r in reg]))
    return dict(rows=[r for r in rows if r], drops=drops, start=weeks[0], end=weeks[-1])

# ---- your portfolio vs the KISS-style targets (holdings.txt, weights only)
B_GOLD = {"GLD", "GLDM", "IAU", "IAUM", "SGOL", "AAAU", "BAR", "OUNZ", "PHYS", "GOLD", "GC=F", "SLV", "SIVR", "PSLV", "SILVER", "SI=F"}
B_BTC = {"IBIT", "FBTC", "BITB", "ARKB", "GBTC", "BTC", "BTC-USD", "BTCO", "HODL", "BRRR", "EZBC", "MSTR",
         "ETH", "ETH-USD", "ETHA", "FETH", "SOL", "SOL-USD", "SUI", "TAO", "AVAX", "CRYPTO"}
B_BOND = {"TLT", "IEF", "AGG", "BND", "SHY", "TIP", "SCHP", "VGIT", "GOVT", "FXNAX", "VGLT", "EDV", "ZROZ", "SCHZ", "VTIP", "STIP"}
B_CASH = {"SPAXX", "FDRXX", "FZFXX", "SPRXX", "USFR", "SGOV", "BIL", "SHV", "TFLO", "CASH", "MMF", "VMFXX", "SWVXX", "FNSXX", "FZDXX"}
BUCKETS = ["stocks", "gold", "bonds", "crypto", "cash", "other"]
# finer categories you can tag a holding with in holdings.txt; each rolls up into one KISS bucket
CATEGORIES = {
    "us-stocks": ("US stocks, broad", "stocks"), "us-bets": ("US sector and single-stock bets", "stocks"),
    "intl-stocks": ("Foreign developed stocks", "stocks"), "em-stocks": ("Emerging-market stocks", "stocks"),
    "reits": ("Real estate (REITs)", "stocks"),
    "treasuries": ("US Treasuries", "bonds"), "tips": ("Inflation-protected Treasuries (TIPS)", "bonds"),
    "core-bonds": ("Core bond funds (mixed)", "bonds"), "corp-bonds": ("Investment-grade corporate bonds", "bonds"),
    "short-bonds": ("Short-term bond funds", "bonds"), "junk-bonds": ("High-yield bonds", "bonds"),
    "cash": ("Cash and money market", "cash"), "bitcoin": ("Bitcoin", "crypto"), "crypto": ("Crypto", "crypto"),
    "gold": ("Gold and silver", "gold"), "commodities": ("Commodities", "other"), "alts": ("Alternatives (hedge-fund style)", "other"),
    "stocks": ("Stocks", "stocks"), "bonds": ("Bonds", "bonds"), "other": ("Other", "other")}
SAFE_BONDS = ("treasuries", "tips")

def bucket_of(tk):
    if tk in B_GOLD or tk.startswith(("GOLD", "SILVER")): return "gold"
    if tk in B_BTC: return "crypto"
    if tk in B_BOND: return "bonds"
    if tk in B_CASH: return "cash"
    return "stocks"

def portfolio(kz):
    if not os.path.exists("holdings.txt"): return dict(missing=True)
    rows = []
    for line in open("holdings.txt"):
        s = line.split("#")[0].strip()
        if not s: continue
        parts = s.replace(",", " ").split()
        if len(parts) < 2: continue
        tk, w = parts[0].upper(), _fl(parts[1].rstrip("%"))
        if not num(w) or w <= 0: continue
        c = parts[2].lower() if len(parts) > 2 else bucket_of(tk)
        c = {"silver": "gold", "btc": "bitcoin", "bond": "bonds", "stock": "stocks", "equity": "stocks"}.get(c, c)
        b = CATEGORIES[c][1] if c in CATEGORIES else "other"
        rows.append((tk, w, b, c))
    if not rows: return dict(empty=True)
    tot = sum(r[1] for r in rows)
    mine = {b: sum(r[1] for r in rows if r[2] == b) / tot * 100 for b in BUCKETS}
    cats = []
    for c in dict.fromkeys(r[3] for r in rows):
        rs = sorted((r for r in rows if r[3] == c), key=lambda r: -r[1])
        lab, b = CATEGORIES.get(c, (c.replace("-", " ").capitalize(), "other"))
        cats.append(dict(c=c, label=lab, b=b, pct=sum(r[1] for r in rs) / tot * 100, tickers=[r[0] for r in rs]))
    cats.sort(key=lambda x: (BUCKETS.index(x["b"]), -x["pct"]))
    safe = sum(x["pct"] for x in cats if x["c"] in SAFE_BONDS)
    lines = []
    if kz:
        tgt = {"stocks": kz["stocks"], "gold": kz["dfn"] if kz["def_name"] == "Gold" else 0.0,
               "bonds": kz["dfn"] if kz["def_name"] == "Treasuries" else 0.0, "crypto": kz["btc"], "cash": kz["cash"]}
        for b in ["stocks", "gold", "bonds", "crypto", "cash"]:
            dlt = mine[b] - tgt[b]
            act = "OK" if abs(dlt) < 5 else ("Trim" if dlt > 0 else "Add")
            lines.append(dict(b=b, mine=mine[b], tgt=tgt[b], d=dlt, act=act))
    off = [x for x in lines if x["act"] != "OK"]
    return dict(rows=rows, mine=mine, lines=lines, off=off, other=mine["other"], cats=cats, safe=safe)

# ---- catalyst calendar: the next 14 days of known risk events
FOMC_DECISIONS = ["2026-12-09", "2027-01-27", "2027-03-17", "2027-04-28", "2027-06-09", "2027-07-28", "2027-09-15", "2027-11-17"]
BOJ_DECISIONS = ["2026-12-18", "2027-01-22", "2027-03-18", "2027-04-28", "2027-06-11", "2027-07-22", "2027-09-22", "2027-10-29", "2027-12-17"]
ECB_DECISIONS = ["2026-12-17", "2027-02-04", "2027-03-18", "2027-04-29", "2027-06-10", "2027-07-22", "2027-09-09", "2027-10-28", "2027-12-16"]
FRED_REL = {"Consumer Price Index": ("CPI inflation report", "High", "Fed, Treasury market"),
            "Employment Situation": ("Jobs report", "High", "Recession watch, Fed"),
            "Personal Income and Outlays": ("PCE inflation (the Fed's gauge)", "High", "Fed"),
            "Gross Domestic Product": ("GDP", "Medium", "Regime"),
            "Producer Price Index": ("Producer prices", "Medium", "Inflation"),
            "Job Openings and Labor Turnover Survey": ("Job openings (JOLTS)", "Medium", "Jobs"),
            "Advance Monthly Sales for Retail and Food Services": ("Retail sales", "Medium", "Regime")}

def fred_calendar():
    if MOCK:
        return [(TODAY + days(4), "Jobs report", "High", "Recession watch, Fed"), (TODAY + days(9), "CPI inflation report", "High", "Fed, Treasury market")]
    if not FRED_KEY: return []
    q = urllib.parse.urlencode({"api_key": FRED_KEY, "file_type": "json", "realtime_start": TODAY.isoformat(),
                                "realtime_end": (TODAY + days(21)).isoformat(), "include_release_dates_with_no_data": "true",
                                "order_by": "release_date", "sort_order": "asc", "limit": 1000})
    j = jget("https://api.stlouisfed.org/fred/releases/dates?" + q, "FRED", "Release calendar")
    out, seen = [], set()
    for r in (j or {}).get("release_dates", []):
        m = FRED_REL.get((r.get("release_name") or "").strip())
        if not m: continue
        try: d = dt.date.fromisoformat(r["date"])
        except Exception: continue
        if (d, m[0]) in seen: continue
        seen.add((d, m[0])); out.append((d, m[0], m[1], m[2]))
    if j is not None: hlog("FRED", "Release calendar", True, TODAY, n=len(out))
    return out

def calendar(fedodds, upcoming):
    end = TODAY + days(14)
    ev = []
    fed_dates = {dt.date.fromisoformat(x) for x in FOMC_DECISIONS} | {m["date"] for m in (fedodds or [])}
    for d in sorted(fed_dates):
        if TODAY <= d <= end:
            m = next((m for m in (fedodds or []) if m["date"] == d), None)
            extra = ""
            if m:
                hk = m["odds"].get("hike25", 0) + m["odds"].get("hike_big", 0); ct = m["odds"].get("cut25", 0) + m["odds"].get("cut_big", 0)
                extra = f" (Kalshi: {hk*100:.0f}% hike)" if hk >= max(ct, 0.3) else f" (Kalshi: {ct*100:.0f}% cut)" if ct >= 0.3 else f" (Kalshi: {m['odds'].get('hold', 0)*100:.0f}% hold)"
            ev.append((d, "Fed rate decision" + extra, "High", "Fed, all dials"))
    for x in BOJ_DECISIONS:
        d = dt.date.fromisoformat(x)
        if TODAY <= d <= end: ev.append((d, "Bank of Japan rate decision", "High", "Yen carry"))
    for x in ECB_DECISIONS:
        d = dt.date.fromisoformat(x)
        if TODAY <= d <= end: ev.append((d, "ECB rate decision", "High", "Euro stress"))
    for d, lab, imp, touch in fred_calendar():
        if TODAY <= d <= end: ev.append((d, lab, imp, touch))
    for d, lab in upcoming or []:
        if TODAY <= d <= end: ev.append((d, lab, "Medium", "Treasury market"))
    ye = dt.date(TODAY.year, 12, 31)
    if TODAY <= ye <= end or (TODAY.month == 12 and TODAY.day >= 15):
        ev.append((ye if ye >= TODAY else TODAY, "Year-end: banks shrink balance sheets and repo rates can spike (Dec 15 to Jan 5)", "High", "Funding plumbing"))
    for mth in (3, 6, 9):
        qe = dt.date(TODAY.year, mth, 30)
        if TODAY <= qe <= end: ev.append((qe, "Quarter-end funding pressure", "Medium", "Funding plumbing"))
    if os.path.exists("events.txt"):
        for line in open("events.txt"):
            s = line.split("#")[0].strip()
            if not s: continue
            mm = re.match(r"(\d{4}-\d{2}-\d{2})\s*[|,]?\s*(.+)", s)
            if not mm: continue
            try: d = dt.date.fromisoformat(mm.group(1))
            except ValueError: continue
            parts = [p.strip() for p in mm.group(2).split("|")]
            if TODAY <= d <= end: ev.append((d, parts[0], parts[1] if len(parts) > 1 else "Medium", parts[2] if len(parts) > 2 else ""))
    ev.sort(key=lambda e: (e[0], 0 if e[2] == "High" else 1))
    return ev

# ---- data health report
CORE_FEEDS = {("FRED", s) for s in ("DTWEXBGS", "DGS10", "BAMLH0A0HYM2", "BAMLH0A3HYC", "SOFR", "IORB", "DFF", "IRLTLT01JPM156N",
                                    "WALCL", "WTREGEN", "RRPONTSYD", "RIFSPPFAAD90NB", "DTB3")} | {("Yahoo", s) for s in ("JPY=X", "SPY")}

def stale_limit(src, name, S):
    if src == "FRED":
        s = S.get(name) or []
        gaps = sorted((s[i][0] - s[i - 1][0]).days for i in range(max(1, len(s) - 10), len(s)))
        g = gaps[len(gaps) // 2] if gaps else 1
        if name in ("IOER",): return None          # discontinued in 2021; kept only for the track record
        if name in ("CSUSHPINSA", "TRUCKD11"): return 135   # monthly with a 2-3 month publishing lag
        if name == "GDPNOW": return 140           # quarterly nowcast; a new quarter's estimate starts ~4 weeks into the quarter
        if name.startswith("IHLIDX"): return 30   # Indeed: daily index, but FRED posts it weekly with a 1-2 week lag (longer on holidays)
        return 14 if g <= 1.5 else 28 if g <= 8 else 100 if g <= 40 else int(g * 2.5 + 30)
    return {"Yahoo": 7, "CFTC": 14, "DefiLlama": 5, "Treasury": 75, "ECB": 10, "EIA": 16, "ISM": 70}.get(src)

FEED_NAMES = {"DTWEXBGS": "Broad dollar index", "DGS10": "10-yr Treasury yield", "BAMLH0A0HYM2": "Junk bond spread",
              "BAMLH0A3HYC": "CCC bond spread", "SOFR": "SOFR repo rate", "IORB": "Fed reserve rate (IORB)", "DFF": "Fed funds rate",
              "IRLTLT01JPM156N": "Japan 10-yr yield", "WALCL": "Fed balance sheet", "WTREGEN": "Treasury cash account",
              "RRPONTSYD": "Reverse repo", "RPONTTLD": "Fed repo window, all collateral", "RPONMBSD": "Fed repo window, mortgage collateral", "RPONTSYD": "Fed repo window, Treasury collateral", "RIFSPPFAAD90NB": "Commercial paper rate", "DTB3": "3-month T-bill rate",
              "JPY=X": "Yen", "SPY": "S&P 500 ETF", "WSHOBL": "Fed bill holdings", "SOFR99": "SOFR 99th percentile",
              "T5YIFR": "5y5y inflation expectations", "TASACBW027SBOG": "Bank Treasury holdings", "CPIAUCSL": "CPI",
              "IRLTLT01ITM156N": "Italy 10-yr yield", "IRLTLT01FRM156N": "France 10-yr yield", "IRLTLT01DEM156N": "Germany 10-yr yield",
              "EUFN": "European financials ETF", "EURUSD=X": "Euro vs dollar", "SWPT": "Fed swap lines",
              "WMTSECL1": "Foreign central banks' Treasuries", "DPSACBW027SBOG": "Bank deposits", "WLCFLPCL": "Fed discount window",
              "DEXCHUS": "Chinese yuan (backup)", "CNY=X": "Chinese yuan", "GDPNOW": "Atlanta Fed GDPNow",
              "DPSSCBW027SBOG": "Small-bank deposits", "CORALACBS": "Bank charge-offs", "DRBLACBS": "Business loan delinquency",
              "MEDLISPRIUS": "Listing prices", "PRIREDCOUUS": "Price-cut listings", "ACTLISCOUUS": "Homes for sale",
              "MSACSR": "New-home supply", "MORTGAGE30US": "Mortgage rate", "BAMLEMCBPIOAS": "EM corporate spread",
              "PFOODINDEXM": "Global food prices", "TTF=F": "European natural gas",
              "TTLCONS": "Construction spending", "PRRESCONS": "Home building spending", "PNRESCONS": "Business building spending",
              "HOUST": "Housing starts", "USCONS": "Construction jobs", "TRUCKD11": "Truck tonnage", "FRGSHPUSM649NCIS": "Cass freight",
              "CES4348400001": "Trucking jobs"}

def health_report(S, dj):
    probs, n_ok = [], 0
    for (src, name), h in sorted(HEALTH.items()):
        issue, sev = None, "yellow"
        if not h["ok"]:
            issue = "Didn't load" + (f": {h['note']}" if h["note"] else "")
        else:
            lim = stale_limit(src, name, S)
            if h["last"] and lim and (TODAY - h["last"]).days > lim:
                issue = f"Stale: newest data is from {h['last'].strftime('%b %-d, %Y')}"
            elif h.get("cached"):
                issue, sev = h["note"], "cache"
            elif h["note"]:
                issue, sev = h["note"], "grey"
        if (src, name) in CORE_FEEDS and issue and sev not in ("grey", "cache"): sev = "red"
        if sev == "cache": sev = "yellow"
        if issue: probs.append(dict(src=src, name=f"{FEED_NAMES[name]} ({name})" if name in FEED_NAMES else name, issue=issue, sev=sev,
                                    short=FEED_NAMES.get(name, name)))
        else: n_ok += 1
    if dj.get("ok"):
        wk = [w for w in djc_weeks(dj) if not w["partial"]][-4:]
        if len(wk) == 4 and all(w["jobs"] == 0 for w in wk) and any((v or 0) > 0 for v in (dj.get("ests") or {}).values()):
            probs.append(dict(src="DailyJobCuts", name="Layoff list", sev="yellow",
                              issue="Zero announced cuts for 4 straight weeks while monthly estimates show cuts. The source page has probably changed format."))
        thin = []
        for m0, est in est_months(dj.get("ests")):
            got = sum(e[2] or 0 for e in dj.get("entries", []) if e[0].year == m0.year and e[0].month == m0.month)
            if got < 0.4 * est: thin.append(f"{m0.strftime('%B')} ({got:,} read vs their {est:,} estimate)")
        if thin:
            probs.append(dict(src="DailyJobCuts", name="Layoff list", sev="grey",
                              issue="Partial read of " + "; ".join(thin) + ". The trend uses their monthly estimate, so the verdict isn't affected; the weekly bars for that month are understated."))
    core_bad = [p for p in probs if p["sev"] == "red"]
    tone = "red" if core_bad else "yellow" if any(p["sev"] == "yellow" for p in probs) else "green"
    return dict(probs=probs, n_ok=n_ok, n=len(HEALTH), tone=tone, core_bad=[p.get("short", p["name"]) for p in core_bad])

# =========================================================================== add-on rendering (Dec 2026)

ADDON_CSS = """
/* cockpit */
.cock{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;padding-top:14px;padding-bottom:4px}
.cock a{display:block;background:var(--cb);border-radius:12px;padding:9px 11px;color:inherit;text-decoration:none;border:1px solid color-mix(in srgb,var(--c) 25%,transparent)}
.cock small{display:block;font-size:12px;color:var(--mut);font-weight:600}.cock b{display:block;font-family:'Inter Tight',Inter,sans-serif;font-size:17px;line-height:1.2;color:var(--c)}
.cock span{display:block;font-size:12px;color:var(--mut);line-height:1.3;margin-top:2px}
.warnbar{background:var(--rbg);color:var(--r);border-radius:10px;padding:8px 12px;margin:10px 0 0;font-weight:600;font-size:14px}
.warnbar a{color:inherit}
/* trigger dials */
.dials{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.dial{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:12px}
.dial[open]{grid-column:1/-1}
.dial summary{display:flex;flex-direction:column;gap:4px}
.dn{font-size:14px;font-weight:700;line-height:1.2}
.gsvg{width:100%;max-width:190px;height:auto;display:block}
.dial[open] .gsvg{max-width:220px}
.gz-g{stroke:color-mix(in srgb,var(--g) 50%,var(--bg))}.gz-y{stroke:color-mix(in srgb,var(--y) 55%,var(--bg))}.gz-r{stroke:color-mix(in srgb,var(--r) 55%,var(--bg))}
.gtick{stroke:var(--ink)}.gghost{stroke:var(--mut)}.gneed{stroke:var(--ink)}.ghub{fill:var(--ink)}.ghub2{fill:var(--bg)}
.ds{display:flex;align-items:center;gap:8px}.ds b{font-family:'Inter Tight',Inter,sans-serif;font-weight:800;font-size:30px;line-height:1}
.ds .pill{font-size:13px;padding:4px 8px}
.dt{font-size:12px;font-weight:600}.dnear{font-size:12px;color:var(--mut);line-height:1.35}
.dtag{align-self:flex-start;font-size:11.5px;font-weight:600;color:var(--y);background:var(--ybg);border-radius:6px;padding:3px 6px}
.dins{margin-top:8px}
.din{display:grid;grid-template-columns:minmax(0,1fr) 36px;gap:10px;align-items:center;padding:9px 0;border-top:1px solid var(--line)}
.din .nm{font-size:14px;font-weight:600;line-height:1.3}.din .nm span{font-weight:500;color:var(--mut);white-space:nowrap}
.din small{display:block;font-size:12px;color:var(--mut);margin-top:4px;line-height:1.35}
.din>b{text-align:right;font-family:'Inter Tight',Inter,sans-serif;font-weight:800;font-size:19px}
.rbar{position:relative;height:8px;border-radius:4px;background:color-mix(in srgb,var(--mut) 18%,transparent);margin-top:6px}
.rbar i{display:block;height:8px;border-radius:4px;background:var(--c)}
.rbar u{position:absolute;left:70%;top:-3px;width:2px;height:14px;background:var(--ink)}
.flags{list-style:none;padding:0;margin:0}
.flags li{display:grid;grid-template-columns:14px minmax(0,1fr) auto;gap:10px;align-items:center;padding:9px 0;border-top:1px solid var(--line)}
.flags small{display:block;font-size:12px;color:var(--mut);line-height:1.35}.flags b{font-size:14.5px}
.flags .on b{color:var(--r)}.flags .on .rl{background:var(--r);border-color:var(--r)}
/* liquidity ball */
.ballc{background:var(--card);border-radius:14px;padding:10px 8px 8px;margin:0 0 12px}
.bsvg{width:100%;height:auto;display:block}
.bfill{fill:color-mix(in srgb,var(--mut) 12%,var(--bg));stroke:color-mix(in srgb,var(--mut) 35%,var(--bg))}
.bhl{fill:#fff;opacity:.6}.bt1{fill:var(--ink)}.bt2{fill:var(--mut)}
.c-leak{stroke:var(--r)}.c-feed{stroke:var(--g)}.c-shut{stroke:var(--n)}.c-nd{stroke:var(--line)}
.ncirc{fill:var(--bg)}.ntxt{fill:var(--ink)}
.chip{fill:var(--bg)}.nf-leak{fill:var(--r)}.nf-feed{fill:var(--g)}.nf-shut{fill:var(--n)}.nf-nd{fill:var(--line)}.nnum{fill:#fff}
.vt-leak{fill:var(--r)}.vt-feed{fill:var(--g)}.vt-shut,.vt-nd{fill:var(--mut)}.bdiv{stroke:var(--line);stroke-width:1}
.nlink{cursor:pointer;-webkit-tap-highlight-color:transparent}.hit{stroke:transparent;pointer-events:stroke}.nlink:hover .chip,.nlink:focus .chip{stroke-width:2.8}
.btap{margin:4px 6px 0;font-size:12px;color:var(--mut);text-align:center}
.bleg{display:flex;justify-content:center;flex-wrap:wrap;gap:4px 14px;font-size:12px;color:var(--mut);margin-top:4px}
.bleg span{display:flex;align-items:center;gap:5px}.bleg i{width:14px;height:4px;border-radius:2px;background:var(--c)}
.flow{display:grid;grid-template-columns:120px minmax(0,1fr) 70px;gap:8px;align-items:center;font-size:13px;margin:6px 0}
.ftrack{position:relative;height:10px;background:color-mix(in srgb,var(--mut) 18%,transparent);border-radius:5px}
.ftrack i{position:absolute;top:0;height:10px;border-radius:5px;background:var(--c)}
.ftrack u{position:absolute;left:50%;top:-3px;width:2px;height:16px;background:var(--ink)}
.flow b{text-align:right;color:var(--c);font-variant-numeric:tabular-nums}
.lread{margin:6px 0 8px;padding:8px 11px;border-radius:10px;background:var(--cb);font-size:14px;line-height:1.4}.lread b{color:var(--c)}
.flow.ftot{border-top:1px solid var(--line);padding-top:8px;margin-top:8px;font-weight:700;font-size:14px}.flow.ftot .ftrack{height:14px}.flow.ftot .ftrack i{height:14px}
.flow.ftot b{font-size:16px}.ftw{margin:0 0 4px 128px;font-size:12px;font-weight:700;color:var(--c)}
.ladder{display:flex;flex-wrap:wrap;gap:6px;margin:6px 0}
.ladder span{font-size:12.5px;font-weight:600;border-radius:999px;padding:5px 10px;border:1px solid var(--line);color:var(--mut)}
.ladder span.on{background:var(--cb);color:var(--c);border:2px solid var(--c);font-weight:700}
.stl{background:var(--karb);border-radius:14px;padding:12px 14px;margin:12px 0;display:flex;flex-direction:column;gap:8px}
.stl .sh{display:flex;justify-content:space-between;align-items:center;gap:8px}.stl .sh b{font-family:'Inter Tight',Inter,sans-serif;font-size:17px;color:var(--kar)}
.stl .onp{font-weight:800;font-size:13px;color:var(--bg);background:var(--kar);border-radius:8px;padding:4px 9px}
.stl .offp{font-weight:800;font-size:13px;color:var(--kar);border:1.5px solid var(--kar);border-radius:8px;padding:3px 8px}
.stl p{margin:0;font-size:14px;line-height:1.45}.stl small{font-size:12px;color:color-mix(in srgb,var(--kar) 70%,var(--ink));line-height:1.4}
.stl .scan{border-top:1px solid color-mix(in srgb,var(--kar) 30%,transparent);padding-top:8px;display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:start}
.stl .scan small{display:block;margin-top:2px}
.noz{list-style:none;padding:0;margin:0}
.noz li{display:grid;grid-template-columns:24px minmax(0,1fr) auto;gap:10px;align-items:start;padding:9px 0;border-top:1px solid var(--line)}
.noz .nn{width:24px;height:24px;border-radius:50%;border:2px solid var(--c);display:flex;align-items:center;justify-content:center;font-size:11.5px;font-weight:700}
.noz b{font-size:14.5px;line-height:1.3}.noz small{display:block;font-size:12px;color:var(--mut);line-height:1.35;margin-top:2px}
.noz .nv{text-align:right}.noz .nv b{display:block;font-size:14px;color:var(--c);white-space:nowrap;font-variant-numeric:tabular-nums}
.noz .nv span{font-size:11.5px;color:var(--mut)}
.noz li{scroll-margin-top:14px}.noz li:target{animation:nozflash 2.6s ease-out}#netflow{scroll-margin-top:14px}
@keyframes nozflash{0%,45%{background:var(--cb);box-shadow:-8px 0 0 var(--cb),8px 0 0 var(--cb)}100%{background:transparent;box-shadow:none}}
.stag{font-size:10.5px;font-weight:700;letter-spacing:.04em;color:var(--kar);background:var(--karb);border-radius:5px;padding:1px 5px;margin-left:6px;vertical-align:2px}
/* regime */
.quad{background:var(--card);border-radius:14px;padding:10px;margin:0 0 10px}
.qsvg{width:100%;max-width:420px;height:auto;display:block;margin:0 auto}
.qbg{fill:color-mix(in srgb,var(--mut) 7%,var(--bg))}.qon{fill:var(--cb)}.qax{stroke:var(--mut);stroke-width:1;opacity:.6}
.qlab{font-size:12px;font-weight:700;fill:var(--mut)}.qlab.on{fill:var(--c)}.qsm{font-size:10px;fill:var(--mut)}
.qtrail{fill:none;stroke:var(--ink);stroke-width:1.5;opacity:.45}.qdot{fill:var(--ink);opacity:.4}.qnow{fill:var(--ink)}
.vote{width:100%;border-collapse:collapse;font-size:14px;margin:4px 0 6px}
.vote td,.vote th{padding:7px 4px;border-top:1px solid var(--line);text-align:left}
.vote thead th{font-size:12px;color:var(--mut);font-weight:600;border-top:0}
.vote td:last-child,.vote th:last-child{text-align:center;width:44px}
.vote .pill{font-size:12px;padding:3px 7px}.vote .y{color:var(--g);font-weight:800}.vote .n{color:var(--r);font-weight:800}.vote .z{color:var(--mut)}
.kiss{background:var(--card);border-radius:14px;padding:12px 14px;margin:12px 0}
.kbar{display:flex;height:26px;border-radius:7px;overflow:hidden;margin:8px 0 4px;background:color-mix(in srgb,var(--mut) 15%,transparent)}
.kbar i{display:flex;align-items:center;justify-content:center;font-style:normal;font-size:11.5px;font-weight:700;color:#fff;white-space:nowrap;overflow:hidden}
.k-st{background:#1d5fa8}.k-gd{background:#b58a00}.k-bd{background:#4b6b8a}.k-bt{background:#d97706}.k-cs{background:#6b7280}
.kleg{display:flex;flex-wrap:wrap;gap:4px 12px;font-size:12px;color:var(--mut)}.kleg span{display:flex;align-items:center;gap:5px}.kleg i{width:10px;height:10px;border-radius:3px}
.krow{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:center;padding:8px 0;border-top:1px solid var(--line);font-size:14px}
.krow small{display:block;font-size:12px;color:var(--mut)}.krow b{font-family:'Inter Tight',Inter,sans-serif;font-size:18px}
.pf{width:100%;border-collapse:collapse;font-size:14px;margin:6px 0}
.pf td,.pf th{padding:7px 4px;border-top:1px solid var(--line);text-align:right;font-variant-numeric:tabular-nums}
.pf th:first-child,.pf td:first-child{text-align:left}.pf thead th{font-size:12px;color:var(--mut);font-weight:600;border-top:0}
.pfc td small{display:block;color:var(--mut);font-size:12px;font-weight:400}.pfc tr.pfg td{font-size:12px;font-weight:700;color:var(--mut);text-transform:uppercase;letter-spacing:.04em;padding-top:12px}
.pf .Trim{color:var(--r);font-weight:700}.pf .Add{color:var(--g);font-weight:700}.pf .OK{color:var(--mut)}
/* positioning, calendar, track record, health */
.posr{display:grid;grid-template-columns:minmax(0,1fr) 64px auto;gap:10px;align-items:center;padding:10px 0;border-top:1px solid var(--line)}
.posr small{display:block;font-size:12px;color:var(--mut);line-height:1.35}.posr .pill{font-size:12.5px;white-space:normal;text-align:center;max-width:104px}
.cal{list-style:none;padding:0;margin:0}
.cal li.day{font-family:'Inter Tight',Inter,sans-serif;font-weight:700;font-size:14px;color:var(--mut);padding:12px 0 2px;border:0}
.cal li.ev{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:start;padding:8px 0;border-top:1px solid var(--line);font-size:14.5px;line-height:1.35}
.cal small{display:block;font-size:12px;color:var(--mut)}.cal .pill{font-size:12px;padding:3px 7px}
.trk{list-style:none;padding:0;margin:0}
.trk li{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:start;padding:10px 0;border-top:1px solid var(--line)}
.trk b{font-size:14.5px}.trk small{display:block;font-size:12.5px;color:var(--mut);line-height:1.4;margin-top:2px}.trk .pill{font-size:12.5px}
.hl{list-style:none;padding:0;margin:0}
.hl li{display:grid;grid-template-columns:14px minmax(0,1fr);gap:8px;align-items:start;padding:8px 0;border-top:1px solid var(--line);font-size:14px}
.hl i{width:10px;height:10px;border-radius:50%;background:var(--c);margin-top:5px}.hl small{display:block;color:var(--mut);font-size:12.5px;line-height:1.35}
.t3{font-weight:700}.t3.green{color:var(--g)}.t3.yellow{color:var(--y)}.t3.red{color:var(--r)}.t3.grey{color:var(--mut)}
@media (prefers-color-scheme:dark){.bhl{opacity:.07}}
@media (min-width:640px){.dials{grid-template-columns:repeat(3,minmax(0,1fr))}.cock{grid-template-columns:repeat(4,minmax(0,1fr))}}
"""

def gauge_svg(s, s0, name):
    cx, cy, R_ = 80, 84, 62
    def pt(v, r):
        th = math.pi * (1 - v / 100); return cx + r * math.cos(th), cy - r * math.sin(th)
    def arc(a, b):
        (x0, y0), (x1, y1) = pt(a, R_), pt(b, R_)
        return f"M{x0:.1f} {y0:.1f}A{R_} {R_} 0 0 1 {x1:.1f} {y1:.1f}"
    bands = "".join(f'<path d="{arc(a, b)}" class="{c}" stroke-width="12" fill="none"/>'
                    for a, b, c in [(0, 39.4, "gz-g"), (40.6, 69.4, "gz-y"), (70.6, 100, "gz-r")])
    t0, t1 = pt(70, R_ - 9), pt(70, R_ + 9)
    ghost = ""
    if num(s0):
        g = pt(max(0, min(100, s0)), R_ - 16)
        ghost = f'<line x1="{cx}" y1="{cy}" x2="{g[0]:.1f}" y2="{g[1]:.1f}" class="gghost" stroke-width="2" stroke-dasharray="3 3"/>'
    nd = ""
    if num(s):
        n_ = pt(max(0, min(100, s)), R_ - 10)
        nd = f'<line x1="{cx}" y1="{cy}" x2="{n_[0]:.1f}" y2="{n_[1]:.1f}" class="gneed" stroke-width="3.5" stroke-linecap="round"/>'
    lab = f"{name} pressure {s:.0f} of 100" if num(s) else f"{name}: no data"
    if num(s0): lab += f", was {s0:.0f} four weeks ago"
    return (f'<svg viewBox="0 0 160 92" class="gsvg" role="img" aria-label="{E(lab)}">{bands}'
            f'<line x1="{t0[0]:.1f}" y1="{t0[1]:.1f}" x2="{t1[0]:.1f}" y2="{t1[1]:.1f}" class="gtick" stroke-width="2.5"/>{ghost}{nd}'
            f'<circle cx="{cx}" cy="{cy}" r="6" class="ghub"/><circle cx="{cx}" cy="{cy}" r="2.4" class="ghub2"/></svg>')

def html_cockpit(d):
    tiles = []
    g, mv = d.get("grid"), d.get("mvote")
    if mv:
        conf = g and g["regime"] == mv["regime"]
        tiles.append(("#regime", REGIME_TONE[mv["regime"]], "Market regime", mv["regime"], "Confirmed by the data" if conf else (f"Data says {g['regime']}" if g else "Markets only")))
    tr = d.get("trig")
    if tr:
        top = next((x for x in tr["dials"] if num(x["s"])), None)
        tiles.append(("#triggers", tr["tone"], "Crisis triggers", tr["status"], f"{tr['nred']} firing, {tr['nconv']} above 55" + (f". Top: {top['name']} {top['s']:.0f}" if top else "")))
    b = d.get("ball")
    if b:
        tiles.append(("#liq", BALL_TONE.get(b["state"], "grey"), "Liquidity ball", b["state"], f"Stealth support {'ON' if b['stealth_on'] else 'off'}"))
    kz = d.get("kiss")
    if kz:
        tiles.append(("#sizing", "yellow" if kz["cash"] >= 40 else "green" if kz["cash"] <= 10 else "grey", "KISS-style mix",
                      f"{kz['stocks']:.0f} / {kz['dfn']:.0f} / {kz['btc']:.0f} / {kz['cash']:.0f}", f"Stocks / {kz['def_name'].lower()} / bitcoin / cash"))
    t_ = "".join(f'<a href="{h}" class="s-{tone}"><small>{E(k)}</small><b>{E(v)}</b><span>{E(sub)}</span></a>' for h, tone, k, v, sub in tiles)
    warn = ""
    hr = d.get("health")
    if hr and hr["core_bad"]:
        warn = f'<p class="warnbar">Data problem: {E(", ".join(hr["core_bad"][:4]))} {"isn&#39;t" if len(hr["core_bad"]) == 1 else "aren&#39;t"} updating. Some lights may be wrong. <a href="#health">Details</a></p>'
    flags = [f for f in (tr or {}).get("flags", [])]
    if flags:
        warn += f'<p class="warnbar">Manual trigger on: {E(", ".join(k.title() for k, _ in flags))}. <a href="#triggers">See trigger watch</a></p>'
    return f'<div class="wrap">{warn}</div>' if warn else ""

def html_triggers(d):
    tr = d.get("trig")
    if not tr: return ""
    cards = []
    for x in tr["dials"]:
        tone, word = dial_zone(x["s"])
        dlt = (x["s"] - x["s0"]) if num(x["s"], x["s0"]) else None
        if not num(dlt): trend = '<span class="dt" style="color:var(--mut)">No 4-week reading</span>'
        elif abs(dlt) < 1: trend = '<span class="dt" style="color:var(--mut)">&#9644; flat vs 4 wks</span>'
        else: trend = f'<span class="dt" style="color:var(--{"r" if dlt > 0 else "g"})">{"&#9650;" if dlt > 0 else "&#9660;"} {dlt:+.0f} in 4 wks</span>'
        ins = []
        for r in x["rows"]:
            st, sw = dial_zone(r["s"])
            w = max(2, r["s"]) if num(r["s"]) else 0
            note = r["note"] + (" " if r["note"] else "") + f'Red line {fmt_red(r["red"], r["unit"])}. Source: {r["src"]}.'
            ins.append(f'''<div class="din s-{st}"><div><div class="nm">{E(r["name"])} <span>{E(fmt_in(r["v"], r["unit"]))}</span></div>
<div class="rbar"><i style="width:{w:.0f}%"></i><u></u></div><small>{E(note)}</small></div><b>{f'{r["s"]:.0f}' if num(r["s"]) else "&ndash;"}</b></div>''')
        tag = f'<span class="dtag">{E(x["tag"])}</span>' if x["tag"] else ""
        cards.append(f'''<details class="dial" id="dial-{x["key"]}"><summary><span class="dn">{E(x["name"])}</span>{gauge_svg(x["s"], x["s0"], x["name"])}
<span class="ds"><b>{f'{x["s"]:.0f}' if num(x["s"]) else "&ndash;"}</b><span class="pill s-{tone}">{word}</span></span>{trend}
<span class="dnear">{E(x["near"])}</span>{tag}</summary><div class="dins">{f'<p class="dread">{E(x["read"])}</p>' if x.get("read") else ""}{"".join(ins)}</div></details>''')
    nconv0 = tr["nconv0"]
    chg = (f'<span class="arr worse">&#9650; {nconv0} above 55 a month ago</span>' if tr["nconv"] > nconv0 else
           f'<span class="arr better">&#9660; {nconv0} above 55 a month ago</span>' if tr["nconv"] < nconv0 else
           '<span class="arr flat">same as a month ago</span>')
    conv_names = [x["name"].lower() for x in tr["dials"] if num(x["s"]) and x["s"] >= 55]
    why = f" {', '.join(conv_names[:-1]) + ' and ' + conv_names[-1] if len(conv_names) > 1 else conv_names[0]} {'are' if len(conv_names) > 1 else 'is'} above 55." if conv_names else ""
    flags = tr["flags"]
    fl = "".join(f'<li class="on"><span class="rl"></span><div><b>{E(k.title())}</b><small>{E(n) or "Set in triggers.txt"}</small></div><span class="yn" style="color:var(--r)">ON</span></li>' for k, n in flags)
    known = {k for k, _ in flags}
    for k, label in [("CYBER", "Cyber attack or major outage"), ("TAIWAN", "Taiwan blockade"),
                     ("RESET", "Reset headline: century bonds, gold revaluation, swap lines with conditions")]:
        if k not in known:
            fl += f'<li><span class="rl"></span><div><b>{label}</b><small>Turn on by adding a line to triggers.txt, e.g. {k}: what happened</small></div><span class="yn">Off</span></li>'
    edit = f' <a href="https://github.com/{REPO}/edit/main/triggers.txt">Edit triggers.txt</a>' if REPO else ""
    return f'''<section id="triggers"><h2>Trigger watch</h2>
<div class="verdict s-{tr["tone"]}"><b>{tr["nred"]} of {len(tr["dials"])} firing &middot; {tr["status"]}.</b>{E(why)} {chg}</div>
<p class="lede">How close each known crisis trigger is to firing. Each input reads 0 when calm, 70 at its red line and 100 at a crisis extreme; the needle blends the worst input with the average, so one screaming input can&#39;t hide. The dashed needle is where it sat 4 weeks ago. Converging = 3+ dials above 55. Crisis conditions = 2+ in the red. Tap a dial for its inputs.</p>
<div class="dials">{"".join(cards)}</div>
<h3>No market dial for these</h3><ul class="flags">{fl}</ul><p class="muted fine">Manual switches.{edit}</p></section>'''

def net_flows(b):
    """13-week flows by group and in total, $B: US money (1-6), bond buyers (7-9), foreign central banks (10)."""
    def grp(keys):
        v = [z["flow"] for z in b["noz"] if z["key"] in keys and num(z.get("flow"))]
        return sum(v) if v else None
    us_n, ab_n, fx_n = (grp(("runoff", "tga", "rrp", "bills", "emer", "swaps")), grp(("tbills", "banks", "stable")), grp(("foreign",)))
    tot = sum(v for v in (us_n, ab_n, fx_n) if num(v)) if any(num(v) for v in (us_n, ab_n, fx_n)) else None
    return us_n, ab_n, fx_n, tot

def money_txt(v):
    """Plain text like +$12B, −$348B, −$1.2T (real minus sign)."""
    if not num(v): return "n/a"
    if abs(v) < 0.5: return "$0B"
    sg = "+" if v > 0 else "−"
    return f"{sg}${abs(v)/1000:.1f}T" if abs(v) >= 1000 else f"{sg}${abs(v):,.0f}B"

def ball_svg(b):
    noz = b["noz"]
    cx, cy, rx, ry = 0.0, 0.0, 90, 78
    sq = 1.0 if b["state"] in ("Holding", "Reinflating") else 0.93
    FS, CW = 12, 7.1            # chip font size and rough width per character
    parts, boxes = [], []
    for i, z in enumerate(noz):
        a = math.radians(-90 + i * 360 / len(noz))
        ex, ey = cx + rx * math.cos(a), cy + ry * sq * math.sin(a)
        nx, ny = math.cos(a) / rx, math.sin(a) / (ry * sq); L = math.hypot(nx, ny); nx, ny = nx / L, ny / L
        px, py = -ny, nx
        P_ = lambda dd: (ex + nx * dd, ey + ny * dd)
        st = z["st"] or "nd"
        cls = f"c-{st}"
        mag = abs(z["flow"]) if num(z.get("flow")) else z.get("mag", 0)
        w = 2.5 + min(3.5, (mag or 0) / 100)
        g = []
        s0, s1 = P_(-2), P_(16)
        g.append(f'<line x1="{s0[0]:.1f}" y1="{s0[1]:.1f}" x2="{s1[0]:.1f}" y2="{s1[1]:.1f}" class="{cls}" stroke-width="11"/>')
        if st in ("shut", "nd"):
            q = P_(18); a0 = (q[0] + px * 8, q[1] + py * 8); a1 = (q[0] - px * 8, q[1] - py * 8)
            g.append(f'<line x1="{a0[0]:.1f}" y1="{a0[1]:.1f}" x2="{a1[0]:.1f}" y2="{a1[1]:.1f}" class="{cls}" stroke-width="3.5" stroke-linecap="round"/>')
        else:
            if st == "leak": t_, b_, tip, back = P_(22), P_(40), P_(44), P_(36)
            else: t_, b_, tip, back = P_(44), P_(24), P_(20), P_(28)
            h1 = (back[0] + px * 6, back[1] + py * 6); h2 = (back[0] - px * 6, back[1] - py * 6)
            g.append(f'<line x1="{t_[0]:.1f}" y1="{t_[1]:.1f}" x2="{b_[0]:.1f}" y2="{b_[1]:.1f}" class="{cls}" stroke-width="{w:.1f}" stroke-linecap="round"/>'
                     f'<polyline points="{h1[0]:.1f},{h1[1]:.1f} {tip[0]:.1f},{tip[1]:.1f} {h2[0]:.1f},{h2[1]:.1f}" fill="none" class="{cls}" stroke-width="{max(2.5, w - 0.5):.1f}" stroke-linecap="round" stroke-linejoin="round"/>')
        # chip: nozzle number + how much air is moving through it
        lab = z["val"].replace(" in 3 mo", "").replace("-", "−") if z["key"] == "usd" else money_txt(z.get("flow"))
        cw, chh = 25 + len(lab) * CW + 8, 23
        ext = abs(nx) * cw / 2 + abs(ny) * chh / 2
        q = P_((30 if st in ("shut", "nd") else 48) + ext)   # shut valves are short, so their chips sit closer
        x0, y0 = q[0] - cw / 2, q[1] - chh / 2
        boxes.append((x0, y0, x0 + cw, y0 + chh))
        g.insert(0, f'<line x1="{s0[0]:.1f}" y1="{s0[1]:.1f}" x2="{q[0]:.1f}" y2="{q[1]:.1f}" class="hit" stroke-width="30"/>')   # fat invisible tap target
        g.append(f'<rect x="{x0:.1f}" y="{y0:.1f}" width="{cw:.1f}" height="{chh}" rx="11.5" class="chip {cls}" stroke-width="1.6"/>'
                 f'<circle cx="{x0 + 11.5:.1f}" cy="{q[1]:.1f}" r="8.5" class="nf-{st}"/>'
                 f'<text x="{x0 + 11.5:.1f}" y="{q[1] + 3.8:.1f}" text-anchor="middle" font-size="10.5" font-weight="800" class="nnum">{z["n"]}</text>'
                 f'<text x="{x0 + 25:.1f}" y="{q[1] + 4.2:.1f}" font-size="{FS}" font-weight="700" class="vt-{st}">{E(lab)}</text>')
        word = {"leak": "draining", "feed": "adding", "shut": "shut", "nd": "no data"}[st]
        parts.append(f'<a href="#noz-{z["n"]}" class="nlink" aria-label="Nozzle {z["n"]}, {E(z["name"])}: {E(lab)}, {word}. Tap for detail.">{"".join(g)}</a>')
    lvl = f'${b["level"]:.1f}T' if num(b["level"]) else "n/a"
    m13 = f'{b["m13"]*100:+.1f}% in 13 wks'.replace("-", "&#8722;") if num(b["m13"]) else ""
    tone = "var(--r)" if num(b["m13"]) and b["m13"] < 0 else "var(--g)"
    _, _, _, tot = net_flows(b)
    ttone = "var(--mut)" if not num(tot) else "var(--r)" if tot <= -25 else "var(--g)" if tot >= 25 else "var(--y)"
    net = (f'<a href="#netflow" class="nlink" aria-label="Net flow, all nozzles: {E(money_txt(tot))} over 13 weeks. Tap for detail.">'
           f'<line x1="{cx-46}" x2="{cx+46}" y1="{cy+29}" y2="{cy+29}" class="bdiv"/>'
           f'<text x="{cx}" y="{cy + 43}" text-anchor="middle" font-size="10.5" class="bt2">net flow, all nozzles</text>'
           f'<text x="{cx}" y="{cy + 59}" text-anchor="middle" font-size="15" font-weight="800" style="fill:{ttone}">{E(money_txt(tot))}</text></a>') if num(tot) else ""
    c = b["cnt"]
    aria = f'Liquidity ball, {b["state"]}: {c["leak"]} nozzles leaking, {c["feed"]} adding, {c["shut"]} shut' + (f', net flow {money_txt(tot)}' if num(tot) else "")
    mx0 = min(x[0] for x in boxes + [(-rx, -ry, rx, ry)]) - 4; my0 = min(x[1] for x in boxes + [(-rx, -ry, rx, ry)]) - 4
    mx1 = max(x[2] for x in boxes + [(-rx, -ry, rx, ry)]) + 4; my1 = max(x[3] for x in boxes + [(-rx, -ry, rx, ry)]) + 4
    return (f'<svg viewBox="{mx0:.0f} {my0:.0f} {mx1 - mx0:.0f} {my1 - my0:.0f}" class="bsvg" role="img" aria-label="{E(aria)}">'
            f'<ellipse cx="{cx}" cy="{cy}" rx="{rx}" ry="{ry * sq:.1f}" class="bfill" stroke-width="2"/>'
            f'<ellipse cx="{cx - 38}" cy="{cy - 44}" rx="22" ry="11" class="bhl" transform="rotate(-28 {cx - 38} {cy - 44})"/>'
            + "".join(parts) +
            f'<text x="{cx}" y="{cy - 17}" text-anchor="middle" font-size="28" font-weight="800" class="bt1" style="font-family:\'Inter Tight\',Inter,sans-serif">{lvl}</text>'
            f'<text x="{cx}" y="{cy + 0}" text-anchor="middle" font-size="11" class="bt2">{"global" if b["global_"] else "US"} liquidity</text>'
            f'<text x="{cx}" y="{cy + 17}" text-anchor="middle" font-size="12" font-weight="700" style="fill:{tone}">{m13}</text>{net}</svg>')

def ball_move(b):
    if b["state"] not in BALL_LADDER or b["state0"] not in BALL_LADDER: return "flat"
    i, j = BALL_LADDER.index(b["state"]), BALL_LADDER.index(b["state0"])
    return "worse" if i < j else "better" if i > j else "flat"

def html_ball(d):
    b = d.get("ball")
    if not b: return ""
    c = b["cnt"]
    verdict_extra = ""
    if num(b["us_m13"]) and num(b["m13"]):
        if b["us_m13"] > 0.005 and b["m13"] < -0.005: verdict_extra = " The US side is holding up; the strong dollar is draining everyone else."
        elif b["us_m13"] < -0.005 and b["m13"] > 0.005: verdict_extra = " The rest of the world is adding while the US drains."
    S_ = BALL_TONE.get(b["state"], "grey")
    def flow(label, v, tone):
        if not num(v): return ""
        frac = min(1.0, abs(v) / 600)
        pos = "left:50%" if v >= 0 else "right:50%"
        return f'<div class="flow s-{tone}"><span>{label}</span><div class="ftrack"><i style="{pos};width:{frac*50:.1f}%"></i><u></u></div><b>{"+" if v > 0 else "&#8722;" if v < 0 else ""}${abs(v):,.0f}B</b></div>'
    us_n, ab_n, fx_n, tot = net_flows(b)
    missing = [str(z["n"]) for z in b["noz"] if z["n"] <= 10 and not num(z.get("flow"))]
    sgn = lambda v: "green" if v >= 0 else "red"
    flows = (flow("US money, 1&#8211;6", us_n, sgn(us_n or 0)) + flow("Foreign central banks, 10", fx_n, sgn(fx_n or 0))
             + flow("Bond buyers, 7&#8211;9", ab_n, sgn(ab_n or 0)))
    if num(tot):
        tt = "red" if tot <= -25 else "green" if tot >= 25 else "yellow"
        word = "net outflow: tightening" if tot <= -25 else "net inflow: easing" if tot >= 25 else "roughly balanced"
        flows += f'<div class="flow ftot s-{tt}"><span>Net flow, all nozzles</span><div class="ftrack"><i style="{"left:50%" if tot >= 0 else "right:50%"};width:{min(1.0, abs(tot) / 600)*50:.1f}%"></i><u></u></div><b>{"+" if tot > 0 else "&#8722;" if tot < 0 else ""}${abs(tot):,.0f}B</b></div><p class="ftw s-{tt}">{word}</p>'
    net = ("The ball itself is money only (nozzles 1&#8211;6 and 10)" + (f': <b style="color:var(--{"g" if b["g_d"] >= 0 else "r"})">{"+" if b["g_d"] >= 0 else "&#8722;"}${abs(b["g_d"]):,.0f}B</b>' if num(b["g_d"]) else "")
           + ". Bond buyers 7&#8211;9 don&#39;t create money, but they ease the strain by soaking up Treasury supply, so the total counts them. "
           + "Nozzle 11 (the dollar) is a percent, not dollars, so it sits outside." + (f" No data for nozzle {', '.join(missing)}." if missing else ""))
    ladder = "".join(f'<span class="{"on s-" + BALL_TONE[s] if s == b["state"] else ""}">{s}</span>' for s in BALL_LADDER)
    hits = b["stealth_hits"]
    if b["official_easing"]:
        st_p = '<p>The Fed is cutting rates, so easing is out in the open rather than hidden. The detector only looks for quiet support while policy is officially tight.</p>'
    elif b["stealth_on"]:
        st_p = f'<p>{len(hits)} quiet nozzle{"s" if len(hits) != 1 else ""} ({E(", ".join(hits))}) {"are" if len(hits) != 1 else "is"} adding about <b>${b["stealth_total"]:,.0f}B</b> over 13 weeks while the Fed is not officially easing.</p>'
    else:
        st_p = '<p>No quiet support big enough to matter right now. Every stealth nozzle is shut or small.</p>'
    fa, ff = d.get("facility") or (False, [])
    if not fa: scan = ('<span class="pill s-grey">n/a</span>', "Scan unavailable this hour (a balance-sheet series didn't load).")
    elif ff: scan = ('<span class="pill s-red">Flag</span>', "; ".join(f'{x[0].strftime("%b %-d")}: {x[1]}' for x in ff[-2:]) + ".")
    else: scan = ('<span class="pill s-green">Clear</span>', "Nothing unusual on the Fed's weekly balance sheet in the last 4 weeks.")
    rows = []
    for grp, title in [("o", "Official: Fed and Treasury"), ("s", "Stealth nozzles"), ("g", "Global")]:
        items = "".join(f'''<li id="noz-{z["n"]}" class="s-{"red" if z["st"] == "leak" else "green" if z["st"] == "feed" else "grey"}"><span class="nn">{z["n"]}</span>
<div><b>{E(z["name"])}{'<span class="stag">STEALTH</span>' if z["stealth"] else ""}</b><small>{E(z["desc"])}</small></div>
<div class="nv"><b>{z["val"]}</b><span>{ {"leak": "draining", "feed": "adding", "shut": "shut", None: "no data"}[z["st"]] }</span></div></li>''' for z in b["noz"] if z["group"] == grp)
        rows.append(f'<h3>{title}</h3><ul class="noz">{items}</ul>')
    return f'''<div class="verdict s-{S_}"><b>Liquidity ball: {E(b["state"])}.</b> {c["leak"]} nozzles leaking, {c["feed"]} adding, {c["shut"]} shut.{E(verdict_extra)} <span class="arr {ball_move(b)}">a month ago: {E(b["state0"].lower())}</span></div>
<p class="lede">Liquidity is a ball with nozzles. Each one is letting air out, letting air in, or shut. Stealth nozzles are the quiet ones nobody calls QE. When one or two close, the ball stops shrinking for a while; when they all close, it reinflates.</p>
<div class="ballc">{ball_svg(b)}<div class="bleg"><span class="s-red"><i></i>Air out</span><span class="s-green"><i></i>Air in</span><span class="s-grey"><i></i>Shut</span></div>
<p class="btap">Amounts are 13-week flows (the dollar is a % move). Tap a nozzle for its detail.</p></div>
<h3 id="netflow">Net airflow, last 13 weeks</h3>{flows}<p class="muted fine">{net}</p>
<h3>Where the ball is</h3><div class="ladder">{ladder}</div><p class="muted fine">{E(BALL_NEXT.get(b["state"], ""))}</p>
<div class="stl"><div class="sh"><b>Stealth liquidity detector</b><span class="{"onp" if b["stealth_on"] else "offp"}">{"ON" if b["stealth_on"] else "OFF"}</span></div>{st_p}
<small>Turns on when the Fed isn&#39;t cutting and a stealth nozzle adds $25B+ in 13 weeks ($100B+ for the bill shift), emergency lending tops $10B, the daily repo window tops $15B outside month-end (or averages $30B over 5 days), or swap lines pass $5B.</small>
<div class="scan"><div><b style="font-size:14px">New-facility scan</b><small>{E(scan[1])} Any new emergency program has to show up on this balance sheet, the way the 2023 bank rescue (BTFP) did.</small></div>{scan[0]}</div></div>
{"".join(rows)}<p class="muted fine">Flows are 13-week changes. Sources: Fed H.4.1 and H.8 via FRED, Treasury Fiscal Data, ECB and Bank of Japan via FRED, DefiLlama for stablecoins.</p>'''

def quad_svg(g):
    W = 300; m = 150; sc_ = 46
    clip = lambda v: max(-3.0, min(3.0, v))
    X = lambda i: m + clip(i) * sc_; Y = lambda gg: m - clip(gg) * sc_
    cur = g["regime"]
    qs = [("Goldilocks", 0, 0), ("Reflation", m, 0), ("Deflation", 0, m), ("Inflation", m, m)]
    rects = "".join(f'<rect x="{x}" y="{y}" width="{m}" height="{m}" class="{"qon s-" + REGIME_TONE[nm] if nm == cur else "qbg"}"/>' for nm, x, y in qs)
    labs = "".join(f'<text x="{x + (10 if x == 0 else m - 10)}" y="{y + (20 if y == 0 else m - 10)}" text-anchor="{"start" if x == 0 else "end"}" class="qlab{" on s-" + REGIME_TONE[nm] if nm == cur else ""}">{nm}</text>' for nm, x, y in qs)
    tr = list(reversed(g["trail"]))
    pts = " ".join(f"{X(i):.1f},{Y(gg):.1f}" for gg, i, _ in tr)
    dots = "".join(f'<circle cx="{X(i):.1f}" cy="{Y(gg):.1f}" r="3" class="qdot"/>' for gg, i, _ in tr[:-1])
    gg, i, _ = tr[-1]
    now = f'<circle cx="{X(i):.1f}" cy="{Y(gg):.1f}" r="7" class="qnow"/>'
    first = tr[0][2].strftime("%b %Y")
    return (f'<svg viewBox="0 0 {W} {W}" class="qsvg" role="img" aria-label="Growth and inflation regime: {cur}">{rects}'
            f'<line x1="{m}" y1="0" x2="{m}" y2="{W}" class="qax"/><line x1="0" y1="{m}" x2="{W}" y2="{m}" class="qax"/>{labs}'
            f'<polyline points="{pts}" class="qtrail"/>{dots}{now}'
            f'<text x="{m + 5}" y="12" class="qsm">growth up</text><text x="{m + 5}" y="{W - 5}" class="qsm">growth down</text>'
            f'<text x="{W - 4}" y="{m + 14}" text-anchor="end" class="qsm">inflation up</text><text x="4" y="{m + 14}" class="qsm">inflation down</text></svg>')

def html_regime(d):
    g, mv, kz, pf = d.get("grid"), d.get("mvote"), d.get("kiss"), d.get("pf")
    if not (g or mv): return ""
    conf = g and mv and g["regime"] == mv["regime"]
    reg = mv["regime"] if mv else g["regime"]
    head = (f'<b>{E(reg)}, confirmed.</b> The economic data and the markets agree.' if conf else
            f'<b>Markets say {E(mv["regime"])}; the data says {E(g["regime"])}.</b> Sizing follows the markets, which move first.' if (g and mv) else
            f'<b>{E(reg)}.</b>')
    quad = ""
    if g:
        parts = " &middot; ".join(f'{E(nm)} {yy:.1f}% ({c:+.1f} pts)' for nm, yy, c, _ in g["parts"])
        cy, cc, cd = g["cpi"]
        quad = f'''<div class="quad">{quad_svg(g)}</div>
<p class="muted fine">Big dot = now; the line traces the last 6 months (from {g["trail"][-1][2].strftime("%b %Y")}). Growth: 3-month change in the year-over-year rate of {parts}. Inflation: CPI {cy:.1f}% a year, {cc:+.2f} pts in 3 months (as of {cd.strftime("%b %Y")}). Each is scaled by its own history so the axes are comparable. Source: FRED.</p>'''
    vote = ""
    if mv:
        k = REGIMES.index(mv["regime"])
        trs = ""
        for nm, st, exp in mv["rows"]:
            e = exp[k]
            if st is None: fit = '<span class="z">&ndash;</span>'
            elif not e: fit = '<span class="z" title="No vote in this regime">&ndash;</span>'
            else:
                sg = {"Bullish": 1, "Neutral": 0, "Bearish": -1}[st]
                fit = '<span class="y">&#10003;</span>' if sg == e else '<span class="z">&middot;</span>' if sg == 0 else '<span class="n">&#10005;</span>'
            trs += f'<tr><td>{E(nm)}</td><td><span class="pill s-{TREND_TONE[st]}">{E(st or "n/a")}</span></td><td>{fit}</td></tr>'
        shares = " &middot; ".join(f"{r_} {s_*100:.0f}%" for r_, s_ in zip(REGIMES, mv["share"]))
        vote = f'''<h3>Market vote</h3><p class="lede">Twelve markets, each rated by its own volatility-adjusted trend. A check means it&#39;s trading the way {E(mv["regime"])} predicts. Fit by regime: {shares}.</p>
<table class="vote"><thead><tr><th>Market</th><th>Trend</th><th>Fits</th></tr></thead><tbody>{trs}</tbody></table>
<p class="muted fine">&#10003; fits &middot; &#10005; goes against it &middot; dot = neutral trend &middot; dash = no vote for this market in this regime.</p>'''
    sizing = ""
    if kz:
        segs = [("k-st", kz["stocks"], "Stocks"), ("k-gd" if kz["def_name"] == "Gold" else "k-bd", kz["dfn"], kz["def_name"]), ("k-bt", kz["btc"], "Bitcoin"), ("k-cs", kz["cash"], "Cash")]
        bar = "".join(f'<i class="{c}" style="width:{v:.1f}%">{v:.0f}%</i>' if v >= 6 else f'<i class="{c}" style="width:{v:.1f}%"></i>' for c, v, _ in segs if v > 0)
        leg = "".join(f'<span><i class="{c}"></i>{E(n)} {v:.0f}%</span>' for c, v, n in segs)
        def kr(name, etf, alloc, mx, trd, why):
            why = why + (" Trend data unavailable this hour, so held at half." if not trd else "")
            return f'<div class="krow"><div>{E(name)} <span class="t3 {TREND_TONE[trd]}">{E(trd or "n/a")}</span><small>{E(why)} Max {mx:.0f}%. ETF: {etf}</small></div><b>{alloc:.0f}%</b></div>'
        rows_ = kr("Stocks", "VT", kz["stocks"], kz["smax"], kz["tr_stock"],
                   f'{"Risk-on regime, so up to 60%." if kz["smax"] == 60 else "Risk-off regime, so capped at 30%."} Full size when trend is bullish, half when neutral, none when bearish.' + (" Cut to half by your RED crisis regime." if kz["brake"] else ""))
        rows_ += kr(kz["def_name"], "GLDM" if kz["def_name"] == "Gold" else "IEF or TLT", kz["dfn"], 30, kz["tr_def"],
                    "Gold protects against financial repression; in Deflation this slot moves to Treasuries." if kz["def_name"] == "Gold" else
                    "Why no gold right now: in Deflation (growth and inflation both slowing) this 30% slot moves from gold to Treasuries, "
                    "which usually do better when both fall. Gold comes back when the regime leaves Deflation, sized by its own trend "
                    f"(now {(kz.get('tr_gold') or 'n/a').lower()}).")
        rows_ += kr("Bitcoin", "FBTC or IBIT", kz["btc"], 10, kz["tr_btc"], "The highest-octane slot, sized by its own trend.")
        rows_ += f'<div class="krow"><div>Cash<small>Whatever isn&#39;t invested. ETF: USFR or a money market fund.</small></div><b>{kz["cash"]:.0f}%</b></div>'
        sizing = f'''<div class="kiss" id="sizing"><b style="font-family:'Inter Tight',Inter,sans-serif;font-size:17px">KISS-style sizing</b>
<div class="kbar">{bar}</div><div class="kleg">{leg}</div>{rows_}
<p class="muted fine">A free approximation of Darius Dale&#39;s 42 Macro KISS process (max 60% stocks, 30% gold, 10% bitcoin, sized by regime and trend). Their real signals are proprietary, so expect this to rhyme with theirs, not match. Move toward targets in thirds rather than all at once.</p></div>'''
    pfh = ""
    if pf:
        if pf.get("missing") or pf.get("empty"):
            link = f'<a href="https://github.com/{REPO}/{"new/main?filename=holdings.txt" if pf.get("missing") else "edit/main/holdings.txt"}">{"Create" if pf.get("missing") else "Edit"} holdings.txt</a>' if REPO else "Add a holdings.txt file to your repo"
            pfh = f'<h3>Your portfolio vs these targets</h3><p class="lede">{link} with one line per holding: ticker and weight, like <code>VT 40</code> or <code>GOLD-PHYSICAL 10 gold</code>. Use percentages, not dollar amounts: this page is public to anyone with the link.</p>'
        elif pf.get("lines"):
            trs = ""
            for x in pf["lines"]:
                act = x["act"] if x["act"] == "OK" else x["act"] + f' {abs(x["d"]):.0f} pts'
                trs += f'<tr><td>{x["b"].title()}</td><td>{x["mine"]:.0f}%</td><td>{x["tgt"]:.0f}%</td><td class="{x["act"]}">{act}</td></tr>'
            other = f' {pf["other"]:.0f}% is in holdings outside the KISS buckets.' if pf["other"] >= 0.5 else ""
            v = ("green", "In line: every bucket is within 5 points of target.") if not pf["off"] else ("yellow", f'{len(pf["off"])} bucket{"s" if len(pf["off"]) != 1 else ""} more than 5 points off target.')
            edit = f' <a href="https://github.com/{REPO}/edit/main/holdings.txt">Edit holdings.txt</a>' if REPO else ""
            pfh = f'''<h3>Your portfolio vs these targets</h3><div class="verdict s-{v[0]}">{v[1]}</div>
<table class="pf"><thead><tr><th>Bucket</th><th>Yours</th><th>Target</th><th>Action</th></tr></thead><tbody>{trs}</tbody></table>
<p class="muted fine">Silver counts with gold; altcoins count with bitcoin.{other}{edit}</p>'''
            cats = pf.get("cats") or []
            if len({x["c"] for x in cats} - set(BUCKETS)) > 0:
                crow, last_b = "", None
                for x in cats:
                    if x["b"] != last_b:
                        crow += f'<tr class="pfg"><td colspan="2">{E(x["b"].title())} &middot; {pf["mine"][x["b"]]:.0f}%</td></tr>'; last_b = x["b"]
                    tks = ", ".join(x["tickers"][:6]) + (f' +{len(x["tickers"]) - 6}' if len(x["tickers"]) > 6 else "")
                    crow += f'<tr><td>{E(x["label"])}<small>{E(tks)}</small></td><td>{x["pct"]:.1f}%</td></tr>'
                bonds = pf["mine"]["bonds"]
                note = (f' Of your bonds, {pf["safe"] / bonds * 100:.0f}% are Treasuries or TIPS. The rest is corporate, securitized and mixed bond funds,'
                        ' which carry credit risk and can fall with stocks in a credit crunch.') if bonds >= 1 else ""
                pfh += f'''<h3>What&#39;s inside each bucket</h3><table class="pf pfc"><tbody>{crow}</tbody></table>
<p class="muted fine">From the category tags in holdings.txt.{note}</p>'''
    return f'''<section id="regime"><h2>Regime and sizing</h2><div class="verdict s-{REGIME_TONE.get(reg, "grey")}">{head}</div>
<p class="lede">{E(REGIME_NOTE.get(reg, ""))} Darius Dale&#39;s four regimes come from whether growth and inflation are speeding up or slowing down. This tracks the data and checks it against what markets are actually doing.</p>
{quad}{vote}{sizing}{pfh}</section>'''

def html_positioning(d):
    pz = d.get("pos") or []
    if not pz: return ""
    rows = ""
    for p in pz:
        tone = "grey" if not p["flag"].startswith("Crowded") else ("red" if p["key"] in ("ust", "yen") and p["flag"] == "Crowded short" else "yellow")
        d4 = f', {p["d4"]:+.1f} pts in 4 wks' if num(p["d4"]) else ""
        rows += f'''<div class="posr"><div><b>{E(p["name"])}</b><small>{E(p["who"])} net {p["v"]:+.1f}% of open interest{d4}. {p["pctl"]:.0f}th percentile of 3 years. {E(POS_NOTE[p["key"]])}</small></div>
{spark(p["spark"], 64, 28, "g")}<span class="pill s-{tone}">{E(p["flag"])}</span></div>'''
    n_ = sum(1 for p in pz if p["flag"].startswith("Crowded"))
    return f'''<section id="positioning"><h2>Positioning</h2><div class="verdict s-{"yellow" if n_ else "green"}"><b>{n_} of {len(pz)} crowded.</b> {"Crowded trades unwind violently when the trigger comes." if n_ else "No extreme crowding in these four markets."}</div>
<p class="lede">How speculators are positioned in futures, from the CFTC&#39;s weekly Commitments of Traders report (data as of each Tuesday, released Friday). Crowded = top or bottom 10% of the last 3 years.</p>{rows}</section>'''

def html_calendar(d):
    ev = d.get("cal") or []
    if not ev:
        body = '<p class="muted">No scheduled risk events found in the next 14 days.</p>'
    else:
        body, cur = "", None
        for dd, lab, imp, touch in ev:
            if dd != cur:
                cur = dd
                rel = " (today)" if dd == TODAY else " (tomorrow)" if dd == TODAY + days(1) else ""
                body += f'<li class="day">{dd.strftime("%a %b %-d")}{rel}</li>'
            tone = "red" if imp == "High" else "yellow" if imp == "Medium" else "grey"
            body += f'<li class="ev"><div>{E(lab)}{f"<small>Moves: {E(touch)}</small>" if touch else ""}</div><span class="pill s-{tone}">{E(imp)}</span></li>'
        body = f'<ul class="cal">{body}</ul>'
    edit = f' <a href="https://github.com/{REPO}/edit/main/events.txt">Add your own in events.txt</a> (earnings dates, Treasury refunding, anything else).' if REPO else ""
    return f'''<section id="calendar"><h2>Next 14 days</h2><p class="lede">Scheduled events that can move the dials: Fed, ECB and Bank of Japan decisions, key data releases, long Treasury auctions and funding pressure dates.{edit}</p>{body}</section>'''

def html_track(d):
    tk = d.get("track")
    if not tk:
        return '<section id="track"><h2>Signal track record</h2><p class="muted">The S&amp;P 500 history didn&#39;t load this hour, so the track record is skipped.</p></section>'
    items = ""
    for r in tk["rows"]:
        w_ = "flagged" if "YELLOW" in r["name"] else "red"
        times = "once" if r["eps"] == 1 else f'{r["eps"]} separate times'
        bits = [f'Since {r["since"].strftime("%Y")}: {w_} {times}' if r["eps"] else f'Since {r["since"].strftime("%Y")}: never {w_}']
        if num(r["hr"]): bits.append(f'{r["hits"]} of {r["judged"]} ({r["hr"]*100:.0f}%) of those were followed by a 10%+ S&amp;P drop within 6 months')
        bits.append(f'Caught {r["caught"]} of {r["ndrops"]} big drops (15%+) before or right as they started' if r["ndrops"] else "No big drops in its data window")
        if num(r["fwd_red"], r["fwd_all"]) and r["eps"]: bits.append(f'S&amp;P 6 months after a {w_} week: {r["fwd_red"]*100:+.1f}% on average vs {r["fwd_all"]*100:+.1f}% for all weeks')
        if r["eps"]: bits.append(f'{w_.title()} about {r["wk_yr"]:.0f} weeks a year' if r["wk_yr"] >= 0.5 else f'{w_.title()} less than a week a year')
        items += f'''<li><div><b>{E(r["name"])}</b><small>{". ".join(bits)}.</small></div><span class="pill s-{r["tone"]}">{E(r["verdict"])}</span></li>'''
    drops = ", ".join(f'{pk.strftime("%b %Y")} ({dp*100:.0f}%)' for pk, tr_, dp in tk["drops"])
    return f'''<section id="track"><h2>Signal track record</h2>
<p class="lede">Each crisis light, replayed week by week since 2000 with today&#39;s exact rules. A light earns trust if most of its red episodes led to a real drop and it flagged most of the big ones. Two lights can&#39;t be judged fairly yet: Funding only has data from 2018 (SOFR), and Credit uses ICE junk-bond spreads, which FRED now limits to the last 3 years, so its replay only covers about the last 3 years.</p>
<ul class="trk">{items}</ul><p class="muted fine">Big S&amp;P drops since 2000, by the date of the peak: {drops}. Rules tuned with hindsight always look better than they will live, so treat these as a guide to which lights to weigh, not as odds. The new trigger dials will build their own record in history.json.</p></section>'''

def html_health(d):
    hr = d.get("health")
    if not hr: return ""
    probs = hr["probs"]
    verdict = f'<b>All {hr["n"]} feeds fresh.</b>' if not probs else f'<b>{len(probs)} of {hr["n"]} feeds need attention.</b>' + (" Core crisis inputs affected." if hr["core_bad"] else "")
    li = "".join(f'<li class="s-{p["sev"]}"><i></i><div><b>{E(p["name"])}</b> <span class="muted">({E(p["src"])})</span><small>{E(p["issue"])}</small></div></li>' for p in probs)
    by = {}
    for (src, _), h in HEALTH.items(): by.setdefault(src, [0, 0])[0 if h["ok"] else 1] += 1
    counts = " &middot; ".join(f"{E(s)} {a + b} ({b} failed)" if b else f"{E(s)} {a}" for s, (a, b) in sorted(by.items()))
    return f'''<section id="health"><h2>Data health</h2><div class="verdict s-{hr["tone"]}">{verdict}</div>
<p class="lede">Every source is checked each hour for failures and stale data, so the page never presents a broken feed as real. Red = an input to the crisis lights.</p>
{f'<ul class="hl">{li}</ul>' if li else ''}<p class="muted fine">Feeds by source: {counts}.</p></section>'''

# =========================================================================== build

NEW_IDS = ["WSHOBL", "WSHOSHO", "WLCFLL", "WORAL", "SWPT", "RPONTSYD", "RPONTTLD", "RPONMBSD", "SOFR99", "TASACBW027SBOG", "T5YIFR"]
LONG_IDS = ["BCNSDODNS", "CMDEBT", "CSUSHPINSA", "GDP", "NCBEILQ027S"]
FRED_IDS = sorted(({g[2] for g in GAUGES} | {"IORB", "FGRECPT", "DFF", "WALCL", "DGS2", "DEXJPUS", "IRLTLT01JPM156N",
    "WFRBST01134", "WFRBSB50215", "LNS14000036", "CES6054150001", "USINFO", "TEMPHELPS", "JTSQUR",
    "CUSR0000SAF11", "CUSR0000SAH1", "CUSR0000SEHF01", "CUSR0000SAS4", "AHETPI", "UMCSENT", "DRCRELEXFACBS", "BAMLH0A3HYC",
    "RIFSPPFAAD90NB", "DTB3", "IC4WSA", "JTSLDR", "IHLIDXUS", "TDSP", "WTREGEN", "RRPONTSYD", "WRESBAL", "ECBASSETSW", "DEXUSEU",
    "JPNASSETS", "THREEFYTP10", "USALOLITOAASTSAM", "NOCDFSA066MSFRBPHI", "NOCDINA066MNFRBNY", "PERMIT", "SUBLPDRCSN",
    "STDSAUTO", "NFCIRISK"} | {w[0] for w in WHITE_COLLAR} | {fid for _, fid in EU_YIELDS.values()} | {"DEXCHUS", "PRIREDCOUUS"}) - {g[2] for g in GAUGES if g[2].startswith("X:")} - set(LONG_IDS))

def build():
    FRED_CACHE.update(load_fred_cache())
    prev_hist = load_history()
    grow = [g_[0] for g_ in GROWTH_IDS]
    t_ = time.time()
    fjobs = [(i, 1200) for i in sorted(set(FRED_IDS) | set(NEW_IDS)) if i not in BT_IDS and i not in grow]
    fjobs += [(i, 9800) for i in BT_IDS] + [(i, 4600) for i in grow] + [(i, 26000) for i in LONG_IDS]   # since 2000, 12 yrs, long history
    got = pmap(lambda j: fred(j[0], days=j[1]), fjobs, workers=5)
    S = {j[0]: v for j, v in got.items()}
    print(f"FRED: {len(fjobs)} series in {time.time() - t_:.0f}s")
    t_ = time.time()
    P = pmap(prices, ["JPY=X", "SPY", "RSP", "^VIX", "^VIX3M", "^MOVE", "BIZD", "KRE", "GC=F", "SI=F", "BTC-USD", "GLD", "SLV", "GDX",
                                      "QQQ", "IWM", "TLT", "DBC", "HYG", "XLU", "XLE", "HG=F", "VT", "BZ=F", "OWL", "ARES", "APO", "BX",
                                      "BKLN", "NVDA", "SMH", "ORCL", "CRWV", "NBIS", "9984.T", "EUFN", "BNP.PA", "GLE.PA", "ACA.PA", "EURUSD=X", "CNY=X", "TTF=F"], workers=6)
    print(f"Yahoo: {len(P)} symbols in {time.time() - t_:.0f}s")
    ser = lambda sym: (P.get(sym) or {}).get("series") or []
    # derived series
    S["X:CP"] = join(S["RIFSPPFAAD90NB"], S["DTB3"], lambda a, b: (a - b) * 100)
    S["X:CCCHY"] = join(S["BAMLH0A3HYC"], S["BAMLH0A0HYM2"], lambda a, b: a / b)
    S["X:VIXT"] = join(ser("^VIX"), ser("^VIX3M"), lambda a, b: a / b)
    S["X:BREADTH"] = join(ser("RSP"), ser("SPY"), lambda a, b: a / b)
    S["X:EBP"], S["X:EBPPROB"] = ebp()
    cny = ser("CNY=X")
    S["X:CNY"] = cny if cny and (TODAY - cny[-1][0]).days <= 7 else S.get("DEXCHUS") or []
    eur = ser("EURUSD=X")
    S["X:EUR"] = eur if eur and (TODAY - eur[-1][0]).days <= 7 else S.get("DEXUSEU") or []
    S["X:CISS_EA"], S["X:CISS_FR"] = ecb_ciss("U2"), ecb_ciss("FR")
    S["X:SPR"] = eia_spr()
    im_ = ism()
    S["X:ISM"], S["X:ISMNO"], S["X:ISMSVC"] = im_.get("mfg", []), im_.get("mfg_no", []), im_.get("svc", [])
    S["X:TTF"] = ser("TTF=F")
    S["X:KRESPY"] = join(ser("KRE"), ser("SPY"), lambda a, b: a / b)
    S["X:PRICECUT"] = join(S.get("PRIREDCOUUS") or [], S.get("ACTLISCOUUS") or [], lambda a, b: a / b if b else None)
    eu = eu_spreads(S)
    S["X:FRDE"], S["X:ITDE"] = eu["fr"], eu["it"]
    hlog("Fed", "Excess bond premium", bool(S["X:EBP"]), last(S["X:EBP"])[0])
    spx = prices_long("^GSPC")
    dj = djc()
    hlog("DailyJobCuts", "Layoff list", bool(dj.get("ok")), None, note="" if dj.get("ok") else "page didn't parse")

    # ---- crisis core
    core, core_prev = [], []
    for key, name, fn, rule in LIGHTS:
        now = fn(S, P, TODAY); prev = fn(S, P, MONTH_AGO)
        core.append(dict(key=key, name=name, rule=rule, prev=prev["st"], **now)); core_prev.append(prev)
    for l in core:   # no fresh data: hold the last color we actually saw
        if l["st"] != N: continue
        seen = next(((h.get("lights") or {}).get(l["name"]) for h in reversed(prev_hist)
                     if (h.get("lights") or {}).get(l["name"]) in (R, Y, G)), None)
        l["held"] = seen or Y
        l["detail"] = (f"No fresh data. Counted as {seen} (its last reading) until data returns" if seen
                       else "No fresh data. Counted as YELLOW until data returns")
    calc = regime_from(core, S, TODAY); calc_prev = regime_from(core_prev, S, MONTH_AGO)
    shist = stress_history(S, P, core, calc)
    sell = selloff_read(S, P, core)
    override = ""
    if os.path.exists("regime_override.txt"):
        for line in open("regime_override.txt"):
            w = line.split("#")[0].strip().upper()
            if w in ("GREEN", "YELLOW", "RED"): override = w
    regime = override or calc
    reds = sum(1 for l in core if l["st"] == R); yels = sum(1 for l in core if l["st"] == Y)
    reds_prev = sum(1 for l in core_prev if l["st"] == R)

    # ---- prediction markets
    fedodds = kalshi_fed(); polys = poly_watch()
    hlog("Kalshi", "Fed meeting odds", bool(fedodds), None, note="" if fedodds else "no open Fed markets found")
    hlog("Polymarket", "Event odds", bool(polys), None, note="" if polys else "no matching markets found")

    # ---- recession watch
    rwatch = recession_watch(S, TODAY); rwatch_prev = recession_watch(S, MONTH_AGO)

    # ---- gauges
    gauges = []
    for cat, name, sid, fn, unit, direction, y, r, meaning in GAUGES:
        v, v0 = fn(S, TODAY), fn(S, MONTH_AGO)
        d = v - v0 if num(v, v0) else None
        asof = last(S[sid])[0]
        spark = [vv for dd, vv in S[sid] if asof and dd >= asof - days(365)]
        band = abs(r - y) if num(y, r) and r != y else None
        big = num(d) and band and abs(d) >= 0.1 * band          # moved at least a tenth of the yellow-to-red distance
        gauges.append(dict(cat=cat, name=name, v=v, unit=unit, st=level(v, direction, y, r), st0=level(v0, direction, y, r), d=d,
                           worse=(d > 0 if direction == "up" else d < 0) if num(d) else None,
                           mv=("worse" if (d > 0) == (direction == "up") else "better") if big else ("flat" if num(d) else None),
                           y=y, r=r, direction=direction, meaning=meaning, spark=spark, asof=asof, sid=sid))

    # bull re-steepening: curve up 0.5+ in 3 months while the 2-yr falls 0.5+
    cv, cv3, tw, tw3 = at(S["T10Y2Y"], TODAY), at(S["T10Y2Y"], TODAY - days(91)), at(S["DGS2"], TODAY), at(S["DGS2"], TODAY - days(91))
    if num(cv, cv3, tw, tw3):
        dc, d2 = cv - cv3, tw - tw3
        st = R if (dc >= 0.5 and d2 <= -0.5) else Y if (dc >= 0.25 and d2 <= -0.25) else G
        i = next(k for k, g in enumerate(gauges) if g["sid"] == "T10Y2Y")
        gauges.insert(i + 1, dict(cat="Rates & Treasuries", name="Bull re-steepening", v=dc, unit="pts", st=st,
            vtext={R: "Yes", Y: "Watch", G: "No"}[st], d=None, worse=None,
            y=None, r=None, direction="up", meaning=f"Curve {dc:+.2f} pts in 3 months while the 2-yr moved {d2:+.2f}. A steepening driven by falling short rates has often come right as recessions start.",
            spark=tail(S, "T10Y2Y", 365), asof=last(S["T10Y2Y"])[0], sid="T10Y2Y", rule="Red: curve up 0.5+ pt in 3 months while the 2-yr falls 0.5+. Yellow at half those moves"))

    # ---- pivot watch
    def safe(f):
        try: return f()
        except Exception: return None
    dff, walcl, dxy, hy, t10 = S["DFF"], S["WALCL"], S["DTWEXBGS"], S["BAMLH0A0HYM2"], S["DGS10"]
    pivots = []
    v = safe(lambda: at(dff, TODAY) - at(dff, TODAY - days(90)))
    pivots.append(("Fed has started cutting", f"Fed funds {v:+.2f} pts vs 90 days ago" if num(v) else "n/a", num(v) and v <= -0.25, "down 0.25+"))
    v = safe(lambda: at(walcl, TODAY) / at(walcl, TODAY - days(90)) - 1)
    pivots.append(("Fed balance sheet growing", f"{pct(v)} vs 90 days ago", num(v) and v >= 0.01, "up 1%+"))
    v = safe(lambda: at(dxy, TODAY) / max_between(dxy, TODAY - days(90), TODAY) - 1)
    pivots.append(("Dollar rolling over", f"{pct(v)} vs 90-day high", num(v) and v <= -0.03, "3%+ off its high"))
    hmax = safe(lambda: max_between(hy, TODAY - days(120), TODAY))
    v = safe(lambda: hmax - at(hy, TODAY))
    pivots.append(("Junk spreads peaked and easing", f"{v:.2f} pts off 120-day high" if num(v) else "n/a", num(v, hmax) and hmax >= 5 and v >= 0.75, "peak 5%+, then down 0.75+"))
    v = safe(lambda: max_between(t10, TODAY - days(90), TODAY) - at(t10, TODAY))
    pivots.append(("10-yr yield off its highs", f"{v:.2f} pts below 90-day high" if num(v) else "n/a", num(v) and v >= 0.4, "0.40+ below high"))
    npiv = sum(1 for p in pivots if p[2])

    # ---- blood in the streets
    spy = P["SPY"]; off = (spy["price"] / spy["high52"] - 1) if spy else None
    def peak_now(s):
        return max_between(s, TODAY - days(120), TODAY), at(s, TODAY)
    caps = []
    pk, v = peak_now(S["VIXCLS"])
    caps.append(("VIX spiked, then calmed", f"120-day peak {pk:.1f}, now {v:.1f}" if num(pk, v) else "n/a", num(pk, v) and pk >= 40 and v < 30, "peak above 40, now below 30"))
    pk, v = peak_now(hy)
    caps.append(("Junk spreads blew out, now easing", f"120-day peak {pk:.2f}%, now {v:.2f}%" if num(pk, v) else "n/a", num(pk, v) and pk >= 7 and v <= pk - 1, "peak above 7%, now 1+ pt lower"))
    pk, v = peak_now(S["STLFSI4"])
    caps.append(("Stress index peaked and falling", f"120-day peak {pk:.2f}, now {v:.2f}" if num(pk, v) else "n/a", num(pk, v) and pk >= 2 and v <= pk - 0.5, "peak above 2, now 0.5+ lower"))
    caps.append(("Rescue under way", f"{npiv} of 5 pivot signals lit", npiv >= 2, "2+ pivot signals"))
    caps.append(("Stocks deeply marked down", f"SPY {pct(off)} from 52-wk high" if num(off) else "n/a", num(off) and off <= -0.25, "SPY 25%+ below its high"))
    ncap = sum(1 for c in caps if c[2]); capitulation = ncap >= 3

    # ---- fed tile
    fp = fed_parts(S, TODAY)

    # ---- liquidity and bottoms
    us_liq, g_liq = liquidity(S)
    lq = g_liq if len(g_liq) > 20 else us_liq
    lstate, ltone, lm6, lm13 = liq_state(lq, TODAY)
    lstate_prev = liq_state(lq, MONTH_AGO)[0]
    liq_ok = lstate in ("Rising", "Turning up")
    dxy_hi = max_between(S["DTWEXBGS"], TODAY - days(90), TODAY); dxy_now = at(S["DTWEXBGS"], TODAY)
    usd_ok = num(dxy_hi, dxy_now) and dxy_now / dxy_hi - 1 <= -0.02
    bottoms = []
    for sym, (nm, wash) in BOTTOM_CFG.items():
        p = P.get(sym)
        if p and len(p["closes"]) > 60:
            bottoms.append(dict(sym=sym, name=nm, price=p["price"], **bottom_score(p, wash, liq_ok, usd_ok)))

    liq_rows = []
    def lrow(name, value, st, delta, worse, sp, asof, meaning, rule):
        liq_rows.append(dict(name=name, value=value, st=st, delta=delta, worse=worse, spark=sp, asof=asof, meaning=meaning, rule=rule))
    if lq:
        lrow("Global liquidity proxy" if lq is g_liq else "US net liquidity", f"${last(lq)[1]:.1f}T", ltone,
             f"{pct(lm13)} in 13 wks" if num(lm13) else None, (lm13 < 0) if num(lm13) else None, [v for d, v in lq if d >= TODAY - days(730)], last(lq)[0],
             "Fed balance sheet minus Treasury cash and reverse repo, plus the ECB and Bank of Japan balance sheets in dollars. A free stand-in for Howell's index, which also includes China and private credit.",
             "Green: rising over 6 and 13 weeks. Yellow: turning up or rolling over. Red: falling")
    if us_liq:
        a, b = at(us_liq, TODAY), at(us_liq, TODAY - days(91))
        if num(a, b):
            lrow("US net liquidity", f"${a:.2f}T", G if a > b * 1.01 else R if a < b * 0.99 else Y, f"{pct(a / b - 1)} in 13 wks", a < b,
                 [v for d, v in us_liq if d >= TODAY - days(730)], last(us_liq)[0],
                 "Fed balance sheet minus the Treasury's cash account and reverse repo. Howell finds Bitcoin tracks Fed liquidity most closely.",
                 "Green: up 1%+ in 13 weeks. Red: down 1%+")
    a, b = at(S["WRESBAL"], TODAY), at(S["WRESBAL"], TODAY - days(91))
    if num(a, b):
        lrow("Bank reserves", f"${a/1e6:.2f}T", G if a > b * 1.02 else R if a < b * 0.98 else Y, f"{pct(a / b - 1)} in 13 wks", a < b,
             tail(S, "WRESBAL", 730), last(S["WRESBAL"])[0], "Cash banks hold at the Fed. Howell says rising reserves would change his bearish view.",
             "Green: up 2%+ in 13 weeks. Red: down 2%+")
    a, b = at(S["THREEFYTP10"], TODAY), at(S["THREEFYTP10"], TODAY - days(91))
    if num(a, b):
        lrow("10-yr term premium", f"{a:.2f}%", level(a, "up", 0.75, 1.25), f"{a - b:+.2f} pts in 3 mo", a > b,
             tail(S, "THREEFYTP10", 730), last(S["THREEFYTP10"])[0], "Extra yield for holding long bonds. Rising = collateral losing value and liquidity draining.",
             "Yellow at 0.75%, red at 1.25%")
    mv = P.get("^MOVE")
    if mv:
        a, b = mv["price"], at(mv["series"], TODAY - days(30))
        lrow("MOVE (bond volatility)", f"{a:.0f}", level(a, "up", 110, 140), f"{a - b:+.0f} in 1 mo" if num(b) else None, (a > b) if num(b) else None,
             mv["closes"][-180:], TODAY, "Bond-market fear. High MOVE means bigger haircuts on collateral, which shrinks liquidity.",
             "Yellow at 110, red at 140")
    btc = P.get("BTC-USD"); gld = P.get("GC=F")
    howell = []
    if btc:
        held = min([c for d, c in btc["series"] if d >= TODAY - days(28)] or [0])
        howell.append(("Bitcoin holding above $70,000 (4 weeks)", f"4-week low {money(held)}", held >= 70000))
    a, b = at(S["WRESBAL"], TODAY), at(S["WRESBAL"], TODAY - days(91))
    howell.append(("Bank reserves being pushed up", f"{pct(a / b - 1)} in 13 weeks" if num(a, b) else "n/a", num(a, b) and a > b * 1.02))
    if btc and gld:
        ratio = [(d, c / at(gld["series"], d)) for d, c in btc["series"] if num(at(gld["series"], d))]
        if ratio:
            rv = [v for _, v in ratio]; pos = (rv[-1] - min(rv)) / (max(rv) - min(rv)) if max(rv) > min(rv) else 0.5
            howell.append(("Bitcoin cheap vs gold (sentiment washed out)", f"{rv[-1]:.1f} oz of gold per BTC, {pos*100:.0f}% of its 1-yr range", pos <= 0.2))
    # lead chart: liquidity 6-wk change advanced 13 weeks vs BTC 6-wk change
    lead = None
    if btc and len(lq) > 30:
        pts_l = [(d + days(91), momentum(lq, d, 42)) for d, _ in lq if d >= TODAY - days(365 + 91)]
        pts_b = [(d, momentum(btc["series"], d, 42)) for d, _ in btc["series"][::7] if d >= TODAY - days(365)]
        lead = dict(l=[(d, v) for d, v in pts_l if num(v)], b=[(d, v) for d, v in pts_b if num(v)])

    # ---- main street, jobs, build-up
    ms = main_street(S, P)
    jb = jobs(S, P, dj)
    bu = buildup(S, spx)
    weeks = djc_weeks(dj) if dj.get("ok") else []
    lay = layoff_trend(weeks, dj) if weeks else dict(trend=None, tone="grey", big=[], months=[], gaps=0)
    lay_trend = lay["trend"]
    guards = trap_guards(core, S, P, capitulation, lay_trend)
    apply_guards(bottoms, guards)
    nb_conf = sum(1 for b in bottoms if b["st"] == G); nb_bot = sum(1 for b in bottoms if b["st"] in (G, Y))
    wc = []
    for sid, nm in WHITE_COLLAR:
        v, v3 = at(S[sid], TODAY), at(S[sid], TODAY - days(91))
        if num(v):
            wc.append(dict(name=nm, v=v, c3=(v / v3 - 1) if num(v3) else None, st=R if v < 75 else Y if v < 95 else G, asof=last(S[sid])[0]))
    wc.sort(key=lambda r: r["v"])
    wc_all = at(S["IHLIDXUS"], TODAY)

    # ---- hard assets
    names = [("GC=F", "Gold", "$/oz"), ("SI=F", "Silver", "$/oz"), ("BTC-USD", "Bitcoin", ""), ("GLD", "GLD", "gold ETF"),
             ("SLV", "SLV", "silver ETF"), ("GDX", "GDX", "gold miners")]
    hard = []
    for sym, nm, sub in names:
        p = P.get(sym)
        if p and len(p["closes"]) > 25:
            m = tech(p)
            bs = next((b_ for b_ in bottoms if b_["sym"] == sym), None)
            t3_ = trend3(p["series"])[0]
            hard.append(dict(name=nm, sub=sub, price=p["price"], st=price_status(m, t3_), spark=p["closes"], bscore=bs["n"] if bs else None, t3=t3_, **m))
        else:
            hard.append(dict(name=nm, sub=sub, price=None, st=N, spark=[], day=None, m1=None, off_high=None, trend="", t3=None))
    g_, s_, brent = (P["GC=F"] or {}).get("price"), (P["SI=F"] or {}).get("price"), at(S["DCOILBRENTEU"], TODAY)
    ratios = [("Gold / silver", g_ / s_ if num(g_, s_) else None, "above 80 = silver cheap vs gold"),
              ("Gold / Brent", g_ / brent if num(g_, brent) else None, "rising = gold gaining vs energy")]

    # ---- watchlist
    tickers, grp_of, grp = [], {}, "Other"
    if os.path.exists("watchlist.txt"):
        for line in open("watchlist.txt"):
            raw = line.split("#")[0].strip()
            gm = re.match(r"^\[(.+)\]$", raw)
            if gm: grp = gm.group(1).strip() or "Other"; continue    # [Group name] starts a new group
            t = raw.upper()
            if t and t not in tickers: tickers.append(t); grp_of[t] = grp
    tickers = tickers[:80]
    need = [t for t in tickers if t not in P]
    P.update({k: v for k, v in pmap(prices, need, workers=6).items()} if need else {})
    watch = []
    for t in tickers:
        p = P.get(t)
        if not p or len(p["closes"]) < 25:
            watch.append(dict(t=t, ok=False, grp=grp_of.get(t, "Other"))); continue
        m = tech(p)
        lab, tone, size = signal(regime, m["setup"], m["trend"])
        if capitulation and m["setup"] != "Overbought":
            lab, tone, size = "Capitulation: buy 1/3", "green", "1/3 of planned"
        t3, z63, _ = trend3(p["series"])
        watch.append(dict(t=t, ok=True, grp=grp_of.get(t, "Other"), price=p["price"], sig=lab, tone=tone, size=size, spark=p["closes"][-130:], t3=t3, z63=z63, **m))

    # ---- add-ons: trigger dials, liquidity ball, regime, sizing, positioning, calendar, track record, data health
    auctions = fd_auctions(); upcoming = fd_upcoming(); bills = fd_bills(); stable = stablecoins(); cf = cftc()
    trig = trigger_dials(dict(S=S, P=P, auctions=auctions, cftc=cf, eu=eu))
    ball = balloon(S, us_liq, g_liq, bills, stable, fp)
    facility = facility_scan(S)
    def trend_of(sym, t=None):
        return trend3((S.get("DTWEXBGS") if sym == "X:USD" else pser(P, sym)) or [], t)[0]
    gr = grid(S); mvote = market_vote(trend_of)
    mreg = (mvote or {}).get("regime") or (gr or {}).get("regime")
    kz = kiss_alloc(mreg, trend_of("VT") or trend_of("SPY"), trend_of("GLD") or trend_of("GC=F"), trend_of("TLT"),
                    trend_of("BTC-USD"), regime)
    pf = portfolio(kz)
    pos = []
    for key, name, *_x in CFTC_MKTS:
        pc = cf.get(key); rr = pos_read(pc)
        if rr: pos.append(dict(key=key, name=name, who=pc["who"], spark=[v for dd, v in pc["series"] if dd >= rr["asof"] - days(3 * 365)], **rr))
    cal = calendar(fedodds, upcoming)
    try:
        track = track_record(S, gspc_daily())
    except Exception as e:
        print(f"Track record failed: {e}"); track = None
    health = health_report(S, dj)

    os.makedirs(OUT, exist_ok=True)
    d = dict(trig=trig, ball=ball, facility=facility, grid=gr, mvote=mvote, kiss=kz, pf=pf, pos=pos, cal=cal, track=track, health=health,
             regime=regime, calc=calc, calc_prev=calc_prev, override=override, core=core, reds=reds, yels=yels, shist=shist, sell=sell,
             reds_prev=reds_prev, gauges=gauges, pivots=pivots, npiv=npiv, caps=caps, ncap=ncap, capitulation=capitulation,
             fp=fp, fed_light=core[-1], fedodds=fedodds, polys=polys, rwatch=rwatch, rwatch_prev=rwatch_prev, lstate=lstate, ltone=ltone, lstate_prev=lstate_prev, liq_rows=liq_rows, bottoms=bottoms,
             nb_conf=nb_conf, nb_bot=nb_bot, howell=howell, guards=guards, lead=lead, liq_ok=liq_ok, usd_ok=usd_ok, ms=ms, jb=jb, bu=bu, weeks=weeks, dj=dj, lay=lay, wc=wc, wc_all=wc_all, hard=hard, ratios=ratios, watch=watch, off=off)
    snap = make_snapshot(d)
    d["snap"] = snap
    if MOCK: prev_hist = mock_history(snap)
    wk = [h for h in prev_hist if dt.datetime.fromisoformat(h["t"]) <= NOW - dt.timedelta(days=6.5)]
    d["odds_week"] = (wk[-1] if wk else {}).get("odds", {})
    run_alerts(prev_hist[-1] if prev_hist else None, snap)
    hist = save_history(prev_hist, snap)
    json.dump(hist, open(os.path.join(OUT, "history.json"), "w"), separators=(",", ":"))
    json.dump(ISM_STORE, open(os.path.join(OUT, "ism.json"), "w"), separators=(",", ":"))
    json.dump({"saved": NOW.isoformat(timespec="seconds"), "s": {k: cache_pack(v) for k, v in FRED_GOT.items() if v}},
              open(os.path.join(OUT, "fred_cache.json"), "w"), separators=(",", ":"))
    open(os.path.join(OUT, "index.html"), "w").write(render(d))
    open(os.path.join(OUT, "manifest.webmanifest"), "w").write(json.dumps({
        "name": "System Health", "short_name": "Sys Health", "start_url": "./", "display": "standalone",
        "background_color": "#0f1a14", "theme_color": "#0f1a14", "icons": [{"src": "icon.png", "sizes": "180x180", "type": "image/png"}]}))
    write_icon(os.path.join(OUT, "icon.png"))
    for tn in ("green", "yellow", "red", "grey"): write_favicon(os.path.join(OUT, f"favicon-{tn}.png"), tn)
    slim = {"updated": NOW.isoformat(), "regime": regime, "regime_month_ago": calc_prev, "liquidity": lstate,
            "recession_watch": [[n_, bool(l_), r_] for n_, l_, r_, *_ in rwatch],
            "bottoms": [{k: v for k, v in b_.items() if k != "checks"} | {"checks": [[c[0], bool(c[1])] for c in b_["checks"]]} for b_ in bottoms],
            "crisis_core": [{k: v for k, v in l.items()} for l in core],
            "gauges": [{k: v for k, v in g.items() if k != "spark"} for g in gauges],
            "main_street": [{k: v for k, v in r.items() if k != "spark"} for r in ms],
            "watchlist": [{k: v for k, v in w.items() if k != "spark"} for w in watch],
            "trigger_dials": [{"name": x["name"], "score": x["s"], "four_weeks_ago": x["s0"], "inputs": [{k: v for k, v in r.items()} for r in x["rows"]]} for x in trig["dials"]],
            "trigger_status": trig["status"], "liquidity_ball": {k: v for k, v in ball.items()}, "facility_scan": facility,
            "growth_inflation": gr, "market_vote": mvote, "kiss": kz, "positioning": [{k: v for k, v in p_.items() if k != "spark"} for p_ in pos],
            "calendar": cal, "track_record": track, "data_health": {k: v for k, v in health.items()}}
    json.dump(slim, open(os.path.join(OUT, "data.json"), "w"), default=str, indent=1)
    json.dump({"fetched": dj.get("fetched"), "ok": dj.get("ok"), "ests": dj.get("ests", {}),
               "entries": [(str(d_), n_, j_) for d_, n_, j_ in dj.get("entries", [])]}, open(os.path.join(OUT, "djc.json"), "w"))
    print(f"Built: regime {regime} (month ago {calc_prev}), {reds} red / {yels} yellow lights, {len(watch)} tickers")

# =========================================================================== push alerts (ntfy)
# Compares this run with the previous one and sends only important changes. Each alert type has a 24-hour cooldown.

def site_url():
    if REPO and "/" in REPO:
        owner, repo = REPO.split("/", 1)
        return f"https://{owner.lower()}.github.io/{repo}/"
    return ""

def find_alerts(prev, now):
    """Returns list of (key, priority 1-5, title, body)."""
    if not prev: return []
    A = []
    RK = {"GREEN": 0, "YELLOW": 1, "RED": 2}
    pr, nr = prev.get("regime"), now["regime"]
    if pr in RK and nr in RK and pr != nr:
        worse = RK[nr] > RK[pr]
        A.append((f"regime-{nr}", 5 if nr == "RED" else 4, f"Regime {'worsened' if worse else 'improved'}: {pr} \u2192 {nr}",
                  f"{sum(1 for v in now['lights'].values() if v == 'RED')} of 6 crisis lights red."))
    for k, st in now["lights"].items():
        was = prev.get("lights", {}).get(k)
        if st == "RED" and was in ("GREEN", "YELLOW"):
            A.append((f"light-{k}", 4, f"Crisis light red: {k}", f"Now {now.get('lightv', {}).get(k, '')}. Was {was.lower()}."))
    pw, nw = prev.get("rw"), now["rw"]
    if pw is not None and nw > pw and nw >= 2:
        new = [x for x in now["rw_lit"] if x not in prev.get("rw_lit", [])]
        A.append((f"rw-{nw}", 5 if nw >= 4 else 4, f"Recession watch: {pw} \u2192 {nw} of 8 lit", ("New: " + ", ".join(new)) if new else ""))
    pl, nl = prev.get("liq"), now["liq"]
    if pl and nl and pl != nl and nl in ("Turning up", "Falling", "Rising"):
        A.append((f"liq-{nl}", 4 if nl == "Turning up" else 3, f"Liquidity: {pl} \u2192 {nl}",
                  "Howell's lead suggests Bitcoin follows in roughly 13 weeks." if nl in ("Turning up", "Rising") else "Liquidity draining. Hard-asset bottoms less likely to hold."))
    for nm, (n, st) in now["bottoms"].items():
        was = prev.get("bottoms", {}).get(nm, [0, ""])
        if st == "GREEN" and was[1] != "GREEN":
            A.append((f"bottom-{nm}", 5, f"BUY SIGNAL: {nm} bottom confirmed", f"Score {n} of 6, liquidity rising, all bull-trap guards clear."))
    if (prev.get("cap") or 0) < 3 <= now["cap"]:
        A.append(("capitulation", 5, "Capitulation signal ON", "Blood in the streets: start buying in 1/3 tranches even if the regime is red."))
    if (prev.get("piv") or 0) < 2 <= now["piv"]:
        A.append(("pivot", 4, f"Fed/Treasury pivot forming: {now['piv']} of 5", "Consider a first tranche of dry powder."))
    po, no = prev.get("odds", {}), now.get("odds", {})
    if no.get("fed0:date") == po.get("fed0:date"):
        a_, b_ = po.get("fed0:hike_big", 0), no.get("fed0:hike_big", 0)
        if b_ >= 0.30 > a_:
            A.append(("odds-bighike", 4, f"Odds of a 50 bp hike jump to {b_*100:.0f}%", f"Kalshi, Fed meeting {no.get('fed0:date')}. Policy-error risk rising."))
    for k, v in no.items():
        if k.startswith("poly:") and "recession" in k.lower() and isinstance(v, float):
            pv = po.get(k)
            for th in (0.30, 0.50):
                if isinstance(pv, float) and pv < th <= v:
                    A.append((f"odds-rec-{int(th*100)}", 4, f"Market recession odds cross {int(th*100)}%", f"Polymarket now {v*100:.0f}%, was {pv*100:.0f}%."))
    newg = [g for g in now.get("guards_fail", []) if g not in prev.get("guards_fail", [])]
    if newg:
        A.append(("guards-" + "-".join(sorted(newg)), 3, f"Bull-trap warning: {', '.join(FAIL_LABEL.get(g, g) for g in newg)}", "Full-size hard-asset buys are blocked until it clears."))
    # ---- add-on alerts
    pdl, ndl = prev.get("dials") or {}, now.get("dials") or {}
    for k, v in ndl.items():
        pv = pdl.get(k)
        if isinstance(pv, (int, float)) and pv < 70 <= v:
            A.append((f"dial-{k}", 4, f"Trigger firing: {k} {v:.0f}/100", "Its needle crossed into the red. See Trigger watch."))
    if "nred" in prev and (prev.get("nred") or 0) < 2 <= (now.get("nred") or 0):
        A.append(("trig-crisis", 5, "Crisis conditions: 2+ trigger dials in the red", ", ".join(k for k, v in ndl.items() if v >= 70)))
    elif "trig" in prev and prev.get("trig") != "Converging" and now.get("trig") == "Converging":
        A.append(("trig-conv", 4, "Triggers converging: 3+ dials above 55", ", ".join(k for k, v in ndl.items() if v >= 55)))
    pb, nb = prev.get("ball"), now.get("ball")
    if pb in BALL_LADDER and nb in BALL_LADDER and pb != nb:
        up = BALL_LADDER.index(nb) > BALL_LADDER.index(pb)
        A.append((f"ball-{nb}", 4 if nb in ("Reinflating", "Deflating fast") else 3, f"Liquidity ball: {pb} \u2192 {nb}",
                  "Air is coming back in." if up else "The leak is getting worse."))
    if "stealth" in prev and prev.get("stealth") != now.get("stealth") and now.get("stealth") is not None:
        on = bool(now.get("stealth"))
        A.append((f"stealth-{on}", 4 if on else 3, "Stealth liquidity detected" if on else "Stealth liquidity has stopped",
                  "Quiet Fed or Treasury support is adding air to the ball." if on else "The quiet support nozzles have closed."))
    if now.get("srf") and "srf" in prev and not prev.get("srf"):
        A.append(("srf-hot", 4, "Banks are leaning on the Fed's repo window",
                  "Daily borrowing from the Fed's standing repo window is running heavy outside month-end. That's banks short of cash, "
                  "the stress that pushed the Fed to end QT in 2025. Check the funding dial and nozzle 5."))
    if now.get("facility") and "facility" in prev and not prev.get("facility"):
        A.append(("facility", 5, "Fed balance sheet: something new", "A line outside securities, loans, repo and swaps moved $10B+ in a week. A new facility?"))
    if prev.get("mreg") and now.get("mreg") and prev["mreg"] != now["mreg"]:
        A.append((f"mreg-{now['mreg']}", 4, f"Market regime: {prev['mreg']} \u2192 {now['mreg']}", "KISS-style sizing may have changed. See Regime and sizing."))
    pk, nk = prev.get("kiss"), now.get("kiss")
    if pk and nk and any(abs(a - b) >= 5 for a, b in zip(pk[:4], nk[:4])):
        A.append(("kiss-" + "-".join(str(x) for x in nk[:4]), 4, "KISS-style sizing changed",
                  f"Stocks {pk[0]}\u2192{nk[0]}%, {nk[4].lower()} {pk[1]}\u2192{nk[1]}%, bitcoin {pk[2]}\u2192{nk[2]}%, cash {pk[3]}\u2192{nk[3]}%. Move in thirds."))
    for k, v in (now.get("pos") or {}).items():
        if str(v).startswith("Crowded") and not str((prev.get("pos") or {}).get(k, "Crowded")).startswith("Crowded"):
            A.append((f"pos-{k}-{v}", 3, f"Positioning: {k} now {v.lower()}", "Crowded trades unwind violently when the trigger comes."))
    nd_ = [b for b in now.get("drift") or [] if b not in (prev.get("drift") or [])]
    if nd_ and "drift" in prev:
        A.append(("drift-" + "-".join(nd_), 3, "Portfolio drifted from KISS targets", "More than 5 points off in: " + ", ".join(nd_)))
    nh = [h for h in now.get("hbad") or [] if h not in (prev.get("hbad") or [])]
    if nh:
        A.append(("health-" + "-".join(nh), 3, "Data problem on a crisis input", ", ".join(nh) + " not updating. Some lights may be wrong."))
    nf = [f for f in now.get("mflags") or [] if f not in (prev.get("mflags") or [])]
    if nf:
        A.append(("mflag-" + "-".join(nf), 5, f"Manual trigger on: {', '.join(nf)}", "You switched it on in triggers.txt."))
    return A

def ntfy_send(title, body, priority=3, tags="chart_with_downwards_trend"):
    if MOCK or not NTFY_TOPIC:
        print(f"[alert p{priority}] {title} | {body}"); return
    try:
        payload = {"topic": NTFY_TOPIC, "title": title, "message": body or " ", "priority": int(priority),
                   "tags": [tags], "click": site_url() or None}
        req = urllib.request.Request("https://ntfy.sh/", data=json.dumps({k: v for k, v in payload.items() if v is not None}).encode("utf-8"),
                                     method="POST", headers={"Content-Type": "application/json", "User-Agent": UA["User-Agent"]})
        urllib.request.urlopen(req, timeout=15).read()
    except Exception as e:
        print(f"ntfy failed: {e}")

def run_alerts(prev, snap):
    sent = dict(prev.get("alerts", {})) if prev else {}
    snap["alerts"] = sent
    if not NTFY_TOPIC and not MOCK: return
    if prev and not prev.get("alerts_on"):
        ntfy_send("Dashboard alerts connected", f"You'll get a push when something important changes. Regime now {snap['regime']}.", 3, "white_check_mark")
    snap["alerts_on"] = True
    for key, pri, title, body in find_alerts(prev, snap):
        last_t = sent.get(key)
        if last_t and (NOW - dt.datetime.fromisoformat(last_t)).total_seconds() < 24 * 3600: continue
        tag = "rotating_light" if pri >= 5 else "warning" if "worse" in title.lower() or "red" in title.lower() else "bell"
        ntfy_send(title, body, pri, tag); sent[key] = NOW.isoformat(timespec="seconds")
    # Monday digest: first run after 12:00 UTC on Mondays
    wk = NOW.strftime("%G-W%V")
    if NOW.weekday() == 0 and NOW.hour >= 12 and sent.get("digest") != wk:
        lights = ", ".join(f"{k.split()[0]} {v.lower()}" for k, v in snap["lights"].items())
        bt = ", ".join(f"{k} {v[0]}/6" for k, v in snap["bottoms"].items())
        ntfy_send(f"Weekly: regime {snap['regime']}, recession {snap['rw']}/8, ball {(snap.get('ball') or snap['liq']).lower()}, triggers {(snap.get('trig') or 'n/a').lower()}",
                  f"Lights: {lights}. Bottom scores: {bt}.", 2, "calendar")
        sent["digest"] = wk
    snap["alerts"] = {k: v for k, v in sent.items() if k == "digest" or (NOW - dt.datetime.fromisoformat(v)).days < 7}

# =========================================================================== snapshot for "what changed"

LIQ_RANK = {"Rising": 0, "Turning up": 1, "Rolling over": 2, "Falling": 3, "No data": None}

def make_snapshot(d):
    rw_lit = [RW_SNAPNAME.get(x[0], x[0]) for x in d["rwatch"] if x[1]]   # keep old names so change history compares cleanly
    sts = lambda rows: {r["name"]: r["st"] for r in rows}
    return {
        "t": NOW.isoformat(timespec="seconds"),
        "regime": d["regime"],
        "lights": {l["name"]: l["st"] for l in d["core"]},
        "lightv": {l["name"]: l["value"] for l in d["core"]},
        "rw": len(rw_lit), "rw_lit": rw_lit,
        "liq": d["lstate"],
        "guards_fail": [nm for nm, ok, _, _ in d["guards"] if not ok],
        "bottoms": {b["name"]: [b["n"], b["st"]] for b in d["bottoms"]},
        "cap": d["ncap"], "piv": d["npiv"],
        "fed": d["fed_light"]["st"],
        "gauges": {g["name"]: [g["st"], fmt(g["v"], g["unit"]) if not g.get("vtext") else g["vtext"]] for g in d["gauges"]},
        "jobs": sts(d["jb"]), "main": sts(d["ms"]), "build": sts(d["bu"]),
        "odds": odds_flat(d),
        "dials": {x["name"]: round(x["s"], 1) for x in (d.get("trig") or {}).get("dials", []) if num(x["s"])},
        "trig": (d.get("trig") or {}).get("status"), "nred": (d.get("trig") or {}).get("nred"), "nconv": (d.get("trig") or {}).get("nconv"),
        "ball": (d.get("ball") or {}).get("state"), "stealth": (d.get("ball") or {}).get("stealth_on"),
        "srf": bool(((d.get("ball") or {}).get("srf") or {}).get("hot")),
        "facility": bool((d.get("facility") or (False, []))[1]),
        "mreg": (d.get("mvote") or {}).get("regime"), "dreg": (d.get("grid") or {}).get("regime"),
        "kiss": [round(d["kiss"]["stocks"]), round(d["kiss"]["dfn"]), round(d["kiss"]["btc"]), round(d["kiss"]["cash"]), d["kiss"]["def_name"]] if d.get("kiss") else None,
        "pos": {p_["name"]: p_["flag"] for p_ in d.get("pos") or []},
        "drift": [x["b"] for x in (d.get("pf") or {}).get("off", [])],
        "hbad": (d.get("health") or {}).get("core_bad", []),
        "mflags": [k for k, _ in (d.get("trig") or {}).get("flags", [])],
    }

def odds_flat(d):
    o = {}
    for i, m in enumerate(d.get("fedodds", [])):
        hikes = m["odds"].get("hike25", 0) + m["odds"].get("hike_big", 0); cuts = m["odds"].get("cut25", 0) + m["odds"].get("cut_big", 0)
        o[f"fed{i}:hike"] = round(hikes, 4); o[f"fed{i}:cut"] = round(cuts, 4); o[f"fed{i}:hike_big"] = round(m["odds"].get("hike_big", 0), 4)
        o[f"fed{i}:date"] = str(m["date"])
    for pm in d.get("polys", []):
        o["poly:" + pm["label"]] = round(pm["p"], 4)
    return o

def mock_history(snap):
    """Sample data only: fake older snapshots so the panel can be tested."""
    out = []
    for k, tweak in [(30, 2), (8, 1), (3, 1), (1, 0)]:
        s = json.loads(json.dumps(snap))
        s["t"] = (NOW - dt.timedelta(days=k)).isoformat(timespec="seconds")
        if tweak >= 1:
            s["regime"] = "YELLOW"; first = next(iter(s["lights"])); s["lights"][first] = "RED"
            s["rw"] = snap["rw"] + 1; s["rw_lit"] = snap["rw_lit"] + ["Jobless claims up 15%+"]
            for i, name in enumerate(list(s["gauges"])[:6]):
                s["gauges"][name][0] = {"GREEN": "YELLOW", "YELLOW": "RED", "RED": "YELLOW"}.get(s["gauges"][name][0], "GREEN") if i % 2 == 0 else s["gauges"][name][0]
        if "odds" in s:
            s["odds"] = {k: (round(max(0, min(1, v - 0.05 * tweak)), 4) if isinstance(v, float) else v) for k, v in s["odds"].items()}
        if tweak == 2:
            s["liq"] = "Falling"; s["guards_fail"] = snap["guards_fail"] + ["Credit spreads not widening"]
        out.append(s)
    return out

# =========================================================================== render

E = html.escape
TONE = {G: "green", Y: "yellow", R: "red", N: "grey", "GREEN": "green", "YELLOW": "yellow", "RED": "red", "NO DATA": "grey"}
WORD = {G: "Healthy", Y: "Caution", R: "Stress", N: "No data"}

def spark(vals, w=100, h=28, cls=""):
    vals = [v for v in vals if num(v)][-260:]
    if len(vals) < 3: return ""
    lo, hi = min(vals), max(vals)
    if hi == lo: hi = lo + 1
    pts = [(i * w / (len(vals) - 1), h - 3 - (v - lo) / (hi - lo) * (h - 6)) for i, v in enumerate(vals)]
    poly = " ".join(f"{x:.1f},{y:.1f}" for x, y in pts)
    x, y = pts[-1]
    return (f'<svg class="spark {cls}" viewBox="0 0 {w} {h}" preserveAspectRatio="none" aria-hidden="true">'
            f'<polyline points="{poly}"/><circle cx="{x:.1f}" cy="{y:.1f}" r="2.4"/></svg>')

def arrow(delta_text, worse):
    """Direction chip: arrow up/down by sign, color by better/worse."""
    if not delta_text: return ""
    if worse == "note": return f'<span class="arr flat">{E(delta_text)}</span>'
    if re.match(r"^[+-]?0(\.0+)?(\s|%|$)", delta_text.strip()):
        tail_ = re.search(r"in \S+ \S+$", delta_text.strip())
        return f'<span class="arr flat">&#9644; no change{" " + E(tail_.group(0)) if tail_ else ""}</span>'
    up = not delta_text.strip().startswith("-")
    cls = "worse" if worse else "better" if worse is False else "flat"
    return f'<span class="arr {cls}">{"&#9650;" if up else "&#9660;"} {E(delta_text.lstrip("+-"))}</span>'

def chg_class(v):
    return "pos" if num(v) and v > 0 else "neg" if num(v) and v < 0 else ""

# =========================================================================== bottom line: plain-English briefing
# Turns everything below into: a one-line verdict, what to do, the 3 things that matter most,
# what's closest to turning red, what's still holding up, and the slow-burn backdrop.
# Gauge name or "light:key" -> (theme, speed, red headline, yellow headline, why it matters, short label)
PLAIN = {
    "light:dollar": ("dollar", "fast", "The dollar is surging", "The dollar is climbing",
        "A fast-rising dollar squeezes everyone who borrowed in dollars, worldwide. It helped trigger 1998, 2008 and 2022.", "Dollar"),
    "light:us10": ("rates", "fast", "Long-term rates are near the danger zone", "Long-term rates are elevated",
        "The 10-year sets mortgage and loan rates. A jump toward 5.5%, or a fast spike, is where things tend to break.", "10-yr yield"),
    "light:japan": ("japan", "fast", "Japan's cheap-money trade is unwinding", "Japan's cheap-money trade is wobbling",
        "Investors borrowed cheap yen to buy assets worldwide. A yen surge forces fast selling, as in August 2024.", "Yen carry"),
    "light:credit": ("credit", "fast", "Credit markets are cracking", "Credit markets are showing strain",
        "When companies can't borrow cheaply, layoffs and defaults follow. Credit is the most reliable crash tell.", "Credit"),
    "light:funding": ("funding", "fast", "Banks are short of cash", "Bank funding is a little tight",
        "Stress in overnight bank lending is how 2008 and the 2019 repo spike started.", "Bank funding"),
    "light:fed": ("fed", "fast", "The Fed is tightening into weakness", "The Fed risks tightening too much",
        "Raising rates while the economy weakens is the classic mistake that turns a slowdown into a recession.", "Fed"),
    "10-yr Treasury yield": ("rates", "fast", "Long-term rates are spiking", "Long-term rates are elevated",
        "The 10-year sets mortgage and loan rates and weighs on stock prices.", "10-yr Treasury yield"),
    "30-yr Treasury yield": ("rates", "fast", "Buyers want more to hold long-term US debt", "Long-term US debt is under pressure",
        "A 30-year above 5% signals worry about deficits and keeps mortgage rates high.", "30-yr Treasury yield"),
    "10-yr real yield (TIPS)": ("rates", "fast", "Money is very tight after inflation", "Money is getting tight after inflation",
        "High real rates squeeze borrowers and stock valuations.", "Real yield"),
    "10-yr minus 3-mo curve": ("curve", "fast", "The yield curve is inverted", "The yield curve is flattening",
        "An inverted curve has come before most recessions, usually 6 to 18 months ahead.", "Yield curve (10y-3m)"),
    "2-yr to 10-yr curve": ("curve", "fast", "The yield curve is inverted", "The yield curve is flattening",
        "An inverted curve has come before most recessions.", "Yield curve (2s10s)"),
    "Bull re-steepening": ("curve", "fast", "The curve is re-steepening the recession way", "The curve may be re-steepening the recession way",
        "Short rates falling fast while the curve steepens has often marked the start of a recession.", "Bull re-steepening"),
    "SOFR minus IORB": ("funding", "fast", "Banks are short of cash", "Bank funding is a little tight",
        "Stress in overnight bank lending is how 2008 and the 2019 repo spike started.", "Overnight bank funding"),
    "Commercial paper spread": ("funding", "fast", "Short-term lenders are hoarding cash", "Short-term lending is tightening",
        "Companies use commercial paper to make payroll. It froze in 2008 and 2020.", "Commercial paper"),
    "High-yield bond spread": ("credit", "fast", "Junk bonds are selling off", "Junk bonds are wobbling",
        "When risky companies can't borrow cheaply, layoffs and defaults follow. The most reliable crash tell.", "Junk-bond spread"),
    "Investment-grade spread": ("credit", "fast", "Even blue-chip debt is under stress", "Blue-chip debt is wobbling",
        "Stress reaching the strongest companies means it is spreading.", "Blue-chip bond spread"),
    "CCC junk spread": ("credit", "fast", "The weakest companies are struggling to borrow", "The weakest companies are under strain",
        "Cracks show first in the lowest-rated debt. If it spreads to junk bonds overall, that is a crisis signal.", "CCC (weakest) bonds"),
    "CCC vs high-yield ratio": ("credit", "fast", "Stress is piling up at the weakest borrowers", "Stress is building at the weakest borrowers",
        "Cracks show first in the lowest-rated debt. If it spreads to junk bonds overall, that is a crisis signal.", "CCC vs junk ratio"),
    "Excess bond premium": ("credit", "fast", "Bond investors are scared", "Bond investors are getting nervous",
        "Fear beyond what defaults justify. One of the best recession predictors.", "Bond fear premium"),
    "Banks tightening business loans": ("lending", "fast", "Banks are cutting off business credit", "Banks are pulling back on business loans",
        "When banks tighten, hiring and spending slow a few quarters later.", "Bank business lending"),
    "Banks tightening credit cards": ("lending", "fast", "Banks are cutting consumer credit", "Banks are tightening on credit cards",
        "Less credit for households means less spending ahead.", "Bank credit-card lending"),
    "Banks tightening CRE loans": ("lending", "fast", "Banks are cutting property loans", "Banks are tightening on property loans",
        "Commercial property lives on refinancing. Tight credit there hits regional banks.", "Bank property lending"),
    "Banks tightening auto loans": ("lending", "fast", "Banks are cutting car loans", "Banks are tightening on car loans",
        "Less credit for households means less spending ahead.", "Bank auto lending"),
    "Chicago Fed financial conditions": ("conditions", "fast", "Financial conditions are tight", "Financial conditions are tightening",
        "Sums up how easy it is to borrow, lend and raise money across the system.", "Financial conditions"),
    "St. Louis Fed stress index": ("conditions", "fast", "System-wide financial stress is high", "Financial stress is above normal",
        "A broad read of stress across rates, spreads and volatility.", "Financial stress index"),
    "NFCI risk component": ("conditions", "fast", "Funding and volatility risk is high", "Funding and volatility risk is rising",
        "The risk slice of the Chicago Fed index.", "Chicago Fed risk"),
    "NFCI credit component": ("conditions", "fast", "Credit conditions are tight", "Credit conditions are tightening",
        "The credit slice of the Chicago Fed index. Above 0 means tighter than normal.", "Chicago Fed credit conditions"),
    "NFCI leverage component": ("leverage", "slow", "Leverage is building", "Leverage is creeping up",
        "Borrowed money piling up makes the next drop worse.", "Leverage"),
    "VIX": ("fear", "fast", "Stock traders are scared", "Stock traders are getting nervous",
        "Under 20 is calm, 27+ is stress, 40+ is panic. Panic is usually where bottoms form, not where trouble starts.", "VIX (stock fear gauge)"),
    "VIX curve (1-mo vs 3-mo)": ("fear", "fast", "Traders are paying up for crash protection now", "Traders are buying near-term protection",
        "Short-term fear above longer-term fear often comes with, or just before, a selloff.", "VIX curve"),
    "Market breadth, 3-mo": ("fear", "fast", "A few giant stocks are carrying the market", "Fewer stocks are carrying the market",
        "Narrow rallies are fragile. When the leaders slip there is nothing underneath.", "Market breadth"),
    "Broad dollar, 3-mo change": ("dollar", "fast", "The dollar is surging", "The dollar is climbing",
        "A fast-rising dollar squeezes everyone who borrowed in dollars, worldwide.", "Dollar, 3-mo move"),
    "Brent crude": ("energy", "fast", "Oil is expensive", "Oil is elevated",
        "Pricey oil feeds inflation and keeps the Fed from cutting.", "Oil"),
    "OECD leading indicator": ("growth", "fast", "The economy's leading signals are falling", "The economy is slowing",
        "Leading indicators turn before the economy does.", "Leading indicator"),
    "Philly Fed new orders": ("growth", "fast", "Factory orders are shrinking", "Factory orders are soft",
        "New orders are the earliest read on business activity.", "Philly factory orders"),
    "NY Fed new orders": ("growth", "fast", "Factory orders are shrinking", "Factory orders are soft",
        "New orders are the earliest read on business activity.", "NY factory orders"),
    "Building permits, 1 yr": ("growth", "fast", "Housing is rolling over", "Housing is slowing",
        "Housing usually turns before the rest of the economy.", "Building permits"),
    "Sahm rule": ("labor", "fast", "Unemployment is rising like a recession", "Unemployment is creeping up",
        "0.5 or higher has marked every recession since 1970.", "Sahm rule"),
    "Initial jobless claims": ("labor", "fast", "Layoffs are rising", "Layoffs are ticking up",
        "Weekly layoffs are the fastest read on the job market.", "Jobless claims"),
    "Continuing claims": ("labor", "fast", "Laid-off workers can't find new jobs", "Finding a new job is getting harder",
        "Rising continuing claims mean hiring has slowed.", "Continuing claims"),
    "U-6 underemployment": ("labor", "fast", "Underemployment is high", "Underemployment is rising",
        "The broadest measure of slack in the job market.", "Underemployment"),
    "Personal savings rate": ("households", "fast", "Households are out of cushion", "Households' cushion is thin",
        "With little saved, a job loss turns straight into missed payments.", "Savings rate"),
    "Credit card delinquency": ("households", "fast", "Households are falling behind on cards", "Card payments are slipping",
        "Late payments are the first sign of household strain.", "Card delinquencies"),
    "CPI, 6-mo annualized": ("inflation", "fast", "Inflation is running hot", "Inflation is sticky",
        "Hot inflation stops the Fed from coming to the rescue.", "Inflation (CPI)"),
    "10-yr breakeven inflation": ("inflation", "fast", "Bonds expect high inflation", "Inflation expectations are rising",
        "If investors expect inflation, they demand higher rates.", "Inflation expectations"),
    "Foreign central banks' Treasuries, 3-mo": ("foreign", "fast", "Foreign central banks are dumping Treasuries", "Foreign central banks are trimming Treasuries",
        "When the world stops buying US debt, rates and the dollar have to adjust. Gromen's core thesis.", "Foreign Treasury holdings"),
    "Bank deposits, 3-mo": ("banks", "fast", "Money is leaving the banks", "Bank deposits are shrinking",
        "Deposit flight is how bank runs start. It was the first sign in March 2023.", "Bank deposits"),
    "Fed discount window loans": ("banks", "fast", "Banks are borrowing from the Fed in size", "Banks are leaning on the Fed",
        "Banks only use the discount window when they can't get cash elsewhere.", "Discount window"),
    "Chinese yuan, 3-mo change": ("china", "fast", "China is letting the yuan fall fast", "The yuan is weakening",
        "A yuan devaluation exports deflation and stress worldwide, as in August 2015.", "Yuan"),
    "GDPNow, this quarter": ("growth", "fast", "The economy is shrinking right now", "Growth is stalling",
        "This is the real-time estimate of GDP, not a forecast. Below 0 means a recession may already be here.", "GDPNow"),
    "Euro area stress (ECB CISS)": ("europe", "fast", "Europe is in financial stress", "Stress is rising in Europe",
        "The ECB's own crisis gauge. A European break would hit US banks and markets through the dollar.", "Euro stress index"),
    "France stress (ECB CISS)": ("europe", "fast", "France is in financial stress", "Stress is rising in France",
        "France is the likeliest weak link in Europe this cycle: big deficits and political gridlock.", "France stress index"),
    "France vs Germany 10-yr spread": ("europe", "fast", "Investors are fleeing French debt", "French debt is under pressure",
        "When investors demand much more to hold French bonds than German ones, they fear a debt crisis.", "France-Germany spread"),
    "Italy vs Germany 10-yr spread": ("europe", "fast", "Italy's debt is under attack", "Italian debt is under pressure",
        "This spread was the center of the 2011 euro crisis.", "Italy-Germany spread"),
    "Euro vs dollar, 3-mo": ("europe", "fast", "The euro is sliding against the dollar", "The euro is weakening",
        "A strong dollar squeezes Europe's dollar borrowers. That's how US stress reaches Europe.", "Euro vs dollar"),
    "Small-bank deposits, 3-mo": ("banks", "fast", "Money is leaving smaller banks", "Small-bank deposits are shrinking",
        "In 2023 the run hit small and regional banks first.", "Small-bank deposits"),
    "Regional banks vs S&P, 3-mo": ("banks", "fast", "Regional banks are breaking down", "Regional banks are lagging",
        "The market usually prices loan losses before banks report them.", "Regional banks vs S&P"),
    "Bank loan charge-offs": ("banks", "fast", "Bank loan losses are surging", "Bank loan losses are rising",
        "Write-offs are defaults showing up in bank results.", "Loan charge-offs"),
    "Business loan delinquency": ("banks", "fast", "Businesses are falling behind on loans", "Business loans are slipping",
        "Late business loans are the bank-side read on the borrowers private credit also lends to.", "Business loan delinquency"),
    "Home prices, 1 yr (Case-Shiller)": ("housing", "fast", "Home prices are falling", "Home prices have stalled",
        "Housing is most families' biggest asset. Falling prices squeeze spending, especially at the top of the K.", "Home prices"),
    "Listing prices, 1 yr (Realtor.com)": ("housing", "fast", "Asking prices are dropping", "Asking prices are slipping",
        "Asking prices lead the official home price data by a couple of months.", "Listing prices"),
    "Price-cut share of listings, 1-yr change": ("housing", "fast", "Sellers are slashing prices", "More sellers are cutting prices",
        "Price cuts are the first sign sellers are giving in.", "Price cuts"),
    "Homes for sale, 1 yr": ("housing", "fast", "Unsold homes are piling up", "Housing inventory is building",
        "Inventory piling up is how price declines start.", "Homes for sale"),
    "New homes for sale, months' supply": ("housing", "fast", "Builders are stuck with unsold homes", "Builders' inventory is high",
        "Builders cut prices and construction when this runs high. It hit 12 months in 2008-09.", "New-home supply"),
    "30-yr mortgage rate": ("housing", "fast", "Mortgage rates are crushing affordability", "Mortgage rates are high",
        "Higher rates shrink what buyers can pay.", "Mortgage rate"),
    "Emerging-market corporate spread": ("global", "fast", "Emerging markets are cracking", "Emerging markets are under strain",
        "Weaker countries crack first when the dollar is strong. Their defaults come back to US and European lenders.", "EM spread"),
    "European natural gas (TTF)": ("europe", "fast", "Europe is in an energy crunch", "European energy prices are rising",
        "Expensive gas hits Europe's industry and budgets, France and Germany hardest.", "Euro gas"),
    "Global food prices, 1 yr": ("global", "fast", "World food prices are spiking", "World food prices are rising",
        "Food spikes drive inflation and unrest in poorer countries.", "Food prices"),
    "Strategic Petroleum Reserve": ("energy", "slow", "", "", "", "emergency oil reserve {v}"),
    "ISM manufacturing PMI": ("growth", "fast", "Factories are contracting", "Factory activity is stalling",
        "The ISM survey of purchasing managers is the market's favorite read on the real economy.", "ISM manufacturing"),
    "ISM manufacturing new orders": ("growth", "fast", "Factory orders are drying up", "Factory orders are slowing",
        "New orders lead production by a few months.", "ISM new orders"),
    "ISM services PMI": ("growth", "fast", "The service economy is contracting", "Services are stalling",
        "Services are most of the economy. A sub-50 reading is rare outside recessions.", "ISM services"),
    "Construction spending, 1 yr": ("construction", "fast", "Construction is shrinking", "Construction is stalling",
        "Construction drives jobs, materials and trucking. When it turns, the slowdown spreads.", "Construction spending"),
    "Home building spending, 1 yr": ("construction", "fast", "Home building is falling", "Home building is slowing",
        "Residential construction usually turns first in a downturn.", "Home building"),
    "Business building spending, 1 yr": ("construction", "fast", "Business construction is falling", "Business construction is slowing",
        "Data centers have been masking weakness in offices, stores and warehouses.", "Business building"),
    "Housing starts, 1 yr": ("construction", "fast", "Housing starts are dropping", "Housing starts are slowing",
        "Fewer starts means fewer construction jobs in the months ahead.", "Housing starts"),
    "Construction jobs, 6-mo": ("construction", "fast", "Construction jobs are being cut", "Construction hiring has stalled",
        "Builders cut crews early in a slowdown.", "Construction jobs"),
    "Truck tonnage, 1 yr": ("freight", "fast", "Trucking volumes are falling", "Trucking volumes are soft",
        "Freight falls before the rest of the economy.", "Truck tonnage"),
    "Cass freight shipments, 1 yr": ("freight", "fast", "Freight shipments are shrinking", "Freight shipments are soft",
        "A long-running recession tell.", "Cass freight"),
    "Trucking jobs, 1 yr": ("freight", "fast", "Trucking jobs are being cut", "Trucking jobs are slipping",
        "Trucking layoffs follow freight volumes.", "Trucking jobs"),
    "Federal interest / receipts": ("fiscal", "slow", "", "", "", "interest eats {v} of tax revenue"),
    "Federal deficit, % of GDP": ("fiscal", "slow", "", "", "", "deficit {v} of GDP"),
    "Federal debt, % of GDP": ("fiscal", "slow", "", "", "", "federal debt {v} of GDP"),
}
THEME_ORDER = ["dollar", "credit", "funding", "banks", "europe", "foreign", "housing", "construction", "freight", "global", "fear", "rates", "japan", "china", "fed", "labor", "lending", "conditions",
               "curve", "growth", "households", "inflation", "energy", "leverage", "fiscal"]

def briefing(d):
    reg = d["regime"]; core = d["core"]; gauges = d["gauges"]
    nrw = sum(1 for x in d["rwatch"] if x[1]); nrwp = sum(1 for x in d["rwatch_prev"] if x[1])
    pts = lambda s: 2 if s == R else 1 if s == Y else 0
    p_now, p_then = sum(pts(l["st"]) for l in core), sum(pts(l["prev"]) for l in core)
    score_now, score_then = p_now + nrw, p_then + nrwp

    # ---- verdict
    if d["capitulation"]: head = "Panic selling is here. Historically the best time to start buying, in stages."
    elif reg == "RED" and nrw >= 4: head = "Danger. Financial stress is high and recession signals are clustering."
    elif reg == "RED": head = "Danger. Markets are under real stress, though the economy hasn't cracked yet."
    elif reg == "YELLOW" and nrw >= 4: head = "Caution, leaning danger. Markets are stressed and recession signals are piling up."
    elif reg == "YELLOW" and nrw >= 2: head = "Caution. Markets are stressed and the economy is starting to slow."
    elif reg == "YELLOW": head = "Caution. Stress is building in markets, but the economy is still holding up."
    elif reg == "GREEN" and nrw >= 2: head = "Mostly healthy, but early recession warnings are flickering."
    elif reg == "GREEN": head = "All clear. Markets and the economy look healthy."
    else: head = "Not enough data yet to judge."
    trend = ("worse", "&#9650; Worse than a month ago") if score_now > score_then else \
            ("better", "&#9660; Better than a month ago") if score_now < score_then else ("flat", "About the same as a month ago")

    # ---- what to do
    todo = []
    if d["capitulation"]: todo.append(("Stocks", "Start buying in thirds, quality first. Keep the rest for lower prices."))
    elif reg == "GREEN": todo.append(("Stocks", "Stay invested. Buy dips in names that are in uptrends, at full planned size."))
    elif reg == "YELLOW": todo.append(("Stocks", "Hold what you own. Put new money in slowly: 1/3 size, in stages, only where your watchlist says so."))
    elif reg == "RED": todo.append(("Stocks", "Protect capital. No new stock buys until “Blood in the streets” turns on."))
    bs = d["bottoms"]
    if bs:
        conf = [b["name"] for b in bs if b["st"] == G]
        part = [b["name"] for b in bs if b["st"] == Y]
        if conf: txt = f"Bottom confirmed in {join_names(conf)}. Buy in size."
        elif part: txt = f"{join_names(part)} {'is' if len(part) == 1 else 'are'} bottoming. A 1/3 starter position at most."
        else:
            best = max(bs, key=lambda b: b["n"])
            txt = f"No bottom yet (closest: {best['name']}, {best['n']} of 6 checks). Hold what you have; don't buy in size."
        if d["lstate"] == "Falling" and not conf: txt += " Liquidity is falling, which tends to weigh on them."
        todo.append(("Gold, silver, Bitcoin", txt))
    if d["capitulation"]: todo.append(("Cash", "Start putting dry powder to work, in stages."))
    elif reg in ("YELLOW", "RED"): todo.append(("Cash", "Keep dry powder in T-bills or a money market fund for when the panic comes."))
    else: todo.append(("Cash", "Normal cash reserve is fine."))

    # ---- candidates: every caution flag, scored
    fo = (d.get("fedodds") or [None])[0]
    cands = []
    for l in core:
        if l["st"] not in (R, Y): continue
        th, sp, rt, yt, why, lab = PLAIN["light:" + l["key"]]
        worse = pts(l["st"]) > pts(l["prev"])
        if l["key"] == "fed" and fo:
            ph = fo["odds"].get("hike25", 0) + fo["odds"].get("hike_big", 0)
            if ph >= 0.5: why += f" Markets see a {ph:.0%} chance of a hike on {fo['label']}."
        cands.append(dict(theme=th, score=(100 if l["st"] == R else 45) + (15 if worse else 0), st=l["st"],
                          title=rt if l["st"] == R else yt, val=f'{l["value"]} \xb7 {l["detail"]}', why=why,
                          href=f'#light-{l["key"]}', short=f'{lab} {l["value"]}'))
    trips, slow = [], []
    for g in gauges:
        info = PLAIN.get(g["name"])
        if not info: continue
        th, sp, rt, yt, why, lab = info
        vt = g.get("vtext") or fmt(g["v"], g["unit"])
        if sp == "slow":
            if g["st"] == R: slow.append(lab.format(v=vt) if "{v}" in lab else f"{lab} {vt}")
            continue
        if g["st"] not in (R, Y): continue
        prox = None
        if num(g.get("y"), g.get("r"), g.get("v")) and g["r"] != g["y"]:
            prox = max(0.0, min(1.0, (g["v"] - g["y"]) / (g["r"] - g["y"])))
        sc = (70 if g["st"] == R else 30) + (15 if g["worse"] else 0) + (20 * prox if g["st"] == Y and prox else 0)
        cands.append(dict(theme=th, score=sc, st=g["st"], title=rt if g["st"] == R else yt,
                          val=vt + (f' \xb7 red at {fmt(g["r"], g["unit"])}' if g["st"] == Y and num(g.get("r")) else ""),
                          why=why, href=f'#g-{slug(g["name"])}', short=f"{lab} {vt}"))
        if g["st"] == Y and prox is not None and prox >= 0.6:
            du = "pts" if g["unit"] in ("%", "net %", "pts") else g["unit"]
            mv = (fmt(g["d"], du, True) + (" pts" if du == "pts" else "") + " in 1 mo") if num(g["d"]) else ""
            still = not num(g["d"]) or abs(g["d"]) < 0.02 * abs(g["r"] - g["y"])
            trips.append(dict(lab=lab, now=vt, red=fmt(g["r"], g["unit"]), p=prox, worse=None if still else g["worse"], mv="" if still else mv, href=f'#g-{slug(g["name"])}'))
    if nrw >= 2:
        cands.append(dict(theme="growth", score=60 + 15 * (nrw >= 4) + (15 if nrw > nrwp else 0), st=R if nrw >= 4 else Y,
                          title="Recession signals are clustering" if nrw >= 4 else "Some recession warnings are lit",
                          val=f"{nrw} of 8 lit ({nrwp} a month ago)", why="One signal means little. Several at once has preceded past recessions.",
                          href="#recession", short=f"{nrw} of 8 recession signals"))
    if d["lstate"] in ("Falling", "Rolling over"):
        cands.append(dict(theme="liquidity", score=40 if d["lstate"] == "Falling" else 25, st=R if d["lstate"] == "Falling" else Y,
                          title="Global liquidity is draining" if d["lstate"] == "Falling" else "Global liquidity is rolling over",
                          val="Liquidity: " + d["lstate"], why="Michael Howell's work: liquidity leads Bitcoin by about 3 months, and gold and silver too.",
                          href="#liq", short="Liquidity " + d["lstate"].lower()))
    order = {t: i for i, t in enumerate(THEME_ORDER + ["liquidity"])}
    cands.sort(key=lambda c: (-c["score"], order.get(c["theme"], 99)))
    top, seen = [], {}
    for c in cands:
        if c["theme"] in seen:
            w = seen[c["theme"]]
            if len(w.setdefault("also", [])) < 2 and c["short"] not in w["also"]: w["also"].append(c["short"])
            continue
        if len(top) < 3:
            seen[c["theme"]] = c; top.append(c)
    n_other = len({c["theme"] for c in cands}) - len(top)
    trips.sort(key=lambda x: -x["p"])

    # ---- still holding up
    gi = {g["name"]: g for g in gauges}; li = {l["key"]: l for l in core}
    ok = []
    def gok(name, title):
        g = gi.get(name)
        if g and g["st"] == G: ok.append((title, g.get("vtext") or fmt(g["v"], g["unit"]), f'#g-{slug(name)}'))
    if nrw == 0: ok.append(("No recession signals lit", "0 of 8", "#recession"))
    elif nrw == 1: ok.append(("Only 1 of 8 recession signals lit", "1 of 8", "#recession"))
    gok("Initial jobless claims", "Layoffs are still low")
    gok("High-yield bond spread", "The broad junk-bond market is calm")
    gok("Chicago Fed financial conditions", "Overall borrowing conditions are still easy")
    if li.get("japan", {}).get("st") == G: ok.append(("No yen-carry unwind", li["japan"]["value"], "#light-japan"))
    if li.get("funding", {}).get("st") == G: ok.append(("Banks have plenty of cash", li["funding"]["value"], "#light-funding"))
    gok("CPI, 6-mo annualized", "Inflation is under control")
    if d["lstate"] == "Rising": ok.append(("Global liquidity is rising", "Rising", "#liq"))
    return dict(head=head, trend=trend, todo=todo, top=top, n_other=n_other, trips=trips[:4], ok=ok[:3], slow=slow)

def join_names(xs):
    return xs[0] if len(xs) == 1 else ", ".join(xs[:-1]) + " and " + xs[-1]

def slug(s):
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")

def briefing_html(b, tone):
    E = html.escape
    todo = "".join(f'<li><b>{E(k)}</b><span>{E(v)}</span></li>' for k, v in b["todo"])
    top = "".join(f'''<li class="s-{TONE[c["st"]]}"><a href="{c["href"]}"><span class="bn">{i}</span><div>
<b>{E(c["title"])}</b><span class="bv">{E(c["val"])}</span><p>{E(c["why"])}</p>{f'<small>Also: {E(" · ".join(c["also"]))}</small>' if c.get("also") else ""}</div></a></li>'''
                  for i, c in enumerate(b["top"], 1))
    if not top: top = '<li class="s-green"><div><b>Nothing is flashing.</b><p>No crisis light or fast-moving gauge is in caution or stress.</p></div></li>'
    more = f'<p class="fine muted">{b["n_other"]} more caution area{"s" if b["n_other"] != 1 else ""} below. Tap any item to jump to it.</p>' if b["n_other"] > 0 else '<p class="fine muted">Tap any item to jump to it.</p>'
    trips = "".join(f'''<li><a href="{t["href"]}"><div class="tt"><b>{E(t["lab"])}</b><span>{E(t["now"])} now &middot; red at {E(t["red"])}</span></div>
<div class="trb"><i style="width:{t["p"]*100:.0f}%"></i></div>
<small class="{"worse" if t["worse"] else "better" if t["worse"] is False else "flat"}">{"&#9650; Heading toward red" if t["worse"] else "&#9660; Easing" if t["worse"] is False else "No change in a month"}{f" ({E(t['mv'])})" if t["mv"] else ""} &middot; {t["p"]*100:.0f}% of the way from caution to red</small></a></li>''' for t in b["trips"])
    ok = "".join(f'<li><a href="{h}"><b>{E(t)}</b><span>{E(v)}</span></a></li>' for t, v, h in b["ok"])
    slow = (f'<p class="slowb"><b>Slow-burn backdrop</b> (years, not weeks): {E("; ".join(b["slow"]))}. These explain why the long-run picture is fragile, '
            'but they don\'t time a crash, so expect them to stay red. Judge timing by the items above.</p>') if b["slow"] else ""
    return f'''<section class="wrap bl" id="bottomline"><h2>Bottom line</h2>
<div class="blh s-{tone}"><b>{E(b["head"])}</b><span class="arr {b["trend"][0]}">{b["trend"][1]}</span></div>
{b.get("chart", "")}
<h3>What to do now</h3><ul class="todo">{todo}</ul>
<h3>What matters most right now</h3><ol class="top3">{top}</ol>{more}
{f'<h3>Closest to turning red</h3><ul class="trip">{trips}</ul>' if trips else ""}
{f'<h3>Still holding up</h3><ul class="okl">{ok}</ul>' if ok else ""}
{slow}
<details class="howto"><summary>How to read this page in 30 seconds</summary><ol>
<li><b>Banner color</b> is the overall call: green healthy, yellow caution, red stress. It comes from the six crisis lights only.</li>
<li><b>Bottom line</b> (this box) tells you what matters and what to do. Most days you can stop here.</li>
<li><b>What changed</b> tells you if things are getting better or worse since your last visit.</li>
<li>Only dig into a section when something here points you to it. A red gauge on its own is not an alarm; red lights clustering and getting worse is.</li></ol></details>
</section>'''

# =========================================================================== live markets (loads in the browser, not in the hourly build)
# TradingView's free widget. Broker quotes (FOREXCOM, OANDA), forex and crypto stream live and trade nearly 24 hours,
# so overnight the index rows show where futures are pointing. Exchange feeds (VIX, 10-yr, oil) may run ~15 min behind.
LIVE_GROUPS = [
    ("Stocks", [("FOREXCOM:SPXUSD", "S&P 500"), ("FOREXCOM:NSXUSD", "Nasdaq 100"), ("FOREXCOM:DJI", "Dow"),
                ("FOREXCOM:US2000", "Russell 2000"), ("CAPITALCOM:VIX", "VIX (fear)")]),
    ("Hard assets", [("OANDA:XAUUSD", "Gold"), ("OANDA:XAGUSD", "Silver"), ("BITSTAMP:BTCUSD", "Bitcoin"), ("TVC:UKOIL", "Brent oil")]),
    ("Rates & dollar", [("PYTH:US10Y", "10-yr yield"), ("CAPITALCOM:DXY", "Dollar index"), ("FX:USDJPY", "Dollar / yen")]),
]
LIVE_HTML = """<details class="live wrap" id="live" open><summary><span class="ldot"></span>Live markets<small>updates every few seconds</small></summary>
<div class="tradingview-widget-container" id="tvq"><div class="tradingview-widget-container__widget"></div></div>
<p class="fine muted">Index rows are live broker prices that trade almost 24 hours, so overnight and premarket they show where futures are pointing. VIX, 10-yr and oil may lag about 15 minutes. Live prices: TradingView.</p>
</details>
<script>(function(){
  var det=document.getElementById('live');
  try{ if(localStorage.getItem('sh_live')==='0') det.open=false; }catch(e){}
  var cfg=%CFG%, done=false;
  function load(){
    if(done||!det.open) return; done=true;
    cfg.colorTheme=(window.matchMedia&&matchMedia('(prefers-color-scheme: dark)').matches)?'dark':'light';
    var s=document.createElement('script'); s.async=true; s.type='text/javascript';
    s.src='https://s3.tradingview.com/external-embedding/embed-widget-market-overview.js';
    s.text=JSON.stringify(cfg); document.getElementById('tvq').appendChild(s);
  }
  det.addEventListener('toggle',function(){ try{localStorage.setItem('sh_live',det.open?'1':'0');}catch(e){} load(); });
  load();
})();</script>"""
LIVE_HTML = LIVE_HTML.replace("%CFG%", json.dumps({
    "width": "100%", "height": 400, "isTransparent": True, "showSymbolLogo": False, "showChart": False,
    "showFloatingTooltip": False, "dateRange": "1D", "locale": "en",
    "tabs": [{"title": g, "originalTitle": g, "symbols": [{"s": s_, "d": n_} for s_, n_ in syms]} for g, syms in LIVE_GROUPS]}))
LIVE_CSS = """
.live{margin:10px auto 0;width:calc(100% - 16px);max-width:744px;padding-top:6px;padding-bottom:8px;border-radius:14px}
.live summary{list-style:none;cursor:pointer;display:flex;align-items:center;gap:8px;font-weight:700;font-size:15px;padding:6px 0}
.live summary::-webkit-details-marker{display:none}
.live summary small{font-weight:500;font-size:12px;color:var(--mut)}
.live summary::after{content:"Hide";margin-left:auto;font-size:12.5px;font-weight:600;color:var(--mut)}
.live:not([open]) summary::after{content:"Show"}
.ldot{width:8px;height:8px;border-radius:50%;background:var(--g);box-shadow:0 0 0 3px var(--gbg);animation:lp 2s infinite}
@keyframes lp{50%{opacity:.35}}
#tvq{height:400px;border-radius:12px;overflow:hidden;background:var(--card)}
"""

WSORT_BAR = """<div class="wsort" id="wsort"><span>Sort</span><button data-k="i">List order</button><button data-k="day">Day %</button><button data-k="m1">Month %</button></div>"""
def watch_groups_html(watch, wgroups):
    if not wgroups: return ""
    if len(wgroups) == 1 and wgroups[0][0] == "Other":     # no groups set up: plain list, as before
        return f'<div class="wlist">{"".join(wgroups[0][1])}</div>'
    out = []
    for g, rows in wgroups:
        ws = [w for w in watch if w.get("grp", "Other") == g and w["ok"]]
        dd = [w["day"] for w in ws if num(w.get("day"))]; mm = [w["m1"] for w in ws if num(w.get("m1"))]
        avd = sum(dd) / len(dd) if dd else None; avm = sum(mm) / len(mm) if mm else None
        tones = [w["tone"] for w in ws]
        chips = "".join(f'<span class="gc s-{k}">{tones.count(k)}</span>' for k in ("red", "yellow", "green") if tones.count(k))
        stat = (f'<span class="{chg_class(avd)}">{pct(avd)} day</span> &middot; <span class="{chg_class(avm)}">{pct(avm)} 1 mo</span>'
                if num(avd, avm) else "")
        out.append(f'''<details class="wgrp" data-g="{E(slug(g))}" open><summary><b>{E(g)}</b><span class="wgn">{len(rows)} &middot; avg {stat}</span>
<span class="gcs">{chips}</span></summary><div class="wlist">{"".join(rows)}</div></details>''')
    return "".join(out)

WSORT_JS = """<script>(function(){
  var boxes=[].slice.call(document.querySelectorAll('#watch .wlist')), bar=document.getElementById('wsort'); if(!boxes.length||!bar) return;
  var st={k:'i',dir:-1}; try{ var sv=JSON.parse(localStorage.getItem('sh_wsort')||'null'); if(sv&&sv.k) st=sv; }catch(e){}
  function val(r,k){ var v=r.getAttribute('data-'+k); return v===null||v===''?null:parseFloat(v); }
  function apply(){
    boxes.forEach(function(box){
    var rows=[].slice.call(box.children);
    rows.sort(function(a,b){
      if(st.k==='i') return val(a,'i')-val(b,'i');
      var x=val(a,st.k), y=val(b,st.k);
      if(x===null&&y===null) return val(a,'i')-val(b,'i'); if(x===null) return 1; if(y===null) return -1;
      return st.dir<0 ? y-x : x-y;
    });
    rows.forEach(function(r){ box.appendChild(r); });
    });
    [].forEach.call(bar.querySelectorAll('button'),function(b){
      var on=b.getAttribute('data-k')===st.k; b.classList.toggle('on',on);
      var base=b.textContent.replace(/ [\u25B2\u25BC]$/,''); b.textContent=base+(on&&st.k!=='i'?(st.dir<0?' \u25BC':' \u25B2'):'');
      b.title=on&&st.k!=='i'?(st.dir<0?'Biggest gains first. Tap again for biggest losses first.':'Biggest losses first. Tap again for biggest gains first.'):'';
    });
    try{ localStorage.setItem('sh_wsort',JSON.stringify(st)); }catch(e){}
  }
  try{ var gs=JSON.parse(localStorage.getItem('sh_wgrp')||'{}')||{}; }catch(e){ var gs={}; }
  [].forEach.call(document.querySelectorAll('#watch details.wgrp'),function(x){ var k=x.getAttribute('data-g'); if(k in gs) x.open=!!gs[k];
    x.addEventListener('toggle',function(){ gs[k]=x.open; try{localStorage.setItem('sh_wgrp',JSON.stringify(gs));}catch(e){} }); });
  bar.addEventListener('click',function(e){
    var b=e.target.closest('button'); if(!b) return; var k=b.getAttribute('data-k');
    if(k===st.k&&k!=='i') st.dir=-st.dir; else { st.k=k; st.dir=-1; }
    apply();
  });
  apply();
})();</script>"""

SRC_LABEL = {"X:CISS_EA": "ECB CISS, euro area", "X:CISS_FR": "ECB CISS, France", "X:FRDE": "Stooq daily or FRED monthly 10-yr yields",
             "X:ITDE": "Stooq daily or FRED monthly 10-yr yields", "X:CNY": "Yahoo CNY=X (FRED DEXCHUS backup)", "X:EUR": "Yahoo EURUSD=X (FRED DEXUSEU backup)",
             "WMTSECL1": "FRED WMTSECL1 (NY Fed custody, weekly)", "DPSACBW027SBOG": "FRED DPSACBW027SBOG (weekly)",
             "WLCFLPCL": "FRED WLCFLPCL (Fed H.4.1, weekly)", "GDPNOW": "FRED GDPNOW (Atlanta Fed)",
             "X:SPR": "EIA weekly SPR stocks (WCSSTUS1)", "X:TTF": "Yahoo TTF=F (Dutch TTF front month)", "X:KRESPY": "Yahoo KRE / SPY",
             "X:PRICECUT": "FRED PRIREDCOUUS / ACTLISCOUUS (Realtor.com)",
             "X:ISM": "ISM Report On Business (ismworld.org), monthly", "X:ISMNO": "ISM Report On Business (ismworld.org), monthly",
             "X:ISMSVC": "ISM Services Report On Business (ismworld.org), monthly", "CSUSHPINSA": "FRED CSUSHPINSA (S&P Cotality Case-Shiller)"}

def selloff_read(S, P, core):
    """Is any selloff orderly (stocks down, plumbing calm) or disorderly (spreads, funding and fear blowing out)?"""
    def off(sym):
        p = P.get(sym) or {}
        return p["price"] / p["high52"] - 1 if num(p.get("price"), p.get("high52")) and p["high52"] else None
    spy, qqq = off("SPY"), off("QQQ")
    hy, hy1 = at(S["BAMLH0A0HYM2"], TODAY), at(S["BAMLH0A0HYM2"], TODAY - days(30))
    vix = at(S["VIXCLS"], TODAY)
    fund = next((l.get("held") or l["st"] for l in core if l["key"] == "funding"), N)
    if not num(spy, hy, hy1, vix): return None
    dhy = hy - hy1
    worst_dd = min(spy, qqq if num(qqq) else spy)
    trip = "It turns disorderly if junk spreads jump 0.75+ pts in a month, VIX tops 35, or the Funding light goes red."
    move = f'S&P {pct(spy)} and Nasdaq {pct(qqq) if num(qqq) else "n/a"} from their highs'
    if worst_dd > -0.05:
        return dict(st=G, title="No real selloff", text=f"{move}. Nothing to judge yet.")
    bad = [x for x, c in [(f"junk spreads +{dhy:.2f} pts in a month", dhy >= 0.75 or hy >= 5.5), (f"VIX {vix:.0f}", vix >= 35),
                          ("bank funding under stress", fund == R)] if c]
    if bad:
        return dict(st=R, title="Disorderly", text=f"{move}, and the plumbing is breaking: {', '.join(bad)}. This is how deflations turn into crashes.")
    warn = [x for x, c in [(f"junk spreads +{dhy:.2f} pts in a month", dhy >= 0.4), (f"VIX {vix:.0f}", vix >= 27),
                           ("bank funding a bit tight", fund == Y)] if c]
    if warn:
        return dict(st=Y, title="Orderly, but getting messy", text=f"{move}. Strain is showing: {', '.join(warn)}. {trip}")
    return dict(st=G, title="Orderly so far", text=f"{move}, but junk spreads moved only {dhy:+.2f} pts in a month, VIX is {vix:.0f} and bank funding is calm. "
                                                    f"That fits a controlled deflation, not a crash. {trip}")

def stress_history(S, P, core, regime):
    """Weekly crisis pressure for the last 12 months: points (red 2, yellow 1, of 12), regime, Fed moves."""
    out = []
    for k in range(52, -1, -1):
        t = TODAY - days(7 * k)
        if k == 0:
            ls = [dict(st=l.get("held") or l["st"]) for l in core]; reg = regime
        else:
            ls = [dict(st=fn(S, P, t)["st"]) for _, _, fn, _ in LIGHTS]; reg = regime_from(ls, S, t)
        pts = sum(2 if l["st"] == R else 1 if l["st"] == Y else 0 for l in ls)
        f0, f1 = at(S["DFF"], t), at(S["DFF"], t - days(7))
        ev = ("hike" if f0 - f1 >= 0.15 else "cut" if f0 - f1 <= -0.15 else "") if num(f0, f1) else ""
        out.append(dict(t=t, pts=pts, reg=reg, ev=ev))
    return out

def sell_html(x):
    if not x: return ""
    return (f'<div class="sell s-{TONE[x["st"]]}"><span class="sk">Orderly or disorderly?</span>'
            f'<b>{E(x["title"])}</b><p>{E(x["text"])}</p></div>')

def stress_chart(h):
    if not h: return ""
    W, H, top, base = 360, 112, 16, 86
    n = len(h); bw = W / n
    col = {"GREEN": "var(--g)", "YELLOW": "var(--y)", "RED": "var(--r)"}
    bars, marks, labels = [], [], []
    for i, p in enumerate(h):
        hh = max(3, p["pts"] / 12 * (base - top)); x = i * bw
        bars.append(f'<rect x="{x + 0.6:.1f}" y="{base - hh:.1f}" width="{bw - 1.2:.1f}" height="{hh:.1f}" rx="1.5" fill="{col.get(p["reg"], "var(--mut)")}" opacity="{1 if i == n - 1 else 0.85}"/>')
        if p["ev"]:
            cx = x + bw / 2; y0 = base - hh - 4
            pts_ = f"{cx-3.5:.1f},{y0:.1f} {cx+3.5:.1f},{y0:.1f} {cx:.1f},{y0-6:.1f}" if p["ev"] == "hike" else f"{cx-3.5:.1f},{y0-6:.1f} {cx+3.5:.1f},{y0-6:.1f} {cx:.1f},{y0:.1f}"
            marks.append(f'<polygon points="{pts_}" fill="var(--ink)"/>')
        if i == 0 or (p["t"].month != h[i - 1]["t"].month and p["t"].month in (1, 4, 7, 10) and i >= 5 and i <= n - 5):
            labels.append(f'<text x="{x:.1f}" y="{base + 16}" font-size="10" fill="var(--mut)">{p["t"].strftime("%b %y" if p["t"].month == 1 or i == 0 else "%b")}</text>')
    labels.append(f'<text x="{W}" y="{base + 16}" font-size="10" fill="var(--ink)" text-anchor="end" font-weight="700">Now</text>')
    peak = max(h, key=lambda p: (p["pts"], p["t"]))
    then, now = h[0], h[-1]
    word = {"GREEN": "green", "YELLOW": "yellow", "RED": "red"}
    cap = (f'A year ago: {then["pts"]} of 12, {word.get(then["reg"], "no data")}. '
           f'Peak: {peak["pts"]} on {peak["t"].strftime("%b %-d")}. Now: {now["pts"]}, {word.get(now["reg"], "no data")}.')
    has_ev = any(p["ev"] for p in h)
    return (f'<div class="shist"><div class="shh"><b>Crisis pressure, last 12 months</b><span>{E(cap)}</span></div>'
            f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="Weekly crisis pressure over the last 12 months">'
            f'<line x1="0" y1="{base + 0.5}" x2="{W}" y2="{base + 0.5}" stroke="var(--line)"/>{"".join(bars)}{"".join(marks)}{"".join(labels)}</svg>'
            f'<p class="fine muted">Each bar is a week. Taller = more crisis lights lit (red counts 2, yellow 1, out of 12). Color = the regime that week.'
            f'{" &#9650; Fed hike &#9660; Fed cut." if has_ev else ""}</p></div>')

# =========================================================================== collapsible sections
# Every section becomes a tap-to-open block whose header shows the name, a one-line summary and the section's
# stress color, so the whole page reads as a stack of colored headers when collapsed.
NEUTRAL_SECTIONS = {"changes", "calendar", "watch", "odds", "track"}   # informational, not a stress reading
CHIP_SECTIONS = {"gauges", "jobs", "main", "fed", "buildup", "liq", "triggers", "positioning"}
DEFAULT_OPEN = {"core", "bottomline"}

def _txt(x):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", x))).strip()

def _short(t, n=110):
    t = t.strip()
    if len(t) <= n: return t
    cut = t[:n].rsplit(" ", 1)[0].rstrip(",;:&middot·")
    return cut + "\u2026"

RANK = {"green": 0, "yellow": 1, "red": 2, "grey": -1}

def group_trend(gs, tone, tone0):
    """One line under a group name: which way it moved in the last month."""
    w = sum(1 for g in gs if g.get("mv") == "worse"); b = sum(1 for g in gs if g.get("mv") == "better")
    if RANK.get(tone, -1) > RANK.get(tone0, -1) >= 0: word, cls = f"Worsening, was {tone0}", "worse"
    elif 0 <= RANK.get(tone, -1) < RANK.get(tone0, -1): word, cls = f"Improving, was {tone0}", "better"
    elif w - b >= 2 or (w >= 1 and b == 0 and w >= len(gs) / 3): word, cls = "Worsening", "worse"
    elif b - w >= 2 or (b >= 1 and w == 0 and b >= len(gs) / 3): word, cls = "Improving", "better"
    else: word, cls = "Steady", "flat"
    arrow = {"worse": "&#9650;", "better": "&#9660;", "flat": "&#9644;"}[cls]
    cnts = " &middot; ".join(x for x in (f"{w} worse" if w else "", f"{b} better" if b else "") if x)
    return f'<small class="gtr {cls}">{arrow} {word}{(" &middot; " + cnts) if cnts else ""}</small>'

def trend_map(gauges):
    """Level x direction: bad and worsening / bad but improving / OK but slipping / OK and improving."""
    q = {"bw": [], "bb": [], "ow": [], "ob": []}
    for g in gauges:
        if g["st"] == N or g.get("mv") not in ("worse", "better"): continue
        k = ("b" if g["st"] in (R, Y) else "o") + ("w" if g["mv"] == "worse" else "b")
        q[k].append(g)
    flat = sum(1 for g in gauges if g["st"] != N and g.get("mv") not in ("worse", "better"))
    def box(k, title, tone):
        gs = sorted(q[k], key=lambda g: (g["st"] != R, g["name"]))
        cap = 99 if k == "bw" else 5                       # always list everything that's bad and getting worse
        names = "".join(f'<a href="#g-{slug(g["name"])}" class="tm-{TONE[g["st"]]}">{E(g["name"])}</a>' for g in gs[:cap])
        more = f'<span class="tmm">+{len(gs) - cap} more</span>' if len(gs) > cap else ""
        return f'<div class="tm s-{tone}"><div class="tmh"><b>{len(gs)}</b><span>{title}</span></div><div class="tml">{names}{more}</div></div>'
    return (f'<div class="tmap"><div class="tmt"><b>Trend map</b><span>Level vs last month\'s direction. Top left is what to worry about.</span></div>'
            f'<div class="tmg">{box("bw", "Bad and getting worse", "red")}{box("bb", "Bad but improving", "yellow")}'
            f'{box("ow", "OK but slipping", "yellow")}{box("ob", "OK and improving", "green")}</div>'
            f'<p class="fine muted">"Bad" = yellow or red today. {flat} gauges barely moved and aren\'t shown.</p></div>')

def group_tone(r, y, g):
    """Color for a gauge group: red takes 2+ reds or half the group; one red or a quarter yellow is yellow."""
    n = r + y + g
    if not n: return "grey"
    if r >= 2 or r / n >= 0.5: return "red"
    if r >= 1 or y / n >= 0.25: return "yellow"
    return "green"

def _tone_from_counts(r, y, g):
    n = r + y + g
    if not n: return "grey"
    if r >= max(2, 0.2 * n): return "red"
    if r >= 1 or y >= 0.25 * n: return "yellow"
    return "green"

def collapsify(body, sums):
    """sums: section id -> (tone or None, summary text or None). Falls back to the section's verdict line, then its rows."""
    def one(m):
        attrs, sid, inner = m.group(1), m.group(2), m.group(3)
        h2 = re.search(r"<h2[^>]*>(.*?)</h2>", inner[:800], re.S)
        if not h2: return m.group(0)
        title, rest = h2.group(1), inner[:h2.start()] + inner[h2.end():]
        tone, summ = sums.get(sid, (None, None))
        if summ is None or tone is None:
            v = re.search(r'<div class="verdict s-(\w+)"[^>]*>(.*?)</div>', rest, re.S)
            if v:
                tone, summ = tone or v.group(1), summ or _txt(v.group(2))
        pills = re.findall(r'class="pill s-(red|yellow|green)"', rest)
        cnt = {k: pills.count(k) for k in ("red", "yellow", "green")}
        if tone is None:
            tone = _tone_from_counts(cnt["red"], cnt["yellow"], cnt["green"]) if pills else "grey"
        if sid in NEUTRAL_SECTIONS: tone = "grey"
        chips = ""
        if sid in CHIP_SECTIONS and len(pills) >= 2:
            chips = "".join(f'<span class="gc s-{k}">{cnt[k]}</span>' for k in ("red", "yellow", "green") if cnt[k])
        sline = f'<span class="css">{E(_short(summ))}</span>' if summ else ""
        cls = re.sub(r'class="([^"]*)"', lambda c: f'class="{c.group(1)} csec"', attrs) if "class=" in attrs else attrs + ' class="csec"'
        return (f'<section{cls}><details class="cs s-{tone}" data-k="{sid}"{" open" if sid in DEFAULT_OPEN else ""}>'
                f'<summary class="csh"><span class="csb"></span><span class="csm"><h2>{title}</h2>'
                f'{sline}</span>'
                f'<span class="csc">{chips}</span><span class="csv" aria-hidden="true"></span></summary>'
                f'<div class="csbody">{rest}</div></details></section>')
    return re.sub(r'<section([^>]*\bid="([^"]+)"[^>]*)>(.*?)</section>', one, body, flags=re.S)

COLLAPSE_JS = """<script>(function(){
  var K='sh_open', st={}; try{ st=JSON.parse(localStorage.getItem(K)||'{}')||{}; }catch(e){}
  var all=[].slice.call(document.querySelectorAll('details.cs'));
  all.forEach(function(x){ var k=x.getAttribute('data-k'); if(k in st) x.open=!!st[k];
    x.addEventListener('toggle',function(){ st[k]=x.open; try{localStorage.setItem(K,JSON.stringify(st));}catch(e){} }); });
  function setAll(v){ all.forEach(function(x){ x.open=v; }); }
  var o=document.getElementById('csall'), c=document.getElementById('csnone');
  if(o) o.addEventListener('click',function(){ setAll(true); });
  if(c) c.addEventListener('click',function(){ setAll(false); });
})();</script>"""

COLLAPSE_CSS = """
.csec{padding-top:4px;padding-bottom:4px;border-bottom:0}
.cs{border-radius:14px;background:var(--cb);border:1px solid color-mix(in srgb,var(--c) 22%,transparent);overflow:hidden}
.cs.s-grey{background:var(--card);border-color:var(--line)}
.csh{list-style:none;cursor:pointer;display:flex;align-items:center;gap:10px;padding:12px 12px 12px 0;user-select:none}
.csh::-webkit-details-marker{display:none}
.csb{align-self:stretch;width:6px;border-radius:0 4px 4px 0;background:var(--c);flex:none}
.cs.s-grey .csb{background:var(--mut);opacity:.45}
.csm{flex:1;min-width:0;display:flex;flex-direction:column;gap:2px}
.csm h2{font-size:17.5px;margin:0;line-height:1.2;color:var(--ink)}
.css{font-size:13px;line-height:1.35;color:var(--c);font-weight:600}
.cs.s-grey .css{color:var(--mut);font-weight:500}
.csc{display:flex;gap:4px;flex:none}
.csc .gc{background:var(--bg);color:var(--c);border:1px solid color-mix(in srgb,var(--c) 40%,transparent)}
.csv{width:9px;height:9px;flex:none;margin-right:4px;border-right:2px solid var(--mut);border-bottom:2px solid var(--mut);transform:rotate(-45deg);transition:transform .2s}
.cs[open] .csv{transform:rotate(45deg)}
.csbody{padding:4px 14px 12px;background:var(--bg)}
.cs[open]>.csh{border-bottom:1px solid color-mix(in srgb,var(--c) 20%,transparent)}
.csall{display:flex;gap:6px;margin-left:auto}
.csall button{font:inherit;font-size:12px;font-weight:600;padding:4px 10px;border-radius:999px;border:1px solid var(--line);background:var(--card);color:var(--ink);cursor:pointer}
"""

def render(d):
    reg = d["regime"]; tone = TONE[reg]
    guide = {"GREEN": "Healthy. Buy dips in uptrends.", "YELLOW": "Stress building. Small, staged buys only.",
             "RED": "Stress high. Protect capital, keep dry powder.", "NO DATA": "Not enough data yet to judge."}[reg]
    deploy = {"GREEN": "Full planned size", "YELLOW": "1/3 size, in tranches", "RED": "None", "NO DATA": "Wait"}[reg]
    if d["capitulation"]: deploy = "1/3 size (capitulation)"
    rp = d["reds_prev"]; rn = d["reds"]
    trend_txt = ("worse than" if rn > rp else "better than" if rn < rp else "same as") + f" a month ago ({rp})"
    trend_cls = "worse" if rn > rp else "better" if rn < rp else "flat"
    regime_prev = d["calc_prev"]
    mv_ = []
    for l in d["core"]:
        if N in (l["prev"], l["st"]) or l["prev"] == l["st"]: continue
        wz = {(R, Y): 0, (R, G): 0, (Y, G): 0}.get((l["prev"], l["st"]), 1)
        mv_.append(f'<span style="white-space:nowrap">{E(SHORT[l["key"]])} {"&#9650; worse" if wz else "&#9660; better"}</span>')
    lights_move = ("Crisis lights vs a month ago: " + ", ".join(mv_) + ".") if mv_ else "Crisis lights unchanged vs a month ago."

    # ---------------- crisis core
    core = []
    for l in d["core"]:
        t = TONE[l["st"]]
        moved = {(R, Y): "better", (R, G): "better", (Y, G): "better", (G, Y): "worse", (G, R): "worse", (Y, R): "worse"}.get((l["prev"], l["st"]), "flat")
        if moved == "flat": was = '<span class="was flat">Unchanged from a month ago</span>'
        else: was = f'<span class="was {moved}">{"&#9650; Worse" if moved=="worse" else "&#9660; Better"}: was {TONE[l["prev"]]} a month ago</span>'
        core.append(f'''<details class="light s-{t}" id="light-{l["key"]}"><summary><div class="lt"><span class="lamp"></span>{E(l["name"])}</div>
<div class="lv">{E(l["value"])}</div><div class="ld">{E(l["detail"])}</div>{was}</summary><div class="lr">{E(l["rule"])}</div></details>''')

    # ---------------- recession watch
    rw, rwp = d["rwatch"], d["rwatch_prev"]
    nrw, nrwp = sum(1 for x in rw if x[1]), sum(1 for x in rwp if x[1])
    rw_tone = "red" if nrw >= 4 else "yellow" if nrw >= 2 else "green"
    rw_word = "High recession risk: signals clustering" if nrw >= 4 else "Watch: some warning signs" if nrw >= 2 else "Low recession risk"
    rw_trend = f"&#9650; up from {nrwp} a month ago" if nrw > nrwp else f"&#9660; down from {nrwp} a month ago" if nrw < nrwp else "same as a month ago"
    rw_cls = "worse" if nrw > nrwp else "better" if nrw < nrwp else "flat"
    nnear = sum(1 for x in rw if x[3])
    rw_items = "".join(f'''<li class="{"lit" if lit else "near" if near else "ok"}"><span class="rl"></span><div><b>{E(n)}</b><span class="rst">{"Lit" if lit else "Close" if near else "Clear"}</span>
<small>{E(r)}</small><small class="rrule">{E(rule)}</small></div></li>''' for n, lit, r, near, rule in rw)

    # ---------------- market odds
    ow = d.get("odds_week", {}) or {}
    def wchg(key, v, bad_up=True):
        pv = ow.get(key)
        if not isinstance(pv, float) or not num(v): return ""
        dd = v - pv
        if abs(dd) < 0.005: return '<span class="arr flat">&#9644; flat vs 1 wk</span>'
        worse = (dd > 0) if bad_up else (dd < 0)
        return f'<span class="arr {"worse" if worse else "better"}">{"&#9650;" if dd > 0 else "&#9660;"} {abs(dd)*100:.0f} pts vs 1 wk</span>'
    odds_html = ""
    fo = d.get("fedodds") or []
    if fo:
        m0 = fo[0]; order = [("hike_big", "Hike more than 25 bp", "red"), ("hike25", "Hike 25 bp", "yellow"), ("hold", "Hold", "grey"),
                             ("cut25", "Cut 25 bp", "green"), ("cut_big", "Cut more than 25 bp", "green")]
        bars = "".join(f'''<li class="s-{tone}"><span>{E(nm)}</span><div class="track"><i style="width:{max(1, m0["odds"].get(k, 0)*100):.1f}%"></i></div><b>{m0["odds"].get(k, 0)*100:.0f}%</b></li>'''
                       for k, nm, tone in order if m0["odds"].get(k, 0) >= 0.005 or k in ("hike25", "hold", "cut25"))
        later = "".join(f'''<li><b>{E(m["label"])}</b><span>hike {(m["odds"].get("hike25",0)+m["odds"].get("hike_big",0))*100:.0f}% &middot; hold {m["odds"].get("hold",0)*100:.0f}% &middot; cut {(m["odds"].get("cut25",0)+m["odds"].get("cut_big",0))*100:.0f}%</span></li>''' for m in fo[1:])
        hk = m0["odds"].get("hike25", 0) + m0["odds"].get("hike_big", 0)
        odds_html += f'''<div class="odd"><div class="djh"><b>Next Fed meeting: {E(m0["label"])}</b>{wchg("fed0:hike", hk)}</div>
<ul class="obars">{bars}</ul>{f'<ul class="olater">{later}</ul>' if later else ''}
<p class="muted fine">Kalshi (CFTC-regulated), mid of bid and ask. A rising chance of a hike is colored as worse.</p></div>'''
    GOODW = ("normal", "reopen", "ceasefire", "peace", "deal", "agreement", "avoid")
    def pm_row(pm):
        q = (pm["question"] or "").lower(); yes_good = any(w in q for w in GOODW); pv = pm["p"]
        bad = (1 - pv) if yes_good else pv
        tone = "red" if bad >= 0.5 else "yellow" if bad >= 0.25 else "grey"
        return f'''<li><div><b>{E(pm["label"])}</b><small>{E(pm["question"] or "")}{(" &middot; ends " + E(pm["end"])) if pm.get("end") else ""}</small></div>
<div class="oy"><span class="pill s-{tone}">{pv*100:.0f}%</span>{wchg("poly:" + pm["label"], pv, not yes_good)}</div></li>'''
    pm_rows = "".join(pm_row(pm) for pm in d.get("polys", []))
    if pm_rows:
        odds_html += f'''<ul class="pml">{pm_rows}</ul><p class="muted fine">Polymarket, chance of "Yes". The code picks the most-traded open contract matching each topic and rolls to new ones as old ones expire.</p>'''

    # ---------------- checklists (blood, pivot)
    def checklist(items):
        return "".join(f'''<li class="{'hit' if hit else ''}"><span class="dot"></span><div><b>{E(n)}</b><small>{E(reading)} &middot; trigger: {E(trig)}</small></div><span class="yn">{'YES' if hit else 'no'}</span></li>'''
                       for n, reading, hit, trig in items)
    nc = d["ncap"]
    capv = ("ON: start buying in 1/3 tranches, even if the regime reads red", "green") if d["capitulation"] else \
           ("Close: 2 of 5. Line up your buy list and cash", "yellow") if nc == 2 else ("Off: no washout yet", "grey")
    npv = d["npiv"]
    pivv = ("Confirmed: deploy dry powder in tranches", "green") if npv >= 4 else ("Forming: consider a first tranche", "yellow") if npv >= 2 else ("Not yet: keep dry powder", "grey")

    # ---------------- fed tile
    fp = d["fp"]; fl = d["fed_light"]
    def frow(label, val, bad, note):
        cls = "s-red" if bad is True else "s-green" if bad is False else "s-grey"
        return f'<li class="frow"><span>{E(label)}<small>{E(note)}</small></span><b class="pill {cls}">{E(val)}</b></li>'
    fed_rows = "".join([
        frow("Fed funds rate", f"{fp['ff']:.2f}%" if num(fp["ff"]) else "n/a", None, "Where the Fed has set rates"),
        frow("Rate change, last 90 days", (f"{fp['hike']:+.2f} pts" if num(fp["hike"]) else "n/a"), (fp["hike"] >= 0.2) if num(fp["hike"]) else None, "Hiking = red"),
        frow("2-yr yield vs fed funds", (f"{fp['gap']:+.2f} pts" if num(fp["gap"]) else "n/a"), (fp["gap"] <= -0.25) if num(fp["gap"]) else None, "Below 0 = market expects cuts; the Fed may be too tight"),
        frow("Real fed funds rate", (f"{fp['real']:+.2f}%" if num(fp["real"]) else "n/a"), (fp["real"] >= 2.0) if num(fp["real"]) else None, "Fed funds minus CPI inflation; 2%+ is very tight"),
        frow("Jobless claims, 4 wks vs 3 mo ago", pct(fp["claims"]), (fp["claims"] >= 0.10) if num(fp["claims"]) else None, "Up 10%+ = layoffs building"),
        frow("Junk spreads, 1 mo", (f"{fp['hy']:+.2f} pts" if num(fp["hy"]) else "n/a"), (fp["hy"] >= 0.5) if num(fp["hy"]) else None, "Up 0.5+ = credit tightening"),
        frow("Temp help jobs, 1 yr", pct(fp["temp"]), (fp["temp"] <= -0.03) if num(fp["temp"]) else None, "Down 3%+ = firms cutting"),
    ] + ([frow(f"Odds of a 50 bp hike, {d['fedodds'][0]['label']}", f"{d['fedodds'][0]['odds'].get('hike_big', 0)*100:.0f}%",
               d['fedodds'][0]['odds'].get('hike_big', 0) >= 0.30, "Kalshi prediction market. 30%+ = an outsized hike is a live risk")] if d.get("fedodds") else []))
    fed_verdict = {R: "Policy error risk HIGH: hiking into a weakening economy", Y: "Policy is tight. Watch for the data to crack",
                   G: "No sign of a policy error", N: "No data"}[fl["st"]]

    # ---------------- generic metric row (gauges and main street)
    def mrow(name, value, st, delta_txt, worse, sp, asof, meaning, rule, gid=""):
        t = TONE[st]
        asof_s = asof.strftime("%b %-d, %Y") if isinstance(asof, dt.date) else "n/a"
        return f'''<details class="mrow"{f' id="{gid}"' if gid else ""}><summary><span class="bar s-{t}"></span>
<span class="mn">{E(name)}<small>as of {asof_s}</small></span>{spark(sp, cls="g")}
<span class="mv"><b class="pill s-{t}">{E(value)}</b>{arrow(delta_txt, worse)}</span></summary>
<p>{E(meaning)}</p><p class="muted">{E(rule)}.</p></details>'''

    ms = d["ms"]
    ms_counts = {k: sum(1 for r in ms if r["st"] == k) for k in (R, Y, G)}
    ms_rows = "".join(mrow(r["name"], r["value"], r["st"], r["delta"], r["worse"], r["spark"], r["asof"], r["meaning"], r["rule"]) for r in ms)

    cats = []
    for g in d["gauges"]:
        if g["cat"] not in cats: cats.append(g["cat"])
    gauge_html = []
    for cat in cats:
        gs = [g for g in d["gauges"] if g["cat"] == cat]
        rows_ = []
        for g in gs:
            du = "pts" if g["unit"] in ("%", "net %", "pts") else g["unit"]
            dtxt = (fmt(g["d"], du, True) + (" pts" if du == "pts" else "") + " in 1 mo") if num(g["d"]) else ""
            rule = g.get("rule") or f'Yellow at {fmt(g["y"], g["unit"])}, red at {fmt(g["r"], g["unit"])} ({"higher" if g["direction"]=="up" else "lower"} is worse). Source: {SRC_LABEL.get(g["sid"], g["sid"].replace("X:", "derived "))}'
            rows_.append(mrow(g["name"], g.get("vtext") or fmt(g["v"], g["unit"]), g["st"], dtxt, g["worse"], g["spark"], g["asof"], g["meaning"], rule, "g-" + slug(g["name"])))
        cnt = {k: sum(1 for g in gs if g["st"] == k) for k in (R, Y, G, N)}
        wt = group_tone(cnt[R], cnt[Y], cnt[G])
        c0 = {k: sum(1 for g in gs if g.get("st0") == k) for k in (R, Y, G)}
        wt0 = group_tone(c0[R], c0[Y], c0[G])
        chips = "".join(f'<span class="gc s-{TONE[k]}">{cnt[k]}</span>' for k in (R, Y, G) if cnt[k])
        gtr = group_trend(gs, wt, wt0)
        gauge_html.append(f'<details class="gcat s-{wt}" id="gc-{slug(cat)}"><summary><span class="bar"></span><span class="gnm"><b>{E(cat)}</b>{gtr}</span>'
                          f'<span class="gcs">{chips}</span></summary>{"".join(rows_)}</details>')

    # ---------------- jobs and layoffs
    jb = d["jb"]
    jb_rows = "".join(mrow(r["name"], r["value"], r["st"], r["delta"], r["worse"], r["spark"], r["asof"], r["meaning"], r["rule"]) for r in jb)
    wk = d["weeks"]
    lay = d.get("lay") or {}
    lay_trend, lay_tone = lay.get("trend"), lay.get("tone", "grey")
    djc_html = ""
    if wk:
        mx = max(max(w["jobs"] for w in wk), 1)
        W, H, n = 320, 96, len(wk); bw = W / n
        def bar(i, w):
            if w.get("gap"):
                return (f'<rect x="{i*bw+2:.1f}" y="{H-24:.1f}" width="{bw-4:.1f}" height="10" rx="2" class="gb"><title>Week of {w["start"].strftime("%b %-d")}: '
                        f'only {w["count"]} entries read, probably a gap in our scrape. Left out of the averages.</title></rect>')
            hh = max((w["jobs"] / mx) * (H - 24), 1)
            return (f'<rect x="{i*bw+2:.1f}" y="{H-14-hh:.1f}" width="{bw-4:.1f}" height="{hh:.1f}" rx="2" class="{"pb" if w["partial"] else "fb"}">'
                    f'<title>Week of {w["start"].strftime("%b %-d")}: {w["jobs"]:,} jobs in {w["count"]} announcements{" (week in progress)" if w["partial"] else ""}</title></rect>')
        bars = "".join(bar(i, w) for i, w in enumerate(wk))
        if num(lay.get("ra")):
            avg_y = H - 14 - (min(lay["ra"], mx) / mx) * (H - 24)
            bars += f'<line x1="{W-4*bw-bw:.1f}" x2="{W-bw:.1f}" y1="{avg_y:.1f}" y2="{avg_y:.1f}" class="avg"/>'
        bars += f'<text x="0" y="{H-1}" class="ax">{wk[0]["start"].strftime("%b %-d")}</text><text x="{W}" y="{H-1}" text-anchor="end" class="ax">this week</text>'
        ms_ = lay.get("months") or []
        if num(lay.get("mchg")) and len(ms_) >= 2:
            prior = ms_[-3:-1] if len(ms_) >= 3 else ms_[-2:-1]
            pav = sum(v for _, v in prior) / len(prior)
            prior_lbl = "\u2013".join(dd_.strftime("%b") for dd_, _ in prior) if len(prior) > 1 else prior[0][0].strftime("%b")
            mline = (f'<b>{ms_[-1][0].strftime("%B")}: {ms_[-1][1]:,}</b> US job cuts vs a {pav:,.0f} average for {prior_lbl} '
                     f'(<span class="{"neg" if lay["mchg"] > 0 else "pos"}">{pct(lay["mchg"])}</span>), per DailyJobCuts&#39; own monthly estimate. This sets the trend.')
        else:
            mline = "DailyJobCuts&#39; monthly estimate wasn&#39;t readable, so the trend uses our weekly tally."
        if num(lay.get("cur")): mline += f' {TODAY.strftime("%B")} so far: {lay["cur"]:,}.'
        wline = (f'Our weekly tally of their list: <b>{pct(lay["wchg"])}</b> for the last 4 weeks vs the 8 before'
                 + (f', leaving out {lay["gaps"]} week{"s" if lay["gaps"] != 1 else ""} we failed to read (grey)' if lay.get("gaps") else "")
                 + '. Noisier: it includes plans spread over months or years.') if num(lay.get("wchg")) else \
                ("Our weekly tally has too many gaps to compare right now" + (f' ({lay["gaps"]} grey weeks)' if lay.get("gaps") else "") + ".")
        big = lay.get("big") or []
        bline = ("Big announcements in the last 4 weeks, capped at 5,000 each in the weekly math: " +
                 "; ".join(f'{E(nm_)} {j_:,} ({dd_.strftime("%b %-d")})' for dd_, nm_, j_ in big) + ".") if big else ""
        djc_html = f'''<div class="djc"><div class="djh"><b>Announced layoffs</b><span class="pill s-{lay_tone}">{lay_trend or "n/a"}</span></div>
<p class="djs">{mline}</p>
<svg viewBox="0 0 {W} {H}" class="bars" role="img" aria-label="Weekly announced job cuts, last 13 weeks">{bars}</svg>
<p class="djs">{wline} {bline}</p>
<p class="muted fine">Announcements are not layoffs yet: many are phased, global or never happen, which is why jobless claims (actual US filings) can fall while this list grows. From <a href="https://www.dailyjobcuts.com/">DailyJobCuts.com</a>, read once a day; entries tagged as outside the US and hiring news are left out. The dashed line is the 4-week average; the pale bar is this week so far.</p></div>'''
    wc, wc_all = d["wc"], d["wc_all"]
    wc_html = ""
    if wc:
        avg = sum(r["v"] for r in wc) / len(wc); below = sum(1 for r in wc if r["v"] < 100)
        rows_ = []
        for r in wc:
            w_ = max(2, min(100, r["v"] / 150 * 100))
            c3 = r["c3"]
            arr = arrow(f"{pct(c3)} 3 mo", c3 < 0) if num(c3) else ""
            rows_.append(f'''<li class="s-{TONE[r["st"]]}"><div class="wcn"><span>{E(r["name"])}</span><div class="track"><i style="width:{w_:.1f}%"></i><b></b></div></div>
<span class="pill">{r["v"]:.0f}</span><span class="wca">{arr}</span></li>''')
        allv = f"{wc_all:.0f}" if num(wc_all) else "n/a"
        latest = max(r["asof"] for r in wc).strftime("%b %-d")
        wc_html = f'''<div class="wc"><div class="djh"><b>White-collar hiring</b><span class="muted fine0">postings vs Feb 2020 = 100</span></div>
<p class="djs"><b>{below} of {len(wc)}</b> fields below pre-pandemic hiring. Average <b>{avg:.0f}</b> vs <b>{allv}</b> for all jobs.</p>
<ul class="wcl">{"".join(rows_)}</ul>
<p class="muted fine">Indeed job postings via FRED, as of {latest}. Green 95+, yellow 75-95, red under 75. The tick marks 100. Arrows show the 3-month change.</p></div>'''
    claims = next((r for r in jb if r["name"].startswith("Jobless claims")), None)
    jb_red = sum(1 for r in jb if r["st"] == R); jb_yel = sum(1 for r in jb if r["st"] == Y)
    jverd_tone = "red" if (lay_trend == "Rising" and claims and claims["st"] != G) or jb_red >= 4 else "yellow" if (lay_trend == "Rising" or jb_red >= 2 or (claims and claims["st"] != G)) else "green"
    jverd = (f'<b>Layoffs: {lay_trend or "n/a"}</b> &middot; claims {claims["value"]}, {claims["delta"]}' if claims else f'<b>Layoffs: {lay_trend or "n/a"}</b>') + f' &middot; {jb_red} red, {jb_yel} yellow below'

    # ---------------- build-up risk
    bu = d["bu"]
    bu_rows = "".join(mrow(r["name"], r["value"], r["st"], r["delta"], r["worse"], r["spark"], r["asof"], r["meaning"], r["rule"]) for r in bu)
    bu_red = sum(1 for r in bu if r["st"] == R)
    bu_tone = "red" if bu_red else "yellow" if any(r["st"] == Y for r in bu) else "green"

    # ---------------- liquidity and bottoms
    bt = d["bottoms"]
    all_conf = len(bt) == 3 and d["nb_conf"] == 3
    blocked_any = any(b_["blocked"] and b_["n"] >= 5 for b_ in bt)
    if all_conf: lverd, lvt = "BUY IN SIZE: Bitcoin, gold and silver bottoms confirmed, liquidity turning up, no bull-trap warnings", "green"
    elif d["nb_conf"] >= 1: lverd, lvt = f"{d['nb_conf']} of 3 confirmed bottoms. Buy those in size; build the rest in thirds", "green"
    elif blocked_any: lverd, lvt = "Bottom patterns showing, but bull-trap guards are failing. 1/3 positions at most", "yellow"
    elif d["nb_bot"] >= 2: lverd, lvt = (f"{d['nb_bot']} of 3 bottoming. Build 1/3 positions; size up as each confirms" if d["liq_ok"] else f"{d['nb_bot']} of 3 bottoming. Build 1/3 positions; wait for liquidity to turn"), "yellow"
    else: lverd, lvt = "No hard-asset bottom yet. Hold dry powder", "red" if d["ltone"] == R else "grey"
    cards = []
    for b_ in bt:
        dots = '<i class="on"></i>' * b_["n"] + '<i></i>' * (len(b_["checks"]) - b_["n"])  # fill left to right; the table shows which checks
        blk = f'<span class="blk">Blocked: {E(", ".join(b_["blocked"]))}</span>' if b_["blocked"] and b_["n"] >= 3 else ""
        cards.append(f'''<div class="bcard s-{TONE[b_["st"]]}"><div class="bh"><b>{E(b_["name"])}</b><span>{money(b_["price"])}</span></div>
<div class="bs"><span class="bn">{b_["n"]}<small>/6</small></span><span class="dots">{dots}</span></div><span class="pill">{E(b_["tier"])}</span>{blk}</div>''')
    matrix = ""
    if bt:
        head = "".join(f"<th>{E(b_['name'])}</th>" for b_ in bt)
        body_ = ""
        for i, c in enumerate(bt[0]["checks"]):
            cells = "".join(f'<td class="{"y" if b_["checks"][i][1] else "n"}">{"&#10003;" if b_["checks"][i][1] else "&#10005;"}</td>' for b_ in bt)
            body_ += f'<tr><th scope="row">{E(c[0])}<small>{E(re.sub(r" [(]needs.*", "", c[2]) if c[0] != "Washout" else "fell hard from a recent peak")}</small></th>{cells}</tr>'
        washes = ", ".join(f"{E(b_['name'])} {BOTTOM_CFG[b_['sym']][1]*100:.0f}% (now {pct(b_['mdd'], False).lstrip('-')})" for b_ in bt)
        matrix = f'''<table class="bmx"><thead><tr><th></th>{head}</tr></thead><tbody>{body_}</tbody></table>
<p class="muted fine">Washout means a drop from a peak in the last 4 months of at least: {washes}.</p>'''
    gd = d["guards"]; gfail = [x for x in gd if not x[1]]
    gl = "".join(f'''<li class="{"ok" if ok else "bad"}"><span class="gk">{"&#10003;" if ok else "&#10005;"}</span><div><b>{E(nm)}</b><small>{E(rd)}{" &middot; applies to Bitcoin and silver" if who else ""}</small></div></li>''' for nm, ok, rd, who in gd)
    gverd = (f"All {len(gd)} guards clear: a bottom signal here is not a bull trap by these measures", "green") if not gfail else \
            (f"{len(gfail)} of {len(gd)} guards failing: 'buy in size' is blocked until they clear", "red" if len(gfail) >= 3 else "yellow")
    hw = "".join(f'<li class="{"hit" if hit else ""}"><span class="dot"></span><div><b>{E(n)}</b><small>{E(r)}</small></div><span class="yn">{"YES" if hit else "no"}</span></li>' for n, r, hit in d["howell"])
    liq_html = "".join(mrow(r["name"], r["value"], r["st"], r["delta"], r["worse"], r["spark"], r["asof"], r["meaning"], r["rule"]) for r in d["liq_rows"])
    lead_svg = ""
    ld = d["lead"]
    if ld and ld["l"] and ld["b"]:
        W, H = 340, 150; x0, x1 = TODAY - days(365), TODAY + days(91)
        X = lambda dd: (dd - x0).days / (x1 - x0).days * W
        sl = max(abs(v) for _, v in ld["l"]) or 1; sb = max(abs(v) for _, v in ld["b"]) or 1
        Yl = lambda v: H / 2 - v / sl * (H / 2 - 12); Yb = lambda v: H / 2 - v / sb * (H / 2 - 12)
        lp = [(X(dd), Yl(v)) for dd, v in ld["l"] if x0 <= dd <= x1]
        bp = [(X(dd), Yb(v)) for dd, v in ld["b"] if x0 <= dd <= x1]
        area = f"M{lp[0][0]:.1f},{H/2:.1f} " + " ".join(f"L{x:.1f},{y:.1f}" for x, y in lp) + f" L{lp[-1][0]:.1f},{H/2:.1f} Z" if lp else ""
        bl = " ".join(f"{x:.1f},{y:.1f}" for x, y in bp)
        tx = X(TODAY)
        fut = [v for dd, v in ld["l"] if dd > TODAY]
        if fut:
            neg = sum(1 for v in fut if v < 0) / len(fut)
            until = max(dd for dd, _ in ld["l"]).strftime("%b %-d")
            if neg >= 0.7: rd, rt = f"Points to weak Bitcoin momentum through about {until}: liquidity has been shrinking, and Bitcoin tends to follow about 3 months later.", "red"
            elif neg <= 0.3: rd, rt = f"Points to firmer Bitcoin momentum through about {until}: liquidity has been growing, and Bitcoin tends to follow about 3 months later.", "green"
            else: rd, rt = f"Mixed signal through about {until}: liquidity momentum has been flipping between growth and shrinkage.", "yellow"
            reading = f'<p class="lread s-{rt}"><b>What it says now.</b> {E(rd)}</p>'
        else: reading = ""
        lead_svg = f'''<div class="lead"><div class="djh"><b>Liquidity leads Bitcoin by ~13 weeks</b></div>{reading}
<svg viewBox="0 0 {W} {H}" class="leadc" role="img" aria-label="Liquidity momentum shifted 13 weeks ahead vs Bitcoin momentum">
<rect x="{tx:.1f}" y="0" width="{W-tx:.1f}" height="{H}" class="fut"/><line x1="0" x2="{W}" y1="{H/2}" y2="{H/2}" class="zero"/>
<path d="{area}" class="la"/><polyline points="{bl}" class="bl"/><line x1="{tx:.1f}" x2="{tx:.1f}" y1="0" y2="{H}" class="now"/>
<text x="{tx+4:.1f}" y="12" class="ax">next 13 wks</text><text x="2" y="{H-3}" class="ax">{x0.strftime("%b %Y")}</text></svg>
<p class="leg"><span><i class="k1"></i>Liquidity, 6-wk change, shifted 13 wks ahead</span><span><i class="k2"></i>Bitcoin, 6-wk change</span></p>
<p class="muted fine">How to read it: the grey area is liquidity's 6-week change, slid 13 weeks to the right so it lines up with the Bitcoin move it tends to predict. Above the middle line = growing, below = shrinking. Left of today you can check how well the two matched; right of today (shaded) is the forecast, already baked in by liquidity moves that have happened. Both are scaled to fit, so compare direction, not size. A guide, not a promise: Howell reports an R-squared of about 0.3.</p></div>'''

    # ---------------- hard assets
    hard = "".join(f'''<div class="tile s-{TONE[h["st"]]}"><div class="tn">{E(h["name"])} <small>{E(h["sub"])}</small></div>
<div class="tp">{money(h["price"])}</div>{spark(h["spark"], 100, 26, "t")}
<div class="tc"><span class="{chg_class(h['day'])}">{pct(h["day"])} <i>day</i></span><span class="{chg_class(h['m1'])}">{pct(h["m1"])} <i>1 mo</i></span></div>
<div class="tf"><span class="t3 {TREND_TONE[h.get("t3")]}">{E(h.get("t3") or "n/a")}</span> &middot; {E(h["trend"])}{' &middot; ' if h["trend"] else ''}{pct(h["off_high"])} from high{f' &middot; bottom score {h["bscore"]}/6' if h.get("bscore") is not None else ''}</div></div>''' for h in d["hard"])
    ratios = " &middot; ".join(f'<b>{E(n)}</b> {v:.1f} <span class="muted">({E(note)})</span>' for n, v, note in d["ratios"] if num(v))

    # ---------------- watchlist
    wl, wgroups = [], []
    for wi, w in enumerate(d["watch"]):
        g_ = w.get("grp", "Other")
        if not wgroups or wgroups[-1][0] != g_:
            if any(x[0] == g_ for x in wgroups): pass
            else: wgroups.append((g_, []))
        wl = next(x[1] for x in wgroups if x[0] == g_)
        if not w["ok"]:
            wl.append(f'<div class="wrow" data-i="{wi}"><div class="wmain"><span class="tkc"><span class="tk">{E(w["t"])}</span><small>No data. Check the symbol.</small></span></div></div>'); continue
        sc = "pos" if w["setup"] == "Oversold" else "neg" if w["setup"] == "Overbought" else ""
        tc = "neg" if w["trend"] == "Downtrend" else ""
        sday = f'{w["day"]:.6f}' if num(w["day"]) else ""; sm1 = f'{w["m1"]:.6f}' if num(w["m1"]) else ""
        wl.append(f'''<details class="wrow" data-i="{wi}" data-day="{sday}" data-m1="{sm1}"><summary class="wmain">
<span class="tkc"><span class="tk">{E(w["t"])}</span><small><span class="{sc}">{w["setup"]}</span><br><span class="{tc}">{w["trend"]}</span><br><span class="t3 {TREND_TONE[w.get("t3")]}">{E(w.get("t3") or "n/a")}</span></small></span>
{spark(w["spark"], 60, 30, "w")}
<span class="px">{money(w["price"])}<small class="{chg_class(w['day'])}">{pct(w["day"])} day</small><small class="{chg_class(w['m1'])}">{pct(w["m1"])} 1 mo</small></span>
<span class="pill sig s-{w["tone"]}">{E(w["sig"])}</span></summary>
<dl class="kv"><div><dt>New-buy size</dt><dd>{w["size"]}</dd></div><div><dt>vs 20-day avg</dt><dd>{pct(w["vs20"])}</dd></div>
<div><dt>20-day range</dt><dd>{w["rng"]*100:.0f}% of the way up</dd></div><div><dt>200-day avg</dt><dd>{money(w["a200"])}</dd></div>
<div><dt>Off 52-wk high</dt><dd>{pct(w["off_high"])}</dd></div>
<div><dt>Trend, vol-adjusted</dt><dd>{E(w.get("t3") or "n/a")}{f' ({w["z63"]:+.1f})' if num(w.get("z63")) else ""}</dd></div></dl></details>''')

    edit = f'<a href="https://github.com/{REPO}/edit/main/watchlist.txt">Edit watchlist</a>' if REPO else "Edit watchlist.txt in your repo."
    ovr = f'<a href="https://github.com/{REPO}/edit/main/regime_override.txt">Manual regime override</a>' if REPO else ""
    off = d["off"]
    upd = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
    ov_note = f'<p class="note">Manual override on. The six lights say {d["calc"]}.</p>' if d["override"] else ""
    cap_note = '<p class="note on">Capitulation signal is ON. See "Blood in the streets".</p>' if d["capitulation"] else ""
    if len(d["bottoms"]) == 3 and d["nb_conf"] == 3:
        cap_note += '<p class="note on">BUY IN SIZE: Bitcoin, gold and silver bottoms confirmed with liquidity turning. See <a href="#hard">Hard assets</a>.</p>'
    lamps = "".join(f'<a href="#light-{l["key"]}" class="s-{TONE[l["st"]]}"><i></i><span>{SHORT[l["key"]]}</span></a>' for l in d["core"])

    body = LIVE_HTML + f'''
<header class="banner b-{tone}"><div class="wrap">
<div class="top"><span>US financial system</span><span id="upd" data-t="{upd}">Updated {upd}</span></div>
<h1>{reg}</h1>
<p class="sub">{E(guide)} <span class="subm">{lights_move}</span></p>
<div class="lamps" aria-label="The six crisis lights">{lamps}</div>
{cap_note}{ov_note}
<div class="stale" id="stale">Data is more than 3 hours old. The hourly update may have paused.</div>
</div></header>
{html_cockpit(d)}
<section class="wrap" id="core"><h2>Crisis core</h2><p class="lede">The six channels behind past breaks. They alone set the regime: 4+ red = RED; 2+ red, with yellows counting half = YELLOW. Tap a light for its trigger.</p>
<div class="lights">{"".join(core)}</div></section>
<nav class="jump wrap"><a href="#gauges">Gauges</a><a href="#triggers">Triggers</a><a href="#calendar">Next 14 days</a><a href="#liq">Liquidity</a><a href="#regime">Regime</a><a href="#sizing">Sizing</a><a href="#hard">Hard assets</a><a href="#watch">Watchlist</a><a href="#blood">Blood</a><a href="#pivot">Pivot</a><a href="#fed">Fed</a><a href="#recession">Recession</a><a href="#jobs">Jobs</a><a href="#main">Main St</a><a href="#odds">Odds</a><a href="#positioning">Positioning</a><a href="#buildup">Build-up</a><a href="#track">Track record</a><a href="#health">Data health</a></nav>
<div class="legend wrap"><span><i class="s-green"></i>Healthy</span><span><i class="s-yellow"></i>Caution</span><span><i class="s-red"></i>Stress</span><span class="arr better">&#9660; better</span><span class="arr worse">&#9650; worse</span><span class="csall"><button id="csall" type="button">Open all</button><button id="csnone" type="button">Close all</button></span></div>
{briefing_html(dict(briefing(d), chart=stress_chart(d.get("shist")) + sell_html(d.get("sell"))), tone)}
<section class="wrap gsec" id="gauges"><h2>All system gauges</h2><p class="lede">Every gauge behind the dashboard, grouped. Each group shows its color count; tap to open. A group turns red with 2+ red gauges (or half its gauges red), yellow with 1 red or a quarter of its gauges yellow. Color shows the level. The arrow shows the last month&#39;s move, colored by better or worse. Lines show the past year.</p>{trend_map(d["gauges"])}{"".join(gauge_html)}</section>
<section class="wrap chg" id="changes"><div class="chh"><h2>What changed</h2>
<div class="chips" role="tablist"><button data-w="last" class="on">Since last visit</button><button data-w="1">1 day</button><button data-w="7">1 week</button><button data-w="30">1 month</button></div></div>
<div id="chsum" class="verdict s-grey">Loading change history&hellip;</div><ul id="chlist" class="chl"></ul>
<details id="chmore" hidden><summary>Show all changes</summary><ul id="chall" class="chl"></ul></details>
<script type="application/json" id="snapnow">{json.dumps(d["snap"]).replace("</", "<\\/")}</script></section>
<main class="wrap">

{html_triggers(d)}

{html_calendar(d)}

<section id="liq"><h2>Liquidity</h2>{html_ball(d)}
{lead_svg}
<h3>Howell&#39;s own change-of-view tests</h3><p class="lede">What would flip Michael Howell from bearish to bullish on Bitcoin and liquidity. YES = that condition is met.</p><ul class="chk">{hw}</ul>
<h3>Liquidity gauges</h3>{liq_html}</section>

{html_regime(d)}

<section id="hard"><h2>Hard assets and crypto</h2><div class="verdict s-{lvt}"><b>{E(lverd)}</b> <span class="muted">(liquidity momentum: {E(d["lstate"].lower())})</span></div>
<p class="lede">Tiles: green = uptrend (above the 200-day average and not bearish on the volatility-adjusted trend), red = downtrend and still falling, yellow = the two trend reads disagree. Gold and silver are front-month futures.</p>
<div class="tiles">{hard}</div><p class="ratios">{ratios}</p>
<h3>Bottom scores</h3>
<p class="lede">Following Michael Howell: liquidity drives Bitcoin (about 8x sensitive) and gold and silver (about 2x). Each asset gets a 6-point bottom score. "Buy in size" needs 5+ points including a washout, a base above the 50-day and rising liquidity, and every bull-trap guard clear.</p>
<div class="bcards">{"".join(cards)}</div>{matrix}
<h3 id="guards">Bull-trap guards</h3><div class="verdict s-{gverd[1]}">{E(gverd[0])}</div>
<p class="lede">A rebound inside a building credit or funding crisis is a trap. Any failing guard downgrades "buy in size" to 1/3 at most. The crisis and panic guards lift once the capitulation signal is on, because real bottoms come after the panic.</p>
<ul class="guards">{gl}</ul></section>

<section id="watch"><h2>Watchlist</h2><p class="lede">Each ticker's setup, filtered through the regime. Nothing turns green in a red regime unless the capitulation signal is on. The colored word is the volatility-adjusted trend (bullish, neutral or bearish). Lines show 6 months. To group tickers, put a line like [Tech] above them in your watchlist. {edit}</p>{WSORT_BAR if wgroups else ""}{watch_groups_html(d["watch"], wgroups) or '<p class="muted">Your watchlist is empty.</p>'}{WSORT_JS if wgroups else ""}</section>


<section id="blood"><h2>Blood in the streets</h2><div class="verdict s-{capv[1]}"><b>{nc} of 5</b> {E(capv[0])}</div>
<p class="lede">Washout signals that marked past bottoms. 3+ turns it on and overrides the regime for buying.</p><ul class="chk">{checklist(d["caps"])}</ul></section>

<section id="pivot"><h2>Pivot watch</h2><div class="verdict s-{pivv[1]}"><b>{npv} of 5</b> {E(pivv[0])}</div>
<p class="lede">Signs the Fed and Treasury rescue has started.</p><ul class="chk">{checklist(d["pivots"])}</ul></section>

<section id="fed"><h2>Fed policy error</h2><div class="verdict s-{TONE[fl["st"]]}">{E(fed_verdict)}</div>
<p class="lede">Is the Fed tightening into weakness? The bond market and early-warning data, not the headlines.</p><ul class="frows">{fed_rows}</ul></section>

<section id="recession"><h2>Recession watch</h2><div class="verdict s-{rw_tone}"><b>{nrw} of 8 lit</b>{f" &middot; {nnear} close" if nnear else ""} &middot; {E(rw_word)} <span class="arr {rw_cls}">{rw_trend}</span></div>
<p class="lede">The classic leading signals. One alone means little; watch for clusters and acceleration. Crisis lights measure financial stress; this measures recession risk. 2022 had stress without a recession.</p>
<ul class="rwl">{rw_items}</ul></section>

<section id="jobs"><h2>Jobs and layoffs</h2><div class="verdict s-{jverd_tone}">{jverd}</div>
<p class="lede">Is the job market cracking? Weekly and daily lines show the last 3 months; monthly ones show a year. Tap any row for details.</p>{djc_html}{wc_html}{jb_rows}</section>

<section id="main"><h2>Main Street</h2><div class="verdict s-{'red' if ms_counts[R] >= 4 else 'yellow' if ms_counts[R] + ms_counts[Y] >= 4 else 'green'}"><b>{ms_counts[R]} red &middot; {ms_counts[Y]} yellow &middot; {ms_counts[G]} green</b> while SPY is {pct(off)} from its high</div>
<p class="lede">The bottom of the K: wealth, essential costs, sentiment and credit for ordinary households and the lenders exposed to them. Tap any row for details.</p>{ms_rows}</section>

<section id="odds"><h2>Market odds</h2><p class="lede">What real-money prediction markets expect. Context only: these don't set the regime, and thin markets can be noisy.</p>{odds_html or '<p class="muted">Prediction-market data unavailable this hour.</p>'}</section>

{html_positioning(d)}

<section id="buildup"><h2>Build-up risk</h2><div class="verdict s-{bu_tone}"><b>{"Excesses building" if bu_tone=="red" else "Some heat" if bu_tone=="yellow" else "No major excesses"}</b> &middot; a 2-3 year horizon, not timing</div>
<p class="lede">Slow-moving vulnerability. Red-zone checks rank 3-year credit growth and asset returns against history. These don't set the regime.</p>{bu_rows}</section>

{html_track(d)}

{html_health(d)}
</main>
<footer class="wrap"><p>Data: FRED (St. Louis Fed), Yahoo Finance, Stooq, Treasury Fiscal Data, CFTC, DefiLlama, Kalshi, Polymarket. Rebuilt hourly. Thresholds are rules of thumb from past cycles, not official cutoffs. Not financial advice.</p><p>{ovr}</p></footer>
<script>%%CHANGES_JS%%</script>
<script>{{const el=document.getElementById('upd');const t=new Date(el.dataset.t);const m=Math.round((Date.now()-t)/60000);
el.textContent='Updated '+(m<1?'just now':m<60?m+' min ago':m<1440?Math.round(m/60)+' hr ago':Math.round(m/1440)+' days ago');
if(m>180)document.getElementById('stale').style.display='block';}}
function openT(id){{const el=document.getElementById(id);if(!el)return;if(el.tagName==='SECTION'){{const c=el.querySelector('details.cs');if(c)c.open=true;}}let p=el;while(p){{if(p.tagName==='DETAILS')p.open=true;p=p.parentElement;}}}}
document.addEventListener('click',e=>{{const a=e.target.closest('a[href^="#"]');if(a)openT(a.getAttribute('href').slice(1));}});
if(location.hash){{openT(location.hash.slice(1));const t=document.getElementById(location.hash.slice(1));if(t)setTimeout(()=>t.scrollIntoView(),50);}}</script>'''
    dot = {"GREEN": "\U0001F7E2", "YELLOW": "\U0001F7E1", "RED": "\U0001F534"}.get(reg, "\u26AA")
    head = HEAD.replace("%%TITLE%%", f"{dot} {reg} \xb7 System Health").replace("%%FAVICON%%", f"favicon-{tone}.png").replace("</style></head><body>", ADDON_CSS + LIVE_CSS + "</style></head><body>")
    gc_ = {k: sum(1 for g in d["gauges"] if g["st"] == k) for k in (R, Y, G)}
    nrw_ = sum(1 for x in d["rwatch"] if x[1])
    bl_ = briefing(d)
    sums = {
        "core": (tone, f'{d["reds"]} red, {d["yels"]} yellow of 6 \u00b7 sets the {reg} regime'),
        "bottomline": (tone, bl_["head"]),
        "gauges": (_tone_from_counts(gc_[R], gc_[Y], gc_[G]), f'{gc_[R]} red, {gc_[Y]} yellow, {gc_[G]} green \u00b7 '
                   f'{sum(1 for g in d["gauges"] if g.get("mv") == "worse")} worse, {sum(1 for g in d["gauges"] if g.get("mv") == "better")} better in a month \u00b7 '
                   f'{sum(1 for g in d["gauges"] if g["st"] in (R, Y) and g.get("mv") == "worse")} bad and worsening'),
        "changes": ("grey", "Better or worse since your last visit"),
        "calendar": ("grey", "Fed, data releases and auctions coming up"),
        "watch": ("grey", f'{len(d["watch"])} tickers, filtered through the regime'),
        "odds": ("grey", "What prediction markets expect"),
        "track": ("grey", "How each crisis light has done since 2000"),
    }
    body = collapsify(body, sums) + COLLAPSE_JS
    head = head.replace("</style></head><body>", COLLAPSE_CSS + "</style></head><body>")
    return head + body.replace("%%CHANGES_JS%%", CHANGES_JS) + "\n</body></html>"

CHANGES_JS = r"""
(function(){
  const RANK={GREEN:0,YELLOW:1,RED:2,NODATA:null,"NO DATA":null};
  const LIQ={"Rising":0,"Turning up":1,"Rolling over":2,"Falling":3};
  const WORD={GREEN:"green",YELLOW:"yellow",RED:"red",NODATA:"no data"};
  const now=JSON.parse(document.getElementById('snapnow').textContent);
  const sum=document.getElementById('chsum'), list=document.getElementById('chlist'), more=document.getElementById('chmore'), all=document.getElementById('chall');
  let hist=[], mode='last', prevVisit=null;
  try{const cur=+localStorage.getItem('sh_cur')||0, prv=+localStorage.getItem('sh_prev')||0, t=Date.now();
      if(!cur||t-cur>30*60*1000){ if(cur) localStorage.setItem('sh_prev',cur); localStorage.setItem('sh_cur',t); prevVisit=cur||null; }
      else { prevVisit=prv||null; }}catch(e){}
  function ago(ms){const h=ms/36e5; if(h<1) return 'under an hour ago'; if(h<36) return Math.round(h)+' hours ago'; return Math.round(h/24)+' days ago';}
  function esc(s){return String(s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));}
  function diff(b){
    const out=[]; // [weight, dir(+1 worse/-1 better), text]
    const st=(label,a,c,w,extra)=>{const ra=RANK[a],rc=RANK[c]; if(ra==null||rc==null||ra===rc) return;
      out.push([w,rc>ra?1:-1,label+': '+WORD[a]+' → '+WORD[c]+(extra?' ('+extra+')':'')]);};
    if(b.regime!==now.regime && RANK[b.regime]!=null && RANK[now.regime]!=null) out.push([5,RANK[now.regime]>RANK[b.regime]?1:-1,'Regime: '+b.regime+' → '+now.regime]);
    for(const k in now.lights) st(k,(b.lights||{})[k],now.lights[k],3,(now.lightv||{})[k]);
    if(b.rw!=null && b.rw!==now.rw){const added=now.rw_lit.filter(x=>!(b.rw_lit||[]).includes(x)), gone=(b.rw_lit||[]).filter(x=>!now.rw_lit.includes(x));
      out.push([3,now.rw>b.rw?1:-1,'Recession signals: '+b.rw+' → '+now.rw+' of 8'+(added.length?' (new: '+added.join(', ')+')':'')+(gone.length?' (cleared: '+gone.join(', ')+')':'')]);}
    if(b.liq && LIQ[b.liq]!=null && LIQ[now.liq]!=null && b.liq!==now.liq) out.push([3,LIQ[now.liq]>LIQ[b.liq]?1:-1,'Liquidity: '+b.liq+' → '+now.liq]);
    const BL=["Deflating fast","Deflating","Leak slowing","Holding","Reinflating"];
    if(b.ball && now.ball && b.ball!==now.ball && BL.includes(b.ball) && BL.includes(now.ball)) out.push([3,BL.indexOf(now.ball)<BL.indexOf(b.ball)?1:-1,'Liquidity ball: '+b.ball+' → '+now.ball]);
    if(b.mreg && now.mreg && b.mreg!==now.mreg){const RO={Goldilocks:0,Reflation:0,Deflation:1,Inflation:1}; out.push([3,(RO[now.mreg]||0)>=(RO[b.mreg]||0)?1:-1,'Market regime: '+b.mreg+' → '+now.mreg]);}
    if(b.trig && now.trig && b.trig!==now.trig) out.push([3,(now.nred||0)+(now.nconv||0)>=(b.nred||0)+(b.nconv||0)?1:-1,'Trigger watch: '+b.trig+' → '+now.trig]);
    const BD=b.dials||{}; for(const k in (now.dials||{})){const a=BD[k],c=now.dials[k]; if(typeof a==='number' && Math.abs(c-a)>=8) out.push([Math.abs(c-a)>=15?2:1.5,c>a?1:-1,'Trigger dial · '+k+': '+Math.round(a)+' → '+Math.round(c)]);}
    const gf=(b.guards_fail||[]).length, gn=(now.guards_fail||[]).length;
    if(gf!==gn) out.push([2,gn>gf?1:-1,'Bull-trap guards failing: '+gf+' → '+gn]);
    for(const grp of [['jobs','Jobs'],['main','Main Street'],['build','Build-up']]){const B=b[grp[0]]||{},C=now[grp[0]]||{}; for(const k in C) st(grp[1]+' · '+k,B[k],C[k],1.5);}
    const BG=b.gauges||{}; for(const k in now.gauges){const c=now.gauges[k], a=BG[k]; if(a) st(k,a[0],c[0],1,(a[1]&&c[1])?a[1]+' → '+c[1]:'');}
    const opp=[]; const BB=b.bottoms||{};
    for(const k in now.bottoms){const a=BB[k],c=now.bottoms[k]; if(a&&a[0]!==c[0]) opp.push(k+' bottom score: '+a[0]+' → '+c[0]+' of 6');}
    if(b.cap!=null&&b.cap!==now.cap) opp.push('Capitulation signals: '+b.cap+' → '+now.cap+' of 5');
    if(b.piv!=null&&b.piv!==now.piv) opp.push('Pivot signals: '+b.piv+' → '+now.piv+' of 5');
    if(b.kiss&&now.kiss&&b.kiss.slice(0,4).join()!==now.kiss.slice(0,4).join()) opp.push('KISS-style mix: '+b.kiss.slice(0,4).join('/')+' → '+now.kiss.slice(0,4).join('/')+' (stocks/'+String(now.kiss[4]).toLowerCase()+'/bitcoin/cash)');
    if(b.stealth!=null&&now.stealth!=null&&b.stealth!==now.stealth) opp.push('Stealth liquidity detector: '+(b.stealth?'ON':'off')+' → '+(now.stealth?'ON':'off'));
    return {out,opp};
  }
  function pick(){
    if(!hist.length) return null;
    let target;
    if(mode==='last'){ if(!prevVisit) return {first:true}; target=prevVisit; }
    else target=Date.now()-(+mode)*864e5;
    let best=null; for(const h of hist){const t=Date.parse(h.t); if(t<=target) best=h;}
    if(!best) return {early:hist[0]};
    return best;
  }
  function hdr(tone,text){   // mirror the verdict onto the collapsed section header
    const d=document.querySelector('details.cs[data-k="changes"]'); if(!d) return;
    d.className=d.className.replace(/\bs-(red|yellow|green|grey)\b/,'s-'+tone);
    const s=d.querySelector('.css'); if(s) s.textContent=text;
  }
  function render(){
    document.querySelectorAll('.chips button').forEach(x=>x.classList.toggle('on',x.dataset.w===mode));
    list.innerHTML=''; all.innerHTML=''; more.hidden=true;
    const b=pick();
    if(!b){sum.className='verdict s-grey'; sum.textContent='Change history is still building. Check back after a few hourly updates.'; hdr('grey','History still building'); return;}
    if(b.first){sum.className='verdict s-grey'; sum.textContent='First visit on this device. From your next visit, this shows what changed since you last looked.'; hdr('grey','First visit on this device'); return;}
    if(b.early){sum.className='verdict s-grey'; sum.textContent='History only goes back to '+new Date(b.early.t).toLocaleDateString()+'. Try a shorter window.'; hdr('grey','Not enough history for this window'); return;}
    const {out,opp}=diff(b);
    const worse=out.filter(x=>x[1]>0), better=out.filter(x=>x[1]<0);
    const score=out.reduce((s,x)=>s+x[0]*x[1],0);
    const when=ago(Date.now()-Date.parse(b.t));
    const tone=score>=3?'red':score<=-3?'green':'grey';
    const dir=score>=3?'Getting worse':score<=-3?'Getting better':'Little net change';
    sum.className='verdict s-'+tone;
    const wl={last:'since your last visit','1':'over 1 day','7':'over 1 week','30':'over 1 month'}[mode]||('since '+when);
    hdr(tone, dir+' '+(mode==='last'?'since '+when:wl)+' \u00b7 '+worse.length+' worse, '+better.length+' better');
    sum.innerHTML='<b>'+dir+'</b> since '+esc(when)+' <span class="cc"><span class="arr worse">&#9650; '+worse.length+' worse</span> <span class="arr better">&#9660; '+better.length+' better</span></span>';
    const sorted=out.slice().sort((x,y)=>(y[1]-x[1])||(y[0]-x[0]));
    const li=x=>'<li class="'+(x[1]>0?'w':'b')+'"><span class="arr '+(x[1]>0?'worse':'better')+'">'+(x[1]>0?'&#9650;':'&#9660;')+'</span>'+esc(x[2])+'</li>';
    const top=sorted.filter(x=>x[0]>=1.5).slice(0,8);
    list.innerHTML=(top.length?top.map(li).join(''):'<li class="n">No change in the regime, crisis lights, recession watch, liquidity or panels.</li>')
      +opp.map(t=>'<li class="o"><span class="arr flat">&#9679;</span>'+esc(t)+'</li>').join('');
    if(sorted.length>top.length){more.hidden=false; all.innerHTML=sorted.map(li).join('');}
  }
  document.querySelectorAll('.chips button').forEach(btn=>btn.addEventListener('click',()=>{mode=btn.dataset.w; render();}));
  fetch('history.json',{cache:'no-store'}).then(r=>r.ok?r.json():[]).then(h=>{hist=Array.isArray(h)?h:[]; if(!prevVisit) mode='1'; render();})
    .catch(()=>{sum.textContent='Change history could not load.';});
})();
"""

HEAD = """<!DOCTYPE html>
<html lang="en"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="robots" content="noindex, nofollow">
<meta http-equiv="refresh" content="1800">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-title" content="Sys Health">
<meta name="theme-color" content="#0f1a14">
<link rel="icon" type="image/png" sizes="64x64" href="%%FAVICON%%"><link rel="apple-touch-icon" href="icon.png"><link rel="manifest" href="manifest.webmanifest">
<title>%%TITLE%%</title>
<style>
/* VOICE: a control-room annunciator: calm until something lights up.
   IDEA: one master light (regime), six crisis lamps beneath it, then the instruments.
   PICTURE: full-bleed regime banner with the six lamps beside the verdict.
   COLOUR and TYPE: one rule everywhere: green healthy, amber caution, red stress. Inter Tight + Inter.
   LAYOUT: single phone column; verdict first, then the six lights, then detail in order of decision value. */
@import url('https://fonts.googleapis.com/css2?family=Inter+Tight:wght@600;800&family=Inter:wght@400;500;600;700&display=swap');
:root{color-scheme:light dark;--bg:#fff;--ink:#14201a;--mut:#5d6b64;--line:#e3e8e5;--card:#f5f7f6;
--g:#18794a;--gbg:#d8f0e1;--y:#946200;--ybg:#fdefc3;--r:#b42d22;--rbg:#fadad5;--n:#6b7280;--nbg:#e9ebee;
--dale:#1d5fa8;--daleb:#dce9f8;--kar:#8a3fa0;--karb:#f1e1f6}
@media (prefers-color-scheme:dark){:root{--bg:#0d1310;--ink:#e7eee9;--mut:#93a39a;--line:#223029;--card:#141d18;
--g:#5ad38c;--gbg:#123a24;--y:#ffc94d;--ybg:#3b2d08;--r:#ff8a7f;--rbg:#43150f;--n:#a3aab3;--nbg:#262b31;
--dale:#7fb3ee;--daleb:#14263d;--kar:#d79be8;--karb:#2f1838}}
*{box-sizing:border-box;min-width:0}
body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.5 Inter,system-ui,-apple-system,sans-serif;overflow-x:clip;-webkit-text-size-adjust:100%}
h1,h2,h3{font-family:'Inter Tight',Inter,sans-serif;margin:0}
.wrap{max-width:760px;margin:0 auto;padding:0 16px}
.muted{color:var(--mut)}.pos{color:var(--g)}.neg{color:var(--r)}
/* status fills, one rule everywhere */
.s-green{--c:var(--g);--cb:var(--gbg)}.s-yellow{--c:var(--y);--cb:var(--ybg)}.s-red{--c:var(--r);--cb:var(--rbg)}.s-grey{--c:var(--n);--cb:var(--nbg)}
.pill{display:inline-block;border-radius:8px;padding:5px 9px;font-weight:700;background:var(--cb);color:var(--c);white-space:nowrap;font-variant-numeric:tabular-nums;text-align:center}
.arr{font-size:12px;font-weight:600;white-space:nowrap}.arr.worse,.t-worse{color:var(--r)}.arr.better,.t-better{color:var(--g)}.arr.flat,.t-flat{color:var(--mut)}
/* banner */
.banner{padding:calc(env(safe-area-inset-top) + 18px) 0 20px;color:#fff;background:#3b4148}
.b-green{background:#0f6b3a}.b-yellow{background:#8a5a00}.b-red{background:#9e2219}
.banner .top{display:flex;justify-content:space-between;font-size:13px;opacity:.85}

.banner h1{font-size:clamp(50px,15vw,80px);line-height:1;font-weight:800;letter-spacing:-.02em;margin:10px 0 4px}
.lamps{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:4px;padding:10px 6px;border-radius:12px;background:rgba(0,0,0,.24);margin:0 0 10px}
.lamps a{display:flex;flex-direction:column;align-items:center;gap:5px;color:#fff;text-decoration:none;font-size:11.5px;font-weight:600;white-space:nowrap}
.lamps i{width:22px;height:22px;border-radius:50%;background:var(--c);box-shadow:0 0 0 2px rgba(255,255,255,.8)}
.banner .lamps .s-green{--c:#4fe08f}.banner .lamps .s-yellow{--c:#ffd24d}.banner .lamps .s-red{--c:#ff6b5e}.banner .lamps .s-grey{--c:#9aa1a8}
.sub{font-size:18px;font-weight:600;margin:0 0 14px;text-wrap:balance}
.subm{display:block;font-size:14px;font-weight:500;opacity:.9;margin-top:4px}
.kpis{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
.kpis div{background:rgba(255,255,255,.14);border-radius:10px;padding:8px 11px}
.kpis b{display:block;font-family:'Inter Tight',sans-serif;font-size:18px;line-height:1.2}.kpis small{font-size:12px;opacity:.85}
.kpis .t-worse{color:#ffd0ca}.kpis .t-better{color:#c9f5d8}.kpis .t-flat{color:#fff}
.note{background:rgba(255,255,255,.95);color:#14201a;border-radius:8px;padding:8px 12px;margin:10px 0 0;font-weight:600;font-size:14px}
.note.on{color:#0f6b3a}
.stale{display:none;background:#fdefc3;color:#7a5200;padding:8px 12px;border-radius:8px;margin-top:10px;font-size:14px;font-weight:600}
.jump{display:flex;gap:6px;overflow-x:auto;padding-top:14px;padding-bottom:4px;scrollbar-width:none}
.jump::-webkit-scrollbar{display:none}
.jump a{flex:none;font-size:13px;font-weight:600;color:var(--ink);text-decoration:none;background:var(--card);border:1px solid var(--line);border-radius:999px;padding:7px 12px}
.legend{display:flex;flex-wrap:wrap;gap:6px 14px;font-size:12px;color:var(--mut);padding-top:10px;padding-bottom:4px}
.legend span{display:flex;align-items:center;gap:5px}.legend i{width:10px;height:10px;border-radius:3px;background:var(--c)}
section{padding:22px 0 8px;border-bottom:1px solid var(--line);scroll-margin-top:8px}
h2{font-size:22px;margin-bottom:8px}
h3{font-size:14px;color:var(--mut);font-weight:600;margin:16px 0 4px}
.lede{color:var(--mut);font-size:14px;margin:0 0 12px}
.verdict{border-radius:10px;padding:11px 13px;margin:0 0 10px;background:var(--cb);color:var(--c);font-weight:600;font-size:15px}
.verdict b{font-family:'Inter Tight',sans-serif;margin-right:4px}
/* six lights */
.lights{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.light{background:var(--cb);border-radius:14px;padding:12px;border:1px solid color-mix(in srgb,var(--c) 25%,transparent)}
.light summary{display:flex;flex-direction:column;gap:2px}
.lt{display:flex;align-items:center;gap:7px;font-size:13px;font-weight:700;color:var(--c);line-height:1.2}
.lamp{flex:none;width:11px;height:11px;border-radius:50%;background:var(--c);box-shadow:0 0 0 3px color-mix(in srgb,var(--c) 25%,transparent)}
.lv{font-family:'Inter Tight',sans-serif;font-weight:800;font-size:28px;line-height:1.15;margin-top:4px;font-variant-numeric:tabular-nums}
.ld{font-size:13px}
.was{font-size:12px;font-weight:600}.was.worse{color:var(--r)}.was.better{color:var(--g)}.was.flat{color:var(--mut)}
.lr{font-size:12px;color:var(--mut);margin-top:6px;line-height:1.35;border-top:1px solid color-mix(in srgb,var(--c) 25%,transparent);padding-top:6px}
.ld{color:var(--mut)}
/* checklists */
.chk{list-style:none;padding:0;margin:0}
.chk li{display:grid;grid-template-columns:14px minmax(0,1fr) auto;gap:10px;align-items:center;padding:10px 0;border-top:1px solid var(--line)}
.chk small{display:block;color:var(--mut);font-size:13px}
.dot{width:12px;height:12px;border-radius:50%;border:2px solid var(--n)}.hit .dot{background:var(--g);border-color:var(--g)}
.yn{font-weight:700;font-size:14px;color:var(--mut)}.hit .yn{color:var(--g)}
.chk small.dk{display:flex;flex-direction:column;font-size:12px;margin-top:2px}
/* fed rows */
.frows{list-style:none;padding:0;margin:0}
.frow{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:center;padding:9px 0;border-top:1px solid var(--line);font-size:15px}
.frow small{display:block;font-size:12px;color:var(--mut)}
/* metric rows */
summary{list-style:none;cursor:pointer}summary::-webkit-details-marker{display:none}
.mrow{border-top:1px solid var(--line)}
.mrow summary{display:grid;grid-template-columns:5px minmax(0,1fr) 64px auto;gap:10px;align-items:center;padding:10px 0;min-height:54px}
.bar{align-self:stretch;border-radius:3px;background:var(--c)}
.mn{font-size:15px;font-weight:500;line-height:1.25}.mn small{display:block;font-size:12px;color:var(--mut);font-weight:400}
.mv{display:flex;flex-direction:column;align-items:flex-end;gap:3px;max-width:44vw}
.mv .arr{white-space:normal;text-align:right;line-height:1.25}
.mv .pill{font-size:15px}
.mrow p{margin:0 0 8px;font-size:14px}
.gsec{padding-top:18px;padding-bottom:14px;border-bottom:1px solid var(--line)}
.gcat{margin:6px 0}
.gnm{display:flex;flex-direction:column;gap:1px;min-width:0}
.gtr{font-size:12px;font-weight:600}.gtr.worse{color:var(--r)}.gtr.better{color:var(--g)}.gtr.flat{color:var(--mut);font-weight:500}
.tmap{margin:6px 0 14px}.tmt{display:flex;flex-direction:column;margin-bottom:6px}.tmt b{font-size:15px}.tmt span{font-size:12.5px;color:var(--mut)}
.tmg{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.tm{border-radius:12px;padding:10px;background:var(--cb);border:1px solid color-mix(in srgb,var(--c) 25%,transparent)}
.tmh{display:flex;align-items:baseline;gap:6px;margin-bottom:4px}.tmh b{font-size:22px;color:var(--c);line-height:1}.tmh span{font-size:12.5px;font-weight:700;line-height:1.2}
.tml{display:flex;flex-direction:column;gap:2px}.tml a{font-size:12.5px;color:var(--ink);text-decoration:none;line-height:1.3}
.tml a::before{content:"";display:inline-block;width:7px;height:7px;border-radius:50%;margin-right:5px;background:var(--g);vertical-align:1px}
.tml a.tm-red::before{background:var(--r)}.tml a.tm-yellow::before{background:var(--y)}
.tmm{font-size:12px;color:var(--mut)}
.gcat>summary{display:grid;grid-template-columns:5px minmax(0,1fr) auto 14px;gap:10px;align-items:center;padding:10px 10px 10px 0;min-height:48px;
  background:var(--cb);border-radius:10px;overflow:hidden;border:1px solid color-mix(in srgb,var(--c) 22%,transparent)}
.gcat>summary .bar{align-self:stretch;height:auto;border-radius:0}
.gcat.s-grey>summary{background:var(--card);border-color:var(--line)}
.gcat>summary .gc{background:var(--bg);color:var(--c);border:1px solid color-mix(in srgb,var(--c) 40%,transparent)}
.gcat>summary b{font-size:16px;font-weight:700}.gcat>summary::after{content:"\\25BE";color:var(--mut);font-size:13px;transition:transform .15s}
.gcat[open]>summary::after{transform:rotate(180deg)}.gcat .mrow{margin-left:14px}
.gcs{display:flex;gap:5px}.gc{min-width:26px;text-align:center;border-radius:7px;padding:3px 7px;font-weight:700;font-size:13px;background:var(--cb);color:var(--c)}
.spark{display:block}.spark polyline{fill:none;stroke:var(--mut);stroke-width:1.5;vector-effect:non-scaling-stroke;opacity:.8}.spark circle{fill:var(--ink)}
.spark.g{width:64px;height:28px}
/* tiles */
.tiles{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.tile{background:var(--cb);border-radius:14px;padding:12px;border:1px solid color-mix(in srgb,var(--c) 25%,transparent)}
.tn{font-size:14px;font-weight:700;color:var(--c)}.tn small{font-weight:500;color:var(--mut)}
.tp{font-family:'Inter Tight',sans-serif;font-size:24px;font-weight:800;font-variant-numeric:tabular-nums}
.spark.t{width:100%;height:28px;margin:2px 0 4px}
.tc{display:flex;gap:10px;flex-wrap:wrap;font-size:13px;font-weight:600}.tc i{font-style:normal;font-weight:400;color:var(--mut)}
.tf{font-size:12px;color:var(--mut)}
.ratios{font-size:13px;margin:12px 0 4px}
.fine{font-size:12px;margin:8px 0 12px}
/* what changed */
/* bottom line briefing */
.bl{padding-top:18px;padding-bottom:14px;border-bottom:1px solid var(--line)}
.bl h2{font-size:22px;margin-bottom:8px}
.blh{border-radius:12px;padding:12px 14px;background:var(--cb);border-left:5px solid var(--c)}
.blh b{display:block;font-size:17px;line-height:1.3;color:var(--ink);text-wrap:pretty}
.blh .arr{display:block;margin-top:4px;font-size:13px}
.todo,.top3,.trip,.okl{list-style:none;padding:0;margin:0}
.todo li{display:grid;grid-template-columns:104px minmax(0,1fr);gap:10px;padding:8px 0;border-top:1px solid var(--line);font-size:14.5px;line-height:1.35}
.todo li:first-child{border-top:0}.todo b{font-size:13px;color:var(--mut);font-weight:600}
.top3{display:grid;gap:8px}
.top3 li{border-radius:12px;background:var(--card);border-left:5px solid var(--c)}
.top3 a,.top3 li>div{display:grid;grid-template-columns:26px minmax(0,1fr);gap:8px;padding:11px 12px;color:inherit;text-decoration:none}
.top3 .bn{width:24px;height:24px;border-radius:50%;background:var(--c);color:#fff;font-weight:800;font-size:13px;display:flex;align-items:center;justify-content:center}
.top3 b{display:block;font-size:15.5px;line-height:1.3}
.top3 .bv{display:inline-block;margin:4px 0 2px;padding:2px 8px;border-radius:7px;background:var(--cb);color:var(--c);font-weight:700;font-size:13px;font-variant-numeric:tabular-nums}
.top3 p{margin:2px 0 0;font-size:13.5px;line-height:1.4;color:var(--mut)}
.top3 small{display:block;margin-top:4px;font-size:12.5px;color:var(--mut)}
.fine{font-size:12.5px;margin:6px 0 0}
.trip li a{display:block;padding:9px 0;border-top:1px solid var(--line);color:inherit;text-decoration:none}
.trip li:first-child a{border-top:0}
.trip .tt{display:flex;justify-content:space-between;gap:10px;align-items:baseline;font-size:14.5px}
.trip .tt span{font-size:13px;color:var(--mut);white-space:nowrap;font-variant-numeric:tabular-nums}
.trb{height:8px;border-radius:5px;margin:6px 0 4px;background:linear-gradient(90deg,var(--ybg),var(--rbg));overflow:hidden}
.trb i{display:block;height:100%;border-radius:5px;background:linear-gradient(90deg,var(--y),var(--r))}
.trip small{font-size:12px;font-weight:600}.trip small.worse{color:var(--r)}.trip small.better{color:var(--g)}.trip small.flat{color:var(--mut)}
.okl{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:8px}
.okl a{display:block;height:100%;padding:9px 11px;border-radius:10px;background:var(--gbg);color:inherit;text-decoration:none;font-size:13.5px;line-height:1.3}
.okl b{display:block;color:var(--g);font-weight:600}.okl span{font-size:12.5px;color:var(--mut);font-variant-numeric:tabular-nums}
.slowb{font-size:13px;line-height:1.45;color:var(--mut);background:var(--card);border-radius:10px;padding:10px 12px;margin:12px 0 0}
.slowb b{color:var(--ink)}
.sell{margin:10px 0 4px;padding:10px 12px;border-radius:12px;background:var(--cb);border-left:4px solid var(--c)}
.sell .sk{display:block;font-size:12px;font-weight:600;color:var(--mut);text-transform:uppercase;letter-spacing:.04em}
.sell b{display:block;font-size:15.5px;margin:2px 0;color:var(--c)}.sell p{margin:0;font-size:13.5px;line-height:1.4}
.shist{margin:12px 0 4px;padding:10px 12px 6px;border-radius:12px;background:var(--card)}
.shh{display:flex;flex-direction:column;gap:2px;margin-bottom:6px}.shh b{font-size:14px}.shh span{font-size:12.5px;color:var(--mut);line-height:1.35}
.shist svg{display:block;width:100%;height:auto;overflow:visible}
.dread{margin:4px 0 8px;padding:8px 10px;border-radius:10px;background:var(--card);font-size:13.5px;line-height:1.4}
.howto{margin-top:10px;font-size:13.5px}.howto summary{cursor:pointer;font-weight:600;color:var(--mut)}
.howto ol{margin:6px 0 0;padding-left:20px;line-height:1.45}.howto li{margin:4px 0}
.chg{padding-top:16px;padding-bottom:6px;border-bottom:1px solid var(--line)}
.chh{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:8px;margin-bottom:10px}
.chh h2{margin:0}
.chips{display:flex;gap:4px;background:var(--card);border-radius:999px;padding:3px;border:1px solid var(--line)}
.chips button{font:600 13px Inter,system-ui,sans-serif;border:0;background:none;color:var(--mut);padding:8px 10px;border-radius:999px;min-height:36px;cursor:pointer}
.chips button.on{background:var(--ink);color:var(--bg)}
.chips button:focus-visible{outline:2px solid var(--ink);outline-offset:2px}
.cc{display:block;margin-top:2px;font-size:13px}.cc .arr{font-size:13px;margin-right:10px}
.chl{list-style:none;padding:0;margin:0 0 8px}
.chl li{display:grid;grid-template-columns:20px minmax(0,1fr);gap:6px;padding:7px 0;border-top:1px solid var(--line);font-size:14px;line-height:1.35}
.chl li.n{display:block;color:var(--mut)}
#chmore summary{font-size:14px;font-weight:600;padding:8px 0;color:var(--mut)}
/* odds */
.odd{background:var(--card);border-radius:14px;padding:12px;margin:0 0 10px}
.obars,.olater,.pml{list-style:none;padding:0;margin:6px 0 0}
.obars li{display:grid;grid-template-columns:minmax(0,1.2fr) minmax(0,1fr) 44px;gap:8px;align-items:center;padding:5px 0;font-size:14px}
.obars b{text-align:right;font-variant-numeric:tabular-nums}
.olater li{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap;padding:6px 0;border-top:1px solid var(--line);font-size:13.5px}
.olater span{color:var(--mut)}
.pml li{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:center;padding:9px 0;border-top:1px solid var(--line)}
.pml small{display:block;color:var(--mut);font-size:12px;line-height:1.3;margin-top:2px}
.oy{display:flex;flex-direction:column;align-items:flex-end;gap:3px}.oy .pill{font-size:15px;min-width:52px}
/* recession watch */
.rwl{list-style:none;padding:0;margin:0;display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
.rwl li{display:grid;grid-template-columns:14px minmax(0,1fr);gap:8px;align-items:start;padding:10px;border-radius:12px;background:var(--card);font-size:14px;line-height:1.25}
.rwl small{display:block;color:var(--mut);font-size:12px;margin-top:3px}
.rl{width:12px;height:12px;border-radius:50%;border:2px solid var(--n);margin-top:2px}
.rwl .rst{display:inline-block;margin-left:6px;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:.04em;color:var(--mut)}
.rwl small.rrule{font-size:11.5px;opacity:.85;font-style:italic}
.rwl li.ok .rl{background:var(--g);border-color:var(--g)}.rwl li.ok .rst{color:var(--g)}
.rwl li.near{background:var(--ybg)}.rwl li.near .rl{background:var(--y);border-color:var(--y)}.rwl li.near .rst,.rwl li.near b{color:var(--y)}
.rwl li.lit .rst{color:var(--r)}
.rwl li.lit{background:var(--rbg)}.rwl li.lit .rl{background:var(--r);border-color:var(--r)}.rwl li.lit b{color:var(--r)}
.verdict .arr{margin-left:6px}
/* liquidity */
.bcards{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin-bottom:12px}
.bcard{background:var(--cb);border-radius:14px;padding:10px;border:1px solid color-mix(in srgb,var(--c) 25%,transparent)}
.bh{display:flex;justify-content:space-between;align-items:baseline;gap:6px;flex-wrap:wrap;font-size:14px}.bh b{color:var(--c)}.bh span{font-size:12px;color:var(--mut);font-variant-numeric:tabular-nums}
.bs{display:flex;align-items:center;gap:8px;margin:4px 0 6px;flex-wrap:wrap}
.bn{font-family:'Inter Tight',sans-serif;font-weight:800;font-size:30px;line-height:1}.bn small{font-size:14px;color:var(--mut);font-weight:600}
.dots{display:grid;grid-template-columns:repeat(3,9px);gap:3px}.dots i{width:9px;height:9px;border-radius:50%;border:1.5px solid var(--c)}.dots i.on{background:var(--c)}
.bcard .pill{display:block;font-size:12px;white-space:normal;line-height:1.25;padding:5px 6px;background:color-mix(in srgb,var(--c) 16%,var(--bg))}
.blk{display:block;font-size:11.5px;line-height:1.3;margin-top:6px;color:var(--r);font-weight:600}
.guards{list-style:none;padding:0;margin:0 0 14px}
.guards li{display:grid;grid-template-columns:22px minmax(0,1fr);gap:6px;padding:8px 0;border-top:1px solid var(--line);font-size:14.5px}
.guards small{display:block;color:var(--mut);font-size:12.5px}
.gk{font-weight:800}.guards .ok .gk{color:var(--g)}.guards .bad .gk{color:var(--r)}.guards .bad b{color:var(--r)}
.bmx{width:100%;border-collapse:collapse;font-size:14px;margin:0 0 4px}
.bmx th,.bmx td{padding:7px 4px;border-top:1px solid var(--line);text-align:center}
.bmx thead th{font-size:12px;color:var(--mut);font-weight:600;border-top:0}
.bmx tbody th{text-align:left;font-weight:600;width:46%}.bmx tbody th small{display:block;font-weight:400;font-size:11.5px;color:var(--mut);line-height:1.3}
.bmx td.y{color:var(--g);background:color-mix(in srgb,var(--g) 10%,transparent);font-weight:800}
.bmx td.n{color:var(--r);background:color-mix(in srgb,var(--r) 7%,transparent);font-weight:800}
.lead{background:var(--card);border-radius:14px;padding:12px;margin:0 0 6px}
.leadc{width:100%;height:auto;display:block}
.leadc .fut{fill:var(--ink);opacity:.06}.leadc .zero{stroke:var(--mut);stroke-width:1;opacity:.5}
.leadc .la{fill:var(--ink);opacity:.22}.leadc .bl{fill:none;stroke:var(--dale);stroke-width:2}
.leadc .now{stroke:var(--ink);stroke-width:1;stroke-dasharray:3 3}.leadc .ax{font-size:10px;fill:var(--mut)}
.leg{display:flex;flex-wrap:wrap;gap:4px 14px;font-size:12px;margin:6px 0 0}.leg span{display:flex;align-items:center;gap:6px}
.leg i{width:14px;height:8px;border-radius:2px}.leg .k1{background:var(--ink);opacity:.3}.leg .k2{background:var(--dale);height:3px}
/* layoffs chart */
.djc{background:var(--card);border-radius:14px;padding:12px;margin:0 0 6px}
.djh{display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:6px;font-size:15px}
.bars{width:100%;height:auto;display:block}
.bars .fb{fill:var(--ink);opacity:.72}.bars .pb{fill:var(--ink);opacity:.25}.bars .gb{fill:none;stroke:var(--mut);stroke-width:1;stroke-dasharray:2 2}
.bars .avg{stroke:var(--r);stroke-width:1.5;stroke-dasharray:4 3}
.bars .ax{font-size:10px;fill:var(--mut)}
.djs{font-size:13.5px;margin:8px 0 2px}.djc a{color:inherit}
.wc{background:var(--card);border-radius:14px;padding:12px;margin:0 0 6px}
.fine0{font-size:12px}
.wcl{list-style:none;padding:0;margin:8px 0 0}
.wcl li{display:grid;grid-template-columns:minmax(0,1fr) 46px 88px;gap:8px;align-items:center;padding:6px 0;border-top:1px solid var(--line)}
.wcn span{display:block;font-size:14px;line-height:1.25}
.track{position:relative;height:7px;border-radius:4px;background:color-mix(in srgb,var(--mut) 18%,transparent);margin-top:4px}
.track i{display:block;height:100%;border-radius:4px;background:var(--c)}
.track b{position:absolute;left:66.67%;top:-3px;width:2px;height:13px;background:var(--ink);opacity:.55}
.wcl .pill{font-size:14px;padding:3px 0}
.wca{text-align:right}
/* watchlist */
.wrow{border-top:1px solid var(--line)}
.wgrp{border-top:1px solid var(--line)}
.wgrp>summary{list-style:none;cursor:pointer;display:flex;align-items:center;gap:8px;padding:12px 2px;flex-wrap:wrap}
.wgrp>summary::-webkit-details-marker{display:none}
.wgrp>summary b{font-size:16.5px}
.wgrp>summary .wgn{font-size:12.5px;color:var(--mut);flex:1;min-width:150px}
.wgrp>summary::after{content:"";width:8px;height:8px;border-right:2px solid var(--mut);border-bottom:2px solid var(--mut);transform:rotate(-45deg);transition:transform .2s;margin-right:4px}
.wgrp[open]>summary::after{transform:rotate(45deg)}
.wgrp .wlist{padding-left:8px;border-left:3px solid var(--line);margin-bottom:8px}
.wsort{display:flex;align-items:center;gap:6px;margin:4px 0 8px;flex-wrap:wrap}
.wsort span{font-size:12.5px;color:var(--mut);margin-right:2px}
.wsort button{font:inherit;font-size:13px;font-weight:600;padding:6px 12px;border-radius:999px;border:1px solid var(--line);background:var(--card);color:var(--ink);cursor:pointer}
.wsort button.on{background:var(--ink);color:var(--bg);border-color:var(--ink)}
.wmain{display:grid;grid-template-columns:minmax(0,1fr) 60px 92px 104px;gap:8px;align-items:center;padding:10px 0;min-height:62px}
.tkc{display:flex;flex-direction:column}.tk{font-weight:800;font-family:'Inter Tight',sans-serif;font-size:17px;line-height:1.2}
.tkc small{font-size:12px;color:var(--mut);line-height:1.3}
.spark.w{width:60px;height:30px}
.px{display:flex;flex-direction:column;align-items:flex-end;font-size:15px;font-weight:600;font-variant-numeric:tabular-nums;white-space:nowrap;line-height:1.3}
.px small{font-size:12px;font-weight:500}
.pill.sig{font-size:12.5px;white-space:normal;line-height:1.2;padding:7px 6px}
.kv{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:6px 16px;margin:0 0 12px;padding:10px 12px;background:var(--card);border-radius:10px;font-size:14px}
.kv div{display:flex;justify-content:space-between;gap:8px}.kv dt{color:var(--mut)}.kv dd{margin:0;text-align:right;font-variant-numeric:tabular-nums}
footer{padding:20px 0 calc(env(safe-area-inset-bottom) + 28px);font-size:13px;color:var(--mut)}
footer a,.lede a{color:inherit}
@media (max-width:380px){.wmain{grid-template-columns:minmax(0,1fr) 88px 96px}.spark.w{display:none}.kv{grid-template-columns:minmax(0,1fr)}}
@media (max-width:430px){.kv{grid-template-columns:minmax(0,1fr)}}
@media (min-width:640px){.lights{grid-template-columns:repeat(3,minmax(0,1fr))}.tiles{grid-template-columns:repeat(3,minmax(0,1fr))}.kpis{grid-template-columns:repeat(4,minmax(0,1fr))}}
</style></head><body>"""

def write_icon(path):
    """180x180 PNG app icon: three status lights on a dark tile. Stdlib only."""
    W = H = 180
    bg = (15, 26, 20); cols = [(88, 214, 141), (255, 201, 77), (255, 138, 127)]
    centers = [(50, 90), (90, 90), (130, 90)]
    raw = bytearray()
    for y in range(H):
        raw.append(0)
        for x in range(W):
            px = bg
            for (cx, cy), c in zip(centers, cols):
                dd = (x - cx) ** 2 + (y - cy) ** 2
                if dd <= 15 ** 2: px = c
                elif dd <= 17 ** 2: px = tuple(int(a * .45 + b * .55) for a, b in zip(c, bg))
            raw += bytes(px)
    def chunk(t, b): return struct.pack(">I", len(b)) + t + b + struct.pack(">I", zlib.crc32(t + b) & 0xffffffff)
    png = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", W, H, 8, 2, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(bytes(raw), 9)) + chunk(b"IEND", b"")
    open(path, "wb").write(png)

FAV_COLORS = {"green": ((34, 197, 94), (12, 92, 46)), "yellow": ((250, 190, 40), (138, 90, 0)),
              "red": ((239, 68, 58), (140, 28, 20)), "grey": ((156, 163, 175), (75, 85, 99))}

def write_favicon(path, tone):
    """64x64 PNG tab icon: one status lamp in the regime color, transparent corners. Stdlib only."""
    W = H = 64; fill, rim = FAV_COLORS[tone]; cx = cy = 31.5; R0, R1 = 30.0, 25.5
    raw = bytearray()
    for y in range(H):
        raw.append(0)
        for x in range(W):
            dd = math.hypot(x - cx, y - cy)
            a = max(0.0, min(1.0, R0 + 0.5 - dd))          # anti-aliased outer edge
            k = max(0.0, min(1.0, R1 + 0.5 - dd))          # inner fill vs rim
            c = tuple(int(f * k + r * (1 - k)) for f, r in zip(fill, rim))
            hl = max(0.0, 1 - math.hypot(x - 24, y - 22) / 13) * 0.45 * k   # small highlight
            c = tuple(int(v + (255 - v) * hl) for v in c)
            raw += bytes(c + (int(255 * a),))
    def chunk(t, b): return struct.pack(">I", len(b)) + t + b + struct.pack(">I", zlib.crc32(t + b) & 0xffffffff)
    png = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", W, H, 8, 6, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(bytes(raw), 9)) + chunk(b"IEND", b"")
    open(path, "wb").write(png)

if __name__ == "__main__":
    build()
