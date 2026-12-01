# sh-dash-k7
Market Stress Dashboard

Rebuilt every hour by `build.py` (GitHub Actions) and published to GitHub Pages.

Files you can edit on GitHub (the page rebuilds a few minutes after you save):

| File | What it does |
|---|---|
| `watchlist.txt` | Tickers in the Watchlist section |
| `holdings.txt` | Your portfolio weights, compared with the KISS-style targets. Weights only: the page is public |
| `triggers.txt` | Manual crisis switches (cyber, Taiwan, anything else). Each line turns one on |
| `events.txt` | Your own dates for the "Next 14 days" calendar |
| `regime_override.txt` | Force the overall regime to GREEN, YELLOW or RED |

Test locally with sample data: `MOCK=1 python build.py`, then open `site/index.html`.
