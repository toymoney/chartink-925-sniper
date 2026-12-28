# chartink-925-sniper — S1 only

One strategy, one workflow, no manual steps. Status goes to Telegram.

**S1 (`chartink_925_sniper.py`)**: from 09:17:02 to 09:30 IST it scans the mid/small-cap universe through Upstox (1-min candle 2 volume > candle 1) and sends at most **one** pick a day, then tracks it. At EOD it audits the pick and the top 20 finalists into `records/chartink_925_audit.csv`.

| Time (IST, Mon-Fri) | What runs |
|---|---|
| 08:30 | morning start (waits for 09:17) |
| 08:55 | backup morning start (exits if the scan already ran; Telegram warning if no scan happened) |
| 15:48 | EOD audit |
| 16:18 | backup EOD audit (skips if already saved) |

Workflow: `.github/workflows/chartink_925_sniper.yml`. Secrets: `UPSTOX_ACCESS_TOKEN`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`. The Upstox token is the only thing that can need refreshing.

## Retired on 28 Dec 2026
- S2, S3, S4 scanners and the one-off studies are in `archive/` with no workflow. Their past records stay in `records/`.
- The separate `toymoney/Uccircuit` (uc-radar) repo was retired the same day; its workflows were removed and its recorded data kept. Its 40-day replay found the 9:25-list pick at 20% wins vs ~37% needed to break even.
