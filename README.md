# chartink-925-sniper — S1 + S2

Two strategies, two workflows, no manual steps. Status goes to Telegram. The uc-radar sweep (`BUY <SYMBOL> for UC`) runs from `toymoney/Uccircuit`.

**S2 (`s2_institutional_uc_scanner.py`)**: scans 09:16-13:32 IST for institutional-footprint UC setups (bigger stocks allowed than S1). Morning start 08:32 + backup 08:57, EOD audit 15:51. Workflow: `.github/workflows/s2_institutional_uc_scanner.yml`.

**S1 (`chartink_925_sniper.py`)**: from 09:17:02 to 09:30 IST it scans the mid/small-cap universe through Upstox (1-min candle 2 volume > candle 1) and sends at most **one** pick a day, then tracks it. At EOD it audits the pick and the top 20 finalists into `records/chartink_925_audit.csv`.

| Time (IST, Mon-Fri) | What runs |
|---|---|
| 08:30 | morning start (waits for 09:17) |
| 08:55 | backup morning start (exits if the scan already ran; Telegram warning if no scan happened) |
| 15:48 | EOD audit |
| 16:18 | backup EOD audit (skips if already saved) |

Workflow: `.github/workflows/chartink_925_sniper.yml`. Secrets: `UPSTOX_ACCESS_TOKEN`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`. The Upstox token is the only thing that can need refreshing.

## Retired on 28 Dec 2026
- S3, S4 and the one-off studies are in `archive/` (S2 was brought back the same evening) with no workflow. Their past records stay in `records/`.
- `toymoney/Uccircuit` (uc-radar) was retired that morning and brought back the same evening as a single workflow.
