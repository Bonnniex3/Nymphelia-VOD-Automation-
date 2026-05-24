# NympheliaVOD Automation

Local pipeline that records Twitch streams, uploads them to the Internet
Archive after a manual approval gate, and triggers a Vercel rebuild of the
companion VOD site ([Nymphelia-VODS](https://github.com/Bonnniex3/Nymphelia-VODS)).

Built specifically for the [NympheliaVOD](https://vods.nymphelia.co) archive,
but the scripts are generic — point them at any Twitch channel and any IA
collection you own and they'll work.

Runs entirely on a Windows PC as three background Scheduled Tasks. No cloud,
no extra services, no port forwarding.

## Pipeline

```
Twitch live ─► streamlink ─► incoming\<name>.ts
                                  │
                                  │ intake-watcher waits ~30s for file stability,
                                  │ then remuxes .ts -> .mp4 (faststart) via ffmpeg
                                  ▼
                            pending\<name>.mp4
                                  │
                                  │ you / a mod approve via .bat or drag-drop
                                  ▼
                  approved\<collection>\<name>.mp4
                                  │
                                  │ upload-watcher: ia upload -> Vercel deploy hook
                                  │ -> queues a +1h redeploy to catch the IA thumbnail
                                  ▼
                            archived\<name>.mp4
```

## Requirements

- Windows 10/11
- [Streamlink](https://streamlink.github.io/install.html) (`winget install streamlink`)
- [ffmpeg](https://www.gyan.dev/ffmpeg/builds/) on PATH (or pointed to via `config.json`)
- [Internet Archive CLI](https://archive.org/developers/internetarchive/installation.html):
  `pip install internetarchive` and then `ia configure` once
- A Vercel project with a [Deploy Hook](https://vercel.com/docs/deployments/deploy-hooks) URL

## Install

```powershell
cd path\to\vod-automation
copy config.example.json config.json
notepad config.json                     # fill in your channel, IA collections, Vercel hook
powershell -ExecutionPolicy Bypass -File .\install.ps1
```

`install.ps1`:
- creates `C:\vods\{incoming,pending,approved,archived,rejected,redeploy-queue}`
  (or wherever `config.json` says)
- creates per-collection subfolders under `approved\` (e.g. `approved\asmr\`)
- registers three "At log on" scheduled tasks
- starts them immediately

## Daily use

When the streamer is live: nothing. When the stream ends, the intake watcher
remuxes the recording to MP4 and an Explorer window opens to `C:\vods\pending\`
with the new file. Then:

- **`approve.bat`** — interactive picker (which file + which collection)
- **`approve-<collection>.bat`** — one-click for the oldest pending file
- **`reject.bat`** — move to `rejected\`, never uploaded
- or just drag from `pending\` into `approved\<collection>\` manually

The upload-watcher takes it from there: uploads to IA, fires the Vercel deploy
hook, queues a +1h redeploy so IA's auto-generated thumbnail makes it into the
site build, and moves the file to `archived\`.

## Bulk-download past VODs

If you need to backfill old Twitch VODs (or grab one the recorder missed):

```powershell
# Interactive (asks for URLs one at a time)
powershell -ExecutionPolicy Bypass -File .\batch-download.ps1

# Or from a list file:
powershell -ExecutionPolicy Bypass -File .\batch-download.ps1 -InputFile my-list.txt
```

Downloads go to `C:\Users\<you>\Videos\archive\` as proper MP4s. Format matches
the live recorder's, so you can drop them straight into `C:\vods\pending\` to
flow through the normal approval pipeline.

## Files

| File                       | What it does                                                              |
| -------------------------- | ------------------------------------------------------------------------- |
| `recorder.ps1`             | Streamlink loop. Always running. Writes `.ts` to `incoming\` while live.  |
| `intake-watcher.ps1`       | Detects finished `.ts`, remuxes to `.mp4`, moves to `pending\`.           |
| `upload-watcher.ps1`       | Detects approved files, `ia upload`, Vercel hook, queues +1h redeploy.    |
| `approve.bat`              | Interactive approval (pick file + collection).                            |
| `approve-<collection>.bat` | One-click approval to a specific collection.                              |
| `reject.bat`               | One-click reject.                                                         |
| `pause.bat` / `resume.bat` | Hard-stop or restore all three watchers.                                  |
| `status.bat`               | Quick health check + pending queue.                                       |
| `install.ps1`              | Register the three scheduled tasks at logon.                              |
| `uninstall.ps1`            | Remove the scheduled tasks. Leaves recordings and config alone.           |
| `batch-download.ps1`       | Bulk-download past VODs by URL/ID.                                        |
| `download-twitch-vod.ps1`  | Download a single past VOD interactively.                                 |
| `lib\common.ps1`           | Shared helpers (config, logging, remux, collection routing).              |

## Config

Edit `config.json` (copied from `config.example.json`):

- `channel` — Twitch handle (no `twitch.tv/` prefix)
- `paths.*` — relocate any of the working folders
- `streamlink.exe` — path to streamlink.exe (or `"streamlink"` if it's on PATH)
- `streamlink.outputTemplate` — recording filename pattern. Default produces
  filenames that the
  [Nymphelia-VODS](https://github.com/Bonnniex3/Nymphelia-VODS) site's
  `fetch-vods.js` parser understands.
- `ffmpegExe` — path to ffmpeg.exe (or `"ffmpeg"` if on PATH)
- `collections` — friendly name → IA item ID. Each becomes a subfolder under
  `approved\`. Drag a file into `approved\<name>\` and it ships to that
  collection.
- `itemRouting` / `defaultItemId` — fallback keyword routing for files dropped
  directly into `approved\` (without a subfolder).
- `vercelDeployHook` — your Vercel project's deploy-hook URL. **Secret.**
- `waitForThumbnail` — `false` by default so the immediate deploy fires fast.
  The queued +1h redeploy catches the IA thumbnail regardless.
- `delayedRedeployMinutes` — how long to wait before the catch-up deploy.

## Status & troubleshooting

```powershell
# All three should say "Running"
Get-ScheduledTask -TaskName 'NympheliaVOD-*' | Select TaskName,State

# Live-tail today's log
Get-Content "logs\$(Get-Date -Format yyyy-MM-dd).log" -Wait -Tail 20

# Restart everything (e.g. after a config or script edit)
Get-ScheduledTask -TaskName 'NympheliaVOD-*' | ForEach-Object {
    Stop-ScheduledTask  $_.TaskName
    Start-ScheduledTask $_.TaskName
}
```

Logs land in `logs\YYYY-MM-DD.log`, one file per day, tagged by stage
(`[recorder]`, `[intake]`, `[upload]`, `[remux]`, etc).

## Uninstall

```powershell
powershell -ExecutionPolicy Bypass -File .\uninstall.ps1
```

Removes the scheduled tasks. Leaves recordings, config, and folders alone.

## License

MIT — see [LICENSE](LICENSE).
