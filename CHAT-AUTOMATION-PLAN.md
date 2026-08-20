# Chat-Replay Automation — Plan

## Goal

Every VOD that flows through this pipeline automatically gets its Twitch chat
downloaded, stored in Supabase, and linked to the site — so chat replay appears
with **zero manual steps**, for both live recordings and backfilled past VODs.

## The key idea

Chat lives in Supabase keyed by **Twitch VOD id**. The site shows chat when a
VOD record has a `twitch_vod_id` + `has_chat`. Today those come from a hand-edited
`scripts/chat-map.json` in the site repo. To automate, we move the link into a
Supabase table (`vod_links`) that the automation writes and the site reads at
build time — so the automation never has to commit to the site repo.

The **upload-watcher** is the single chokepoint where a VOD's Archive id
(`<itemId>/<filename>`) is born. That's where we ingest + link.

## Channel isolation — Nymphelia is never touched

The scripts are shared (each runs per-channel via `-Channel`), so **every change is
written as a strict no-op unless a channel opts in.** Guarantees:

1. **One feature flag.** All new logic in `upload-watcher.ps1` and
   `download-twitch-vod.ps1` lives inside `if ($cfg.chatReplay) { … }`. Only
   `channels.minorikyun` sets `chatReplay: true`. Nymphelia's block has no such
   key → the new code never runs for its watcher; its path is byte-for-byte the
   same as today.
2. **Config edits are per-channel.** The `chatReplay` / `supabase` / `twitchLogin`
   keys are added **only** under `channels.minorikyun`. Nymphelia's block is left
   exactly as-is. All new keys are optional (absent = off).
3. **Additive only.** New code goes inside the flag guard; new helpers are *added*
   to `common.ps1` (existing functions untouched). With the flag off, control flow
   is identical to today — no behavior change, no new log lines for Nymphelia.
4. **New files are inert.** `lib/ingest-chat.js` and `chat-pending-links.json` are
   only invoked/read from inside the Minorikyun gate.
5. **Different site + DB.** The `fetch-vods.js` / schema changes are in Minorikyun's
   site repo and Supabase project (Vercel `prj_HMzncLoQUUhLCSXJRV36IyHhj7Vg`), not
   Nymphelia's (`prj_KpWyYCcKOVSwNDvr7xbEx6eO226u`). And the `fetch-vods.js` query is
   itself gated on the Supabase env vars being present, so it's a no-op on any build
   where they aren't set — safe even if the two sites ever shared a codebase.
6. **Untouched scripts.** `recorder.ps1`, `intake-watcher.ps1`, `install.ps1`, and
   every `.bat` stay as they are. Only `upload-watcher.ps1`,
   `download-twitch-vod.ps1`/`batch-download.ps1`, and `lib/common.ps1` (additive)
   change.

**Isolation test before shipping:** run `download-twitch-vod -Channel nymphelia`
and tail the log — confirm no chat/ingest lines appear and the flow is unchanged.

## Data flow

```
LIVE:  recorder → intake → approved\ → upload-watcher ─┐  (resolve Twitch VOD id by title+date)
PAST:  download-twitch-vod  (Twitch id KNOWN) ─────────┤  (ingest now; stash stem→id for the link)
                                                        ▼
                                            lib/ingest-chat.js  (Node, no deps)
                                              1. resolve/accept twitch_vod_id
                                              2. download chat  (GQL offset pagination + dedupe)
                                              3. snapshot 7TV/BTTV/FFZ + Twitch badges (GQL)
                                              4. write Supabase (service key) via REST:
                                                   chat_messages · chat_assets · vod_links
                                                        │
     site build (Vercel hook, already fired) ── fetch-vods.js reads vod_links ─→ has_chat + twitch_vod_id
```

## Pieces to build

### 1. Supabase — new `vod_links` table
`archive_vod_id text primary key` → `twitch_vod_id text not null`. RLS: public
read only (writes via service key). One-time SQL, added to the site repo's
`supabase/schema.sql`.

### 2. Site — `fetch-vods.js` reads links from Supabase
At build, after building records from Archive.org, query `vod_links` (anon key)
and stamp `twitch_vod_id` + `has_chat` onto matching records. Keep `chat-map.json`
as a manual override (merge both; DB wins). **Requires** `REACT_APP_SUPABASE_URL`
and `REACT_APP_SUPABASE_ANON_KEY` in the Vercel project's env vars.

### 3. Automation — `lib/ingest-chat.js` (new, pure Node, dependency-free)
Talks to Supabase via its REST API (no `npm install` needed in this repo).

```
node lib/ingest-chat.js --channel minorikyun --archive-id "<itemId>/<file>.mp4" [--twitch-id 123]
```
- If `--twitch-id` omitted → resolve via GQL `videos` list, matching the filename
  title + nearest date (the same title-led, ~1-day-offset logic the site's
  `match-chat.js` uses).
- Idempotent: if chat for that twitch id already exists, skip the re-download and
  just ensure the `vod_links` row.
- Download chat with the **offset-based** pagination (cursor pagination is blocked
  by Twitch's integrity check) + comment-id dedupe.
- Refresh the emote/badge snapshot at most once/day (channel emotes rarely change).
- Reads Supabase URL + **service key** from this repo's `config.json` (see §6).

### 4. `upload-watcher.ps1` — hook after a successful upload
Right after `Upload OK` / IA-visible, before `Trigger-Vercel`:
- Gate on a per-channel `chatReplay: true` flag (off by default).
- Look up the filename stem in `chat-pending-links.json`; if found use that
  twitch id, else let `ingest-chat.js` resolve by title/date.
- `node lib\ingest-chat.js --channel <login> --archive-id "<itemId>/<name>"` —
  **non-fatal** (log + continue; the deploy still fires so the video is never
  blocked on chat). The existing +1h redeploy catches a late/failed ingest.

### 5. `download-twitch-vod.ps1` / `batch-download.ps1` — hook after download
The Twitch id is known here. After streamlink finishes:
- Ingest chat immediately (beats the ~60-day Twitch expiry, important for old VODs).
- Record `stem → twitch_id` in `chat-pending-links.json` so the upload-watcher
  creates the `vod_links` row once the file reaches Archive.org.

### 6. Config — `config.json` (gitignored, already holds secrets)
Per-channel (so each channel keeps its own DB/site):
```jsonc
"minorikyun": {
  ...
  "chatReplay": true,
  "supabase": { "url": "https://xxx.supabase.co", "serviceKey": "sb_secret_..." },
  "twitchLogin": "minorikyun"   // defaults to `channel` lowercased
}
```

## Behavior / guarantees
- Chat ingest runs **before** the deploy, so the first build already shows chat;
  on failure the video still deploys and the next cycle / +1h redeploy retries.
- Everything is idempotent (safe to re-run; replaces a VOD's messages, upserts links).
- Multi-channel ready: `chatReplay` + `supabase` are per-channel, so nymphelia can
  opt in later with its own project.

## What you'll need to do (one-time)
1. Run the `vod_links` SQL in Supabase (I'll provide it).
2. Add `REACT_APP_SUPABASE_URL` + `REACT_APP_SUPABASE_ANON_KEY` to Vercel env (site project).
3. Add the `supabase`/`chatReplay` block to this repo's `config.json`.

## Verification
- Dry-run: `node lib/ingest-chat.js --channel minorikyun --archive-id "<an existing archived VOD>"`
  → confirm chat_messages + vod_links appear, then a rebuild shows chat on that VOD.
- Real: backfill a recent VOD via `download-twitch-vod` → approve/upload → confirm
  the link is created and chat shows after the deploy.
