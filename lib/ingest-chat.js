/*
 * ingest-chat.js — download a Twitch VOD's chat into Supabase and link it to a
 * site VOD. Pure Node (global fetch), talks to Supabase over its REST API, so
 * this repo needs no npm install.
 *
 *   node lib/ingest-chat.js --channel <key> --archive-id "<itemId>/<file>.mp4" [--twitch-id 123]
 *
 * - --twitch-id given  -> ingest that VOD's chat (used by backfills; id is known)
 * - --twitch-id absent -> resolve it from the filename's title+date via GQL
 * - --archive-id given -> also upsert a vod_links row (archive -> twitch)
 *
 * Gated: does nothing unless the channel has `chatReplay: true` and a
 * `supabase: { url, serviceKey }` block in config.json. Idempotent + non-fatal.
 */

const fs = require("fs");
const path = require("path");

const TWITCH_GQL = "https://gql.twitch.tv/gql";
const TWITCH_CLIENT_ID = "kimne78kx3ncx6brgo4mv6wki5h1ko";
const VIDEO_COMMENTS_HASH = "b70a3591ff0f4e0313d126c6a1502d79a1c02baebb288227c582044aa76adf6a";
const ASSETS_KEY = "__channel_assets__";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------------------------------------------------------------------------
// Args + config
// ---------------------------------------------------------------------------
function parseArgs(argv) {
  const a = {};
  for (let i = 0; i < argv.length; i++) {
    if (argv[i].startsWith("--")) {
      const key = argv[i].slice(2);
      a[key] = argv[i + 1] && !argv[i + 1].startsWith("--") ? argv[++i] : true;
    }
  }
  return a;
}
const args = parseArgs(process.argv.slice(2));
const CHANNEL_KEY = args.channel;
const ARCHIVE_ID = args["archive-id"] && args["archive-id"] !== true ? String(args["archive-id"]) : null;
let TWITCH_ID = args["twitch-id"] && args["twitch-id"] !== true ? String(args["twitch-id"]) : null;

if (!CHANNEL_KEY) fail("--channel is required");
if (!ARCHIVE_ID && !TWITCH_ID) fail("need --archive-id and/or --twitch-id");

const CONFIG = JSON.parse(fs.readFileSync(path.join(__dirname, "..", "config.json"), "utf8"));
const CH = (CONFIG.channels && CONFIG.channels[CHANNEL_KEY]) || null;
if (!CH) fail(`channel '${CHANNEL_KEY}' not found in config.json`);
if (!CH.chatReplay) {
  console.log(`[chat] chatReplay not enabled for '${CHANNEL_KEY}'; skipping.`);
  process.exit(0);
}
const SUPA = CH.supabase || {};
if (!SUPA.url || !SUPA.serviceKey) fail(`channels.${CHANNEL_KEY}.supabase.url/serviceKey missing`);
const TWITCH_LOGIN = (CH.twitchLogin || CH.channel || "").toLowerCase();

function fail(msg) {
  console.error(`[chat] ${msg}`);
  process.exit(2);
}

// ---------------------------------------------------------------------------
// Supabase REST
// ---------------------------------------------------------------------------
const REST = SUPA.url.replace(/\/$/, "") + "/rest/v1";
const H = { apikey: SUPA.serviceKey, Authorization: `Bearer ${SUPA.serviceKey}`, "Content-Type": "application/json" };

async function supaCount(table, filter) {
  const res = await fetch(`${REST}/${table}?${filter}&select=vod_id`, { headers: { ...H, Prefer: "count=exact", Range: "0-0" } });
  if (!res.ok && res.status !== 206) throw new Error(`count ${table} ${res.status}: ${(await res.text()).slice(0, 200)}`);
  const cr = res.headers.get("content-range") || "";
  const total = cr.includes("/") ? parseInt(cr.split("/")[1], 10) : 0;
  return isNaN(total) ? 0 : total;
}
async function supaDelete(table, filter) {
  const res = await fetch(`${REST}/${table}?${filter}`, { method: "DELETE", headers: { ...H, Prefer: "return=minimal" } });
  if (!res.ok) throw new Error(`delete ${table} ${res.status}: ${(await res.text()).slice(0, 200)}`);
}
async function supaUpsert(table, rows, onConflict) {
  const url = onConflict ? `${REST}/${table}?on_conflict=${onConflict}` : `${REST}/${table}`;
  const prefer = onConflict ? "resolution=merge-duplicates,return=minimal" : "return=minimal";
  const res = await fetch(url, { method: "POST", headers: { ...H, Prefer: prefer }, body: JSON.stringify(rows) });
  if (!res.ok) throw new Error(`upsert ${table} ${res.status}: ${(await res.text()).slice(0, 200)}`);
}

// ---------------------------------------------------------------------------
// Twitch GQL
// ---------------------------------------------------------------------------
async function gql(body, tries = 5) {
  for (let attempt = 1; attempt <= tries; attempt++) {
    try {
      const res = await fetch(TWITCH_GQL, { method: "POST", headers: { "Client-ID": TWITCH_CLIENT_ID, "Content-Type": "application/json" }, body: JSON.stringify(body) });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return await res.json();
    } catch (e) {
      if (attempt === tries) throw e;
      await sleep(500 * attempt);
    }
  }
}

async function resolveUserId(login) {
  const json = await gql({ query: "query($login:String!){user(login:$login){id}}", variables: { login } });
  return json && json.data && json.data.user ? json.data.user.id : null;
}

// Chat: paginate by advancing contentOffsetSeconds (cursor pagination is blocked
// by Twitch's integrity check) and dedupe by comment id.
function commentsRequest(videoID, offsetSeconds) {
  return [{ operationName: "VideoCommentsByOffsetOrCursor", variables: { videoID, contentOffsetSeconds: offsetSeconds || 0 }, extensions: { persistedQuery: { version: 1, sha256Hash: VIDEO_COMMENTS_HASH } } }];
}
async function downloadChat(twitchVodId) {
  const rows = [];
  const seen = new Set();
  let off = 0;
  let page = 0;
  while (true) {
    const json = await gql(commentsRequest(twitchVodId, off));
    if (json && json[0] && json[0].errors) {
      console.warn(`[chat]   GQL error at offset ${off}: ${json[0].errors[0] && json[0].errors[0].message}`);
      break;
    }
    const comments = json && json[0] && json[0].data && json[0].data.video ? json[0].data.video.comments : null;
    if (!comments || !comments.edges || comments.edges.length === 0) break;
    let maxOff = off;
    for (const edge of comments.edges) {
      const node = edge.node;
      if (!node || !node.message || seen.has(node.id)) continue;
      seen.add(node.id);
      const fragments = (node.message.fragments || []).map((f) => (f.emote ? { text: f.text, emote: { emoteID: f.emote.emoteID } } : { text: f.text }));
      const badges = (node.message.userBadges || []).map((b) => ({ setID: b.setID, version: b.version }));
      rows.push({ offset_seconds: node.contentOffsetSeconds || 0, commenter: node.commenter ? node.commenter.displayName || node.commenter.login : null, user_color: node.message.userColor || null, fragments, badges });
      if ((node.contentOffsetSeconds || 0) > maxOff) maxOff = node.contentOffsetSeconds;
    }
    page++;
    if (!comments.pageInfo || !comments.pageInfo.hasNextPage) break;
    if (maxOff <= off) break;
    off = maxOff + 1;
    if (page % 25 === 0) console.log(`[chat]   ...${rows.length} messages (@${Math.floor(off / 60)}min)`);
    await sleep(60);
  }
  rows.sort((a, b) => a.offset_seconds - b.offset_seconds);
  return rows;
}

// Resolve a Twitch VOD id from an archive filename by matching title + date.
const BOILERPLATE = new Set(["socials", "discord", "merch", TWITCH_LOGIN]);
function tokens(s) {
  return (s || "").toLowerCase().replace(/[^a-z0-9]+/g, " ").split(" ").filter((t) => t.length > 1 && !BOILERPLATE.has(t));
}
function titleScore(a, b) {
  const A = new Set(tokens(a)), B = new Set(tokens(b));
  if (!A.size || !B.size) return 0;
  let inter = 0;
  for (const t of A) if (B.has(t)) inter++;
  return inter / (A.size + B.size - inter);
}
function parseArchiveFilename(archiveId) {
  const file = archiveId.split("/").pop();
  const m = file.match(/^\[(\d{1,2})-(\d{1,2})-(\d{2,4})\]\s*(.*?)(?:\.mp4|\.mkv|\.webm)?$/i);
  if (!m) return { date: null, title: file.replace(/\.(mp4|mkv|webm)$/i, "") };
  let [, mo, d, y, title] = m;
  if (y.length === 2) y = "20" + y;
  return { date: `${y}-${mo.padStart(2, "0")}-${d.padStart(2, "0")}`, title };
}
async function resolveTwitchId(archiveId, login) {
  const { date, title } = parseArchiveFilename(archiveId);
  const query = `query($login:String!,$after:Cursor){user(login:$login){videos(first:100,type:ARCHIVE,sort:TIME,after:$after){edges{cursor node{id title publishedAt}}pageInfo{hasNextPage}}}}`;
  let after = null, best = null;
  for (let page = 0; page < 3; page++) {
    const json = await gql({ query, variables: { login, after } });
    const v = json && json.data && json.data.user && json.data.user.videos;
    if (!v) break;
    for (const e of v.edges) {
      const n = e.node;
      const score = titleScore(n.title, title);
      if (score < 0.5) continue;
      const delta = date ? Math.round((Date.parse(n.publishedAt.slice(0, 10)) - Date.parse(date)) / 86400000) : 0;
      if (date && Math.abs(delta) > 3) continue;
      const cost = Math.abs(delta - -1); // archive filenames run ~1 day behind Twitch UTC
      if (!best || score > best.score || (score === best.score && cost < best.cost)) best = { id: n.id, score, cost };
    }
    if (!v.pageInfo.hasNextPage || !v.edges.length) break;
    after = v.edges[v.edges.length - 1].cursor;
  }
  return best ? best.id : null;
}

// ---------------------------------------------------------------------------
// Emote / badge snapshot
// ---------------------------------------------------------------------------
async function getJson(url) {
  try {
    const res = await fetch(url);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return await res.json();
  } catch (e) {
    console.warn(`[chat]   ${url} -> ${e.message}`);
    return null;
  }
}
async function fetchTwitchBadges(login) {
  const query = `query($login:String!){badges{setID version image1x:imageURL(size:NORMAL) image2x:imageURL(size:DOUBLE) image4x:imageURL(size:QUADRUPLE)}user(login:$login){broadcastBadges{setID version image1x:imageURL(size:NORMAL) image2x:imageURL(size:DOUBLE) image4x:imageURL(size:QUADRUPLE)}}}`;
  const groupBySet = (flat) => {
    const sets = new Map();
    for (const b of flat || []) {
      if (!b || !b.setID) continue;
      if (!sets.has(b.setID)) sets.set(b.setID, []);
      sets.get(b.setID).push({ id: b.version, image_url_1x: b.image1x, image_url_2x: b.image2x, image_url_4x: b.image4x });
    }
    return [...sets.entries()].map(([set_id, versions]) => ({ set_id, versions }));
  };
  try {
    const json = await gql({ query, variables: { login } });
    if (!json || !json.data) throw new Error("empty");
    return { global: groupBySet(json.data.badges), channel: groupBySet(json.data.user && json.data.user.broadcastBadges) };
  } catch (e) {
    console.warn(`[chat]   badge fetch failed: ${e.message}`);
    return { global: [], channel: [] };
  }
}
async function buildAssets(userId, login) {
  const emotes = { "7tv_emotes": [], bttv_emotes: [], ffz_emotes: [] };
  const sevenC = userId ? await getJson(`https://7tv.io/v3/users/twitch/${userId}`) : null;
  if (sevenC && sevenC.emote_set && sevenC.emote_set.emotes) for (const e of sevenC.emote_set.emotes) emotes["7tv_emotes"].push({ id: e.id, name: e.name });
  const sevenG = await getJson("https://7tv.io/v3/emote-sets/global");
  if (sevenG && sevenG.emotes) for (const e of sevenG.emotes) emotes["7tv_emotes"].push({ id: e.id, name: e.name });
  const bttvC = userId ? await getJson(`https://api.betterttv.net/3/cached/users/twitch/${userId}`) : null;
  if (bttvC) for (const e of [...(bttvC.channelEmotes || []), ...(bttvC.sharedEmotes || [])]) emotes.bttv_emotes.push({ id: e.id, code: e.code });
  const bttvG = await getJson("https://api.betterttv.net/3/cached/emotes/global");
  if (Array.isArray(bttvG)) for (const e of bttvG) emotes.bttv_emotes.push({ id: e.id, code: e.code });
  const ffzC = userId ? await getJson(`https://api.frankerfacez.com/v1/room/id/${userId}`) : null;
  if (ffzC && ffzC.sets) for (const set of Object.values(ffzC.sets)) for (const e of set.emoticons || []) emotes.ffz_emotes.push({ id: e.id, name: e.name });
  const ffzG = await getJson("https://api.frankerfacez.com/v1/set/global");
  if (ffzG && ffzG.sets) for (const set of Object.values(ffzG.sets)) for (const e of set.emoticons || []) emotes.ffz_emotes.push({ id: e.id, name: e.name });
  const badges = await fetchTwitchBadges(login);
  return { emotes, badges };
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------
(async () => {
  if (!TWITCH_ID) {
    console.log(`[chat] resolving Twitch VOD id from "${ARCHIVE_ID}"...`);
    TWITCH_ID = await resolveTwitchId(ARCHIVE_ID, TWITCH_LOGIN);
    if (!TWITCH_ID) {
      console.error(`[chat] could not resolve a Twitch VOD id (title/date no match, or VOD expired).`);
      process.exit(1);
    }
    console.log(`[chat] resolved -> Twitch VOD ${TWITCH_ID}`);
  }

  const existing = await supaCount("chat_messages", `vod_id=eq.${TWITCH_ID}`);
  if (existing > 0) {
    console.log(`[chat] chat already stored for ${TWITCH_ID} (${existing} rows) — skipping download.`);
  } else {
    console.log(`[chat] downloading chat for Twitch VOD ${TWITCH_ID}...`);
    const rows = await downloadChat(TWITCH_ID);
    if (rows.length === 0) {
      console.warn(`[chat] no messages for ${TWITCH_ID} (VOD expired or chat off). Nothing stored.`);
    } else {
      await supaDelete("chat_messages", `vod_id=eq.${TWITCH_ID}`);
      for (let i = 0; i < rows.length; i += 1000) {
        await supaUpsert("chat_messages", rows.slice(i, i + 1000).map((r) => ({ vod_id: TWITCH_ID, ...r })));
      }
      console.log(`[chat] stored ${rows.length} messages for ${TWITCH_ID}.`);
      console.log(`[chat] refreshing emote/badge snapshot...`);
      const userId = await resolveUserId(TWITCH_LOGIN);
      const assets = await buildAssets(userId, TWITCH_LOGIN);
      await supaUpsert("chat_assets", [{ vod_id: ASSETS_KEY, emotes: assets.emotes, badges: assets.badges }], "vod_id");
      console.log(`[chat]   assets: 7TV ${assets.emotes["7tv_emotes"].length}, badges ${assets.badges.global.length}+${assets.badges.channel.length}`);
    }
  }

  if (ARCHIVE_ID) {
    try {
      await supaUpsert("vod_links", [{ archive_vod_id: ARCHIVE_ID, twitch_vod_id: String(TWITCH_ID) }], "archive_vod_id");
      console.log(`[chat] linked ${ARCHIVE_ID} -> ${TWITCH_ID}`);
    } catch (e) {
      console.error(`[chat] vod_links upsert failed (did you create the table?): ${e.message}`);
      process.exit(1);
    }
  }
  console.log("[chat] done.");
})().catch((e) => {
  console.error("[chat] fatal:", e.message);
  process.exit(1);
});
