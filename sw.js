// Camera Archive service worker
//  1. lets the viewer install as an app and open on a bad connection (page cached);
//  2. streams recordings: <video src="media/FILE_ID"> is fetched from Google Drive with
//     your sign-in added and seeking (Range) passed through, so clips start playing
//     right away instead of downloading in full first.
const CACHE = "camera-archive-v10";
const SHELL = ["./", "./index.html", "./manifest.webmanifest", "./icon-192.png", "./icon-512.png"];
let token = null, tokenExp = 0;

self.addEventListener("install", e => { e.waitUntil(caches.open(CACHE).then(c => c.addAll(SHELL))); self.skipWaiting(); });
self.addEventListener("activate", e => {
  e.waitUntil(caches.keys().then(ks => Promise.all(ks.filter(k => k !== CACHE).map(k => caches.delete(k)))));
  self.clients.claim();
});
self.addEventListener("message", e => { if (e.data && e.data.type === "token"){ token = e.data.token; tokenExp = e.data.exp || 0; } });

async function askForToken(){
  const cs = await self.clients.matchAll({type:"window"});
  cs.forEach(c => c.postMessage({type:"need-token"}));
  for (let i = 0; i < 20 && !token; i++) await new Promise(r => setTimeout(r, 100));
}
// Browsers hide Drive's Content-Range header from us (it isn't exposed to other sites), and a
// video player rejects a partial reply without it. So we look up each file's size once and
// label every piece ourselves. Pieces are capped at 4 MB so the first frame shows quickly.
const sizes = new Map();
const CHUNK = 4 * 1024 * 1024;
async function sizeOf(id){
  if (sizes.has(id)) return sizes.get(id);
  const r = await fetch("https://www.googleapis.com/drive/v3/files/" + encodeURIComponent(id) + "?fields=size",
    {headers:{Authorization:"Bearer " + token}});
  if (!r.ok) return 0;
  const n = +((await r.json()).size || 0);
  if (n) sizes.set(id, n);
  return n;
}
async function streamMedia(req, id){
  if (!token || Date.now() > tokenExp) await askForToken();
  if (!token) return new Response("sign-in needed", {status:401});
  const total = await sizeOf(id);
  const url = "https://www.googleapis.com/drive/v3/files/" + encodeURIComponent(id) + "?alt=media";
  const auth = {Authorization:"Bearer " + token};
  if (!total){                                   // size unknown: plain download (still streams)
    const r = await fetch(url, {headers:auth});
    return new Response(r.body, {status:r.status, headers:{"content-type":"video/mp4"}});
  }
  const m = /bytes=(\d*)-(\d*)/.exec(req.headers.get("range") || "bytes=0-");
  let start = m && m[1] !== "" ? +m[1] : 0;
  let end = m && m[2] !== "" ? +m[2] : total - 1;
  if (m && m[1] === "" && m[2] !== ""){ start = Math.max(0, total - +m[2]); end = total - 1; }   // "last N bytes"
  if (start >= total) return new Response("", {status:416, headers:{"content-range":`bytes */${total}`}});
  end = Math.min(end, total - 1, start + CHUNK - 1);
  const r = await fetch(url, {headers:{...auth, Range:`bytes=${start}-${end}`}});
  if (r.status === 401 || r.status === 403){ token = null; return new Response("sign-in needed", {status:401}); }
  if (!r.ok) return new Response("drive error", {status:r.status});
  return new Response(r.body, {status:206, headers:{
    "content-type":"video/mp4", "accept-ranges":"bytes",
    "content-range":`bytes ${start}-${end}/${total}`, "content-length":String(end - start + 1)}});
}
self.addEventListener("fetch", e => {
  const u = new URL(e.request.url);
  if (u.origin !== location.origin || e.request.method !== "GET") return;     // Google APIs: never touched
  const m = u.pathname.match(/\/media\/([^/]+)$/);
  if (m){ e.respondWith(streamMedia(e.request, m[1])); return; }
  e.respondWith(fetch(e.request).then(r => {                                  // page: network first
    if (r.ok){ const copy = r.clone(); caches.open(CACHE).then(c => c.put(e.request, copy)); }
    return r;
  }).catch(() => caches.match(e.request).then(m => m || caches.match("./index.html"))));
});
