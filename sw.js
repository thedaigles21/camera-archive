// Camera Archive service worker
//  1. lets the viewer install as an app and open on a bad connection (page cached);
//  2. streams recordings: <video src="media/FILE_ID"> is fetched from Google Drive with
//     your sign-in added and seeking (Range) passed through, so clips start playing
//     right away instead of downloading in full first.
const CACHE = "camera-archive-v4";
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
async function streamMedia(req, id){
  if (!token || Date.now() > tokenExp) await askForToken();
  if (!token) return new Response("sign-in needed", {status:401});
  const h = {Authorization: "Bearer " + token};
  const range = req.headers.get("range"); if (range) h.Range = range;
  const r = await fetch("https://www.googleapis.com/drive/v3/files/" + encodeURIComponent(id) + "?alt=media", {headers:h});
  const out = new Headers();
  for (const k of ["content-type","content-length","content-range","accept-ranges"]) { const v = r.headers.get(k); if (v) out.set(k, v); }
  if (!out.has("content-type")) out.set("content-type", "video/mp4");
  if (!out.has("accept-ranges")) out.set("accept-ranges", "bytes");
  return new Response(r.body, {status:r.status, statusText:r.statusText, headers:out});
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
