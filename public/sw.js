// Keeps a copy of the game so solo races work with no connection. Always tries the network first, so updates arrive by themselves.
const C = 'kettle-rally-1', CORE = ['/', '/manifest.webmanifest', '/icon-192.png', '/icon-512.png'];
self.addEventListener('install', e => e.waitUntil(caches.open(C).then(c => c.addAll(CORE)).then(() => self.skipWaiting())));
self.addEventListener('activate', e => e.waitUntil(caches.keys().then(k => Promise.all(k.filter(x => x !== C).map(x => caches.delete(x)))).then(() => self.clients.claim())));
self.addEventListener('fetch', e => {
  const u = new URL(e.request.url);
  if (e.request.method !== 'GET' || u.pathname === '/healthz' || (u.origin !== location.origin && !/^fonts\.g/.test(u.host))) return;
  const key = e.request.mode === 'navigate' ? '/' : e.request;
  const net = fetch(e.request).then(r => { if (r.ok) { const k = r.clone(); caches.open(C).then(c => c.put(key, k)); } return r; });
  e.respondWith(new Promise(done => { const old = () => caches.match(key).then(r => r && done(r)); const t = setTimeout(old, 4000); net.then(r => { clearTimeout(t); done(r); }, () => { clearTimeout(t); caches.match(key).then(r => done(r || Response.error())); }); }));
});
