// The live counter for boofdaplot.com. Every open page keeps one line open to one room, and the room tells everybody how many people are in it.
// It keeps no names, no addresses and no history. A page sends a random number so two tabs in the same browser count as one person.
// ONLINE BETA (/live/play) uses the same Room, one per code. A room only passes messages between the people in it and stores nothing:
//   page -> room: "h{...}" who I am and what I'm wearing, "s[...]" where I am. room -> page: the same line with the sender's 6 letters in front, "+id" joined, "-id" left, "=id" that's you.
import { DurableObject } from 'cloudflare:workers';
const OK = /^https:\/\/(www\.)?boofdaplot\.com$/, STALE = 150e3, SWEEP = 60e3, MAX = 5000, QUIET = 50e3, SEATS = 8, CITY = 12, CITIES = 25, BIG = 9000, RATE = 14, BURST = 40;
export default {
  async fetch(req, env) {
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('The live counter is on.', { headers: { 'cache-control': 'no-store' } });
    const from = req.headers.get('Origin') || '';
    if (!OK.test(from) && from !== env.TEST_ORIGIN) return new Response('no', { status: 403 });
    const u = new URL(req.url); if (u.pathname !== '/live/play') return env.ROOM.get(env.ROOM.idFromName('all')).fetch(req);
    const code = u.searchParams.get('r') || '', join = name => env.ROOM.get(env.ROOM.idFromName('play:' + name)).fetch(req);
    if (/^\d{5}$/.test(code)) return join(code);
    if (code !== 'city') return new Response('no', { status: 400 });
    for (let i = 1; i <= CITIES; i++) { const r = await join('city' + i); if (r.status !== 503) return r; } // that city is full: next one
    return new Response('full', { status: 503 });
  }
};
export class Room extends DurableObject {
  constructor(ctx, env) { super(ctx, env); this.last = -1; this.tok = new Map(); ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('p', 'k')); }
  async fetch(req) {
    if (new URL(req.url).pathname === '/live/play') return this.play(req);
    if (this.ctx.getWebSockets().length >= MAX) return new Response('full', { status: 503 });
    const id = (new URL(req.url).searchParams.get('i') || '').replace(/[^a-z0-9]/gi, '').slice(0, 24) || crypto.randomUUID();
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server); server.serializeAttachment({ id, t: Date.now() });
    if (await this.ctx.storage.getAlarm() === null) await this.ctx.storage.setAlarm(Date.now() + SWEEP);
    this.tell(null, server);
    return new Response(null, { status: 101, webSocket: client });
  }
  // ---- online beta ----
  seated(gone) { const now = Date.now(), L = []; for (const w of this.ctx.getWebSockets()) { if (w === gone || w.readyState !== 1) continue; const a = w.deserializeAttachment(); if (!a || !a.p) continue; const seen = Math.max(a.t, +(this.ctx.getWebSocketAutoResponseTimestamp(w) || 0)); if (now - seen > QUIET) { this.left(w); try { w.close(4000, 'quiet'); } catch (e) {} continue; } L.push([w, a]); } return L; }
  pass(from, m) { for (const w of this.ctx.getWebSockets()) if (w !== from && w.readyState === 1) try { w.send(m); } catch (e) {} }
  left(ws) { const a = ws.deserializeAttachment(); if (!a || a.out) return; a.out = 1; try { ws.serializeAttachment(a); } catch (e) {} this.tok.delete(ws); this.pass(ws, '-' + a.p); }
  async play(req) {
    const q = new URL(req.url).searchParams, me = (q.get('i') || '').replace(/[^a-z0-9]/gi, '').slice(0, 24) || crypto.randomUUID(); let L = this.seated();
    for (const [w, a] of L) if (a.id === me) { this.left(w); try { w.close(4001, 'again'); } catch (e) {} } L = L.filter(x => x[1].id !== me); // the same phone coming back takes its own seat
    if (L.length >= (q.get('r') === 'city' ? CITY : SEATS)) return new Response('full', { status: 503 });
    const [client, server] = Object.values(new WebSocketPair()), p = crypto.randomUUID().replace(/-/g, '').slice(0, 6);
    this.ctx.acceptWebSocket(server); server.serializeAttachment({ p, id: me, t: Date.now() }); server.send('=' + p); for (const x of L) server.send('+' + x[1].p); this.pass(server, '+' + p);
    if (await this.ctx.storage.getAlarm() === null) await this.ctx.storage.setAlarm(Date.now() + SWEEP);
    return new Response(null, { status: 101, webSocket: client });
  }
  // people, not tabs. A phone that went to sleep or lost signal stops counting after a while
  count(gone) {
    const S = new Set(), now = Date.now();
    for (const w of this.ctx.getWebSockets()) {
      if (w === gone || w.readyState !== 1) continue;
      const a = w.deserializeAttachment(); if (!a) continue;
      const seen = Math.max(a.t, +(this.ctx.getWebSocketAutoResponseTimestamp(w) || 0));
      if (now - seen > STALE) { try { w.close(4000, 'quiet'); } catch (e) {} continue; }
      S.add(a.id);
    }
    return S.size;
  }
  tell(gone, fresh) {
    const n = this.count(gone);
    if (n === this.last) { if (fresh) try { fresh.send(String(n)); } catch (e) {} return; }
    this.last = n;
    for (const w of this.ctx.getWebSockets()) if (w !== gone) try { w.send(String(n)); } catch (e) {}
  }
  webSocketMessage(ws, m) {
    const a = ws.deserializeAttachment(); if (!a || !a.p || a.out || typeof m !== 'string' || m.length > BIG || (m[0] !== 'h' && m[0] !== 's')) return;
    const now = Date.now(), k = this.tok.get(ws) || { n: BURST, t: now }; k.n = Math.min(BURST, k.n + (now - k.t) / 1000 * RATE) - (m[0] === 'h' ? 4 : 1); k.t = now; this.tok.set(ws, k); if (k.n < 0) { k.n = 0; return; } // too many: dropped
    this.pass(ws, a.p + m);
  }
  webSocketClose(ws) { const a = ws.deserializeAttachment(); if (a && a.p) this.left(ws); else this.tell(ws); }
  webSocketError(ws) { this.webSocketClose(ws); }
  async alarm() { const first = this.ctx.getWebSockets()[0], a = first && first.deserializeAttachment(); if (a && a.p) this.seated(); else this.tell(); if (this.ctx.getWebSockets().length) await this.ctx.storage.setAlarm(Date.now() + SWEEP); }
}
