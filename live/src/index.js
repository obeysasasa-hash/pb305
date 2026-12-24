// The live counter for boofdaplot.com. Every open page keeps one line open to one room, and the room tells everybody how many people are in it.
// It keeps no names, no addresses and no history. A page sends a random number so two tabs in the same browser count as one person.
import { DurableObject } from 'cloudflare:workers';
const OK = /^https:\/\/(www\.)?boofdaplot\.com$/, STALE = 150e3, SWEEP = 60e3, MAX = 5000;
export default {
  fetch(req, env) {
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('The live counter is on.', { headers: { 'cache-control': 'no-store' } });
    const from = req.headers.get('Origin') || '';
    if (!OK.test(from) && from !== env.TEST_ORIGIN) return new Response('no', { status: 403 });
    return env.ROOM.get(env.ROOM.idFromName('all')).fetch(req);
  }
};
export class Room extends DurableObject {
  constructor(ctx, env) { super(ctx, env); this.last = -1; ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('p', 'k')); }
  async fetch(req) {
    if (this.ctx.getWebSockets().length >= MAX) return new Response('full', { status: 503 });
    const id = (new URL(req.url).searchParams.get('i') || '').replace(/[^a-z0-9]/gi, '').slice(0, 24) || crypto.randomUUID();
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server); server.serializeAttachment({ id, t: Date.now() });
    if (await this.ctx.storage.getAlarm() === null) await this.ctx.storage.setAlarm(Date.now() + SWEEP);
    this.tell(null, server);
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
  webSocketMessage() {}
  webSocketClose(ws) { this.tell(ws); }
  webSocketError(ws) { this.tell(ws); }
  async alarm() { this.tell(); if (this.ctx.getWebSockets().length) await this.ctx.storage.setAlarm(Date.now() + SWEEP); }
}
