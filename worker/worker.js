export class PhantomRoom {
  constructor(ctx, env) { this.ctx = ctx; this.env = env; }

  async fetch(request) {
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("WebSocket connection required", { status: 426 });
    }
    const role = request.headers.get("X-Phantom-Role");
    if (role !== "operator" && role !== "recipient") {
      return new Response("Invalid role", { status: 400 });
    }
    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.ctx.acceptWebSocket(server, [role]);
    server.serializeAttachment({ role, connectedAt: Date.now() });
    const history = (await this.ctx.storage.get("history")) || [];
    server.send(JSON.stringify({ type: "history", messages: history }));
    this.broadcast({
      type: "presence",
      operator: this.ctx.getWebSockets("operator").length > 0,
      recipient: this.ctx.getWebSockets("recipient").length > 0
    });
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, message) {
    let data;
    try { data = JSON.parse(message); }
    catch { ws.send(JSON.stringify({ type: "error", message: "Invalid message format." })); return; }
    const role = (ws.deserializeAttachment() || {}).role;
    if (data.type !== "message" || typeof data.text !== "string") return;
    const text = data.text.trim().slice(0, 2000);
    if (!text) return;

    // Client IDs make retries safe: a reconnect may resend a message whose
    // original acknowledgement was lost. Persist the ID with the history
    // update before acknowledging it, so that retry cannot create a duplicate.
    const clientMessageId = typeof data.clientMessageId === "string"
      && data.clientMessageId.length > 0
      && data.clientMessageId.length <= 128
      ? data.clientMessageId
      : null;
    const item = {
      id: Date.now().toString(36) + Math.random().toString(36).slice(2),
      role, text, timestamp: Date.now(),
      ...(clientMessageId ? { clientMessageId } : {})
    };

    let duplicate = false;
    if (clientMessageId) {
      const key = role + ":" + clientMessageId;
      await this.ctx.storage.transaction(async txn => {
        const processed = (await txn.get("processedMessages")) || {};
        if (processed[key]) {
          duplicate = true;
          return;
        }
        const history = (await txn.get("history")) || [];
        history.push(item);
        await txn.put("history", history.slice(-100));
        processed[key] = item.id;
        const keys = Object.keys(processed);
        if (keys.length > 2000) {
          for (const stale of keys.slice(0, keys.length - 2000)) delete processed[stale];
        }
        await txn.put("processedMessages", processed);
      });
      // A duplicate still needs an ACK or the sender will retry forever.
      ws.send(JSON.stringify({ type: "ack", clientMessageId }));
      if (duplicate) return;
    } else {
      const history = (await this.ctx.storage.get("history")) || [];
      history.push(item);
      await this.ctx.storage.put("history", history.slice(-100));
    }

    this.broadcast({ type: "message", message: item });
  }

  webSocketClose() { this.sendPresence(); }
  webSocketError() { this.sendPresence(); }
  sendPresence() {
    this.broadcast({
      type: "presence",
      operator: this.ctx.getWebSockets("operator").length > 0,
      recipient: this.ctx.getWebSockets("recipient").length > 0
    });
  }
  broadcast(data) {
    const payload = JSON.stringify(data);
    for (const socket of this.ctx.getWebSockets()) {
      try { socket.send(payload); } catch {}
    }
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/health") {
      return Response.json({ ok: true, service: "phantom-relay", version: "0.1.0" });
    }
    if (url.pathname !== "/ws") {
      return new Response("Phantom Relay is online. Connect using /ws.", {
        headers: { "Content-Type": "text/plain; charset=utf-8" }
      });
    }
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("WebSocket upgrade required.", { status: 426 });
    }
    const offered = (request.headers.get("Sec-WebSocket-Protocol") || "")
      .split(",").map(value => value.trim()).filter(Boolean);
    let role = offered.includes("phantom.recipient.v1") ? "recipient" : null;
    const operatorProtocol = offered.find(value => value.startsWith("phantom.operator."));
    if (operatorProtocol) {
      const supplied = operatorProtocol.slice("phantom.operator.".length);
      if (!env.OPERATOR_SECRET || supplied !== env.OPERATOR_SECRET) {
        return new Response("Operator authentication failed.", { status: 401 });
      }
      role = "operator";
    }
    if (!role) return new Response("Valid Phantom client protocol required.", { status: 401 });
    const id = env.PHANTOM_ROOM.idFromName("single-recipient-room");
    const stub = env.PHANTOM_ROOM.get(id);
    const headers = new Headers(request.headers);
    headers.set("X-Phantom-Role", role);
    return stub.fetch(new Request(request, { headers }));
  }
};