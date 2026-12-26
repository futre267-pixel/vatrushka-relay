// Простой релей-сервер: пересылает все сообщения всем подключённым клиентам.
// Протокол: тот же, что ждёт игра (голый MQTT 3.1.1 поверх WebSocket, подписка на всё, publish всем подписчикам по теме).
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 10000;
const wss = new WebSocketServer({ port: PORT, perMessageDeflate: false });
console.log('MQTT-relay listening on', PORT);

function readVarInt(buf, i) {
  let n = 0, mul = 1, b;
  do { b = buf[i++]; n += (b & 127) * mul; mul *= 128; } while (b & 128);
  return [n, i];
}
function writeVarInt(n) {
  const out = [];
  do { let b = n % 128; n = (n / 128) | 0; out.push(n ? (b | 128) : b); } while (n);
  return out;
}
function packet(type, head, body = Buffer.alloc(0)) {
  const len = writeVarInt(head.length + body.length);
  return Buffer.concat([Buffer.from([type, ...len, ...head]), body]);
}
function str(s) {
  const b = Buffer.from(s, 'utf8');
  return Buffer.concat([Buffer.from([b.length >> 8, b.length & 255]), b]);
}

const subs = new Map(); // ws -> Set(topic)

function matches(sub, topic) {
  if (sub === topic) return true;
  if (sub.endsWith('/#')) return topic.startsWith(sub.slice(0, -1));
  return false;
}

wss.on('connection', (ws) => {
  subs.set(ws, new Set());
  let buf = Buffer.alloc(0);

  ws.on('message', (data) => {
    buf = Buffer.concat([buf, Buffer.from(data)]);
    for (;;) {
      if (buf.length < 2) return;
      const type = buf[0] >> 4;
      let n, i;
      try { [n, i] = readVarInt(buf, 1); } catch (_) { return; }
      if (buf.length < i + n) return;
      const body = buf.subarray(i, i + n);
      buf = buf.subarray(i + n);

      if (type === 1) { // CONNECT -> CONNACK
        ws.send(packet(2, [0, 0]));
      } else if (type === 8) { // SUBSCRIBE -> SUBACK
        let p = 2; // skip packet id
        const tl = (body[p] << 8) | body[p + 1]; p += 2;
        const topic = body.toString('utf8', p, p + tl); p += tl;
        subs.get(ws).add(topic);
        ws.send(packet(9, [body[0], body[1], 0]));
      } else if (type === 3) { // PUBLISH -> fan out to matching subscribers
        const tl = (body[0] << 8) | body[1];
        const topic = body.toString('utf8', 2, 2 + tl);
        const payload = body.subarray(2 + tl);
        const out = packet(3, [...str(topic)], payload);
        for (const [client, topics] of subs) {
          if (client.readyState === 1 && [...topics].some(t => matches(t, topic))) {
            client.send(out);
          }
        }
      } else if (type === 12) { // PINGREQ -> PINGRESP
        ws.send(Buffer.from([0xd0, 0]));
      } else if (type === 14) { // DISCONNECT
        ws.close();
      }
    }
  });

  ws.on('close', () => subs.delete(ws));
  ws.on('error', () => subs.delete(ws));
});
