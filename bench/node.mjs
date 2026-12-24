// A variable in Node.js, next to Caz and Redis over a local connection.
//
//   node bench/node.mjs <port of Caz> <port of Redis>
import net from 'node:net';

const KEYS = 100_000;
const val = 'x'.repeat(1000);
const ks = Array.from({ length: KEYS }, (_, i) => 'session:' + i);
const rate = (n, t0) => {
  const s = (performance.now() - t0) / 1000;
  return `${Math.round(n / s).toLocaleString()} ops/s, ${((s / n) * 1e6).toFixed(3)} us each`;
};

const m = new Map();
for (const k of ks) m.set(k, val + k);
let sink = 0;
let t = performance.now();
for (let i = 0; i < 20_000_000; i++) sink += m.get(ks[(i * 7919) % KEYS]).length;
console.log('Map    get', rate(20_000_000, t));

class Client {
  constructor(port) {
    this.s = net.connect(port, '127.0.0.1');
    this.s.setNoDelay(true);
    this.waiting = [];
    this.out = [];
    this.buf = Buffer.alloc(0);
    this.s.on('data', (d) => {
      this.buf = this.buf.length ? Buffer.concat([this.buf, d]) : d;
      let p = 0;
      for (;;) {
        const e = this.buf.indexOf('\r\n', p);
        if (e < 0) break;
        let end = e + 2;
        if (this.buf[p] === 36) {
          const len = +this.buf.toString('latin1', p + 1, e);
          if (len >= 0) end += len + 2;
          if (end > this.buf.length) break;
        }
        this.waiting.shift()(this.buf.toString('latin1', e + 2, Math.max(e + 2, end - 2)));
        p = end;
      }
      this.buf = this.buf.subarray(p);
    });
  }
  cmd(...a) {
    if (!this.out.length)
      setImmediate(() => {
        this.s.write(this.out.join(''));
        this.out = [];
      });
    this.out.push(`*${a.length}\r\n` + a.map((x) => `$${x.length}\r\n${x}\r\n`).join(''));
    return new Promise((r) => this.waiting.push(r));
  }
}

for (const [name, port] of [['Caz', +process.argv[2]], ['Redis', +process.argv[3]]]) {
  const c = new Client(port);
  await Promise.all(ks.map((k) => c.cmd('SET', k, val + k)));
  const k0 = ks[7919];
  if ((await c.cmd('GET', k0)) !== val + k0) throw new Error('wrong value');
  const lat = [];
  for (let i = 0; i < 20000; i++) {
    const a = performance.now();
    await c.cmd('GET', ks[(i * 7919) % KEYS]);
    lat.push(performance.now() - a);
  }
  lat.sort((a, b) => a - b);
  console.log(name.padEnd(6), 'one at a time', `p50 ${(lat[10000] * 1000).toFixed(0)} us, p99 ${(lat[19800] * 1000).toFixed(0)} us`);
  t = performance.now();
  let i = 0;
  await Promise.all(
    Array.from({ length: 200 }, async () => {
      while (i < 400_000) await c.cmd('GET', ks[(i++ * 7919) % KEYS]);
    }),
  );
  console.log(name.padEnd(6), '200 in flight', rate(400_000, t));
  c.s.destroy();
}
