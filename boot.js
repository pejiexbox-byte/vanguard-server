// Simpan data bilik secara kekal di Upstash Redis (percuma). Start Command di Render: node boot.js
const fs = require('fs'), path = require('path');
const URL_ = (process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, '');
const TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const FILE = path.join(DIR, 'rooms.json');

async function redis(cmd, body) {
  const r = await fetch(URL_ + '/' + cmd, { method: body ? 'POST' : 'GET', headers: { Authorization: 'Bearer ' + TOKEN }, body, signal: AbortSignal.timeout(10000) });
  if (!r.ok) throw new Error('HTTP ' + r.status);
  return (await r.json()).result;
}
// kunci perbandingan: abaikan masa "seen" supaya tak boros arahan
const kunci = (s) => JSON.stringify(JSON.parse(s), (k, v) => (k === 'seen' ? undefined : v));

(async () => {
  if (!URL_ || !TOKEN) { console.log('AMARAN: Upstash tidak diset, bilik TIDAK kekal'); require('./server.js'); return; }
  let data;
  for (let i = 1; ; i++) {
    try { data = await redis('get/vg_rooms'); break; }
    catch (e) {
      console.log('Gagal baca Upstash: ' + e.message);
      if (i >= 5) process.exit(1); // jangan mula kosong, nanti data lama ditimpa
      await new Promise((ok) => setTimeout(ok, 3000));
    }
  }
  let last = '', at = Date.now(), busy = false;
  if (data) { fs.mkdirSync(DIR, { recursive: true }); fs.writeFileSync(FILE, data); last = kunci(data); console.log('Data bilik dipulihkan'); }
  else console.log('Upstash bersambung, belum ada data');
  require('./server.js');
  setInterval(async () => {
    if (busy) return;
    busy = true;
    try {
      const s = fs.readFileSync(FILE, 'utf8'), k = kunci(s);
      if (k !== last || Date.now() - at > 6 * 3600000) {
        await redis('set/vg_rooms', s); last = k; at = Date.now(); console.log('Bilik disimpan ke Upstash');
      }
    } catch (e) { if (e.code !== 'ENOENT') console.log('Gagal simpan Upstash: ' + e.message); }
    busy = false;
  }, 3000);
})();
