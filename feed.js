// Follows one radar in the public "unidata-nexrad-level2-chunks" bucket and hands over its lowest-tilt scans.
//
// Keys: SITE/volume/YYYYMMDD-HHMMSS-chunk-type. Volume folders go 1..999 and around again, so the newest one
// has to be searched for. Chunk 1 holds the scan plan; after it, half-degree cuts are 6 chunks and others are 3.
// That tells us which chunks hold the lowest tilt, and only those are downloaded (about 0.6 MB per scan).
const FEED_URL = 'https://unidata-nexrad-level2-chunks.s3.amazonaws.com/';

function makeFeed({ site, decode, onScan, fetchFn = (...a) => fetch(...a), now = Date.now, sleep = ms => new Promise(r => setTimeout(r, ms)) }) {
  const GAP = 900e3;                              // scans further apart than this are not one series
  const feed = { site, scans: [], interval: 0, lastUpload: 0, checkedAt: 0, error: '', vcp: 0, stopped: false };
  let vol = null, lastNew = 0, lastSearch = 0, searchWait = 60000;
  const quit = new AbortController();

  async function get(url, kind) {
    for (let attempt = 0; ; attempt++) {
      try {
        const r = await fetchFn(url, { signal: AbortSignal.any([quit.signal, AbortSignal.timeout(15000)]), cache: kind === 'text' ? 'no-store' : 'default' });
        if (!r.ok) throw new Error('HTTP ' + r.status);
        return kind === 'text' ? await r.text() : new Uint8Array(await r.arrayBuffer());
      } catch (e) {
        if (attempt >= 2 || feed.stopped) throw e;
        await sleep(600 * (attempt + 1));
      }
    }
  }
  const parseKey = key => {
    const m = /^\w{4}\/(\d+)\/((\d{4})(\d\d)(\d\d)-(\d\d)(\d\d)(\d\d))-(\d+)-([SIE])$/.exec(key);
    return m && { key, n: +m[1], stamp: m[2], time: Date.UTC(+m[3], m[4] - 1, +m[5], +m[6], +m[7], +m[8]), idx: +m[9], type: m[10] };
  };
  async function listKeys(n, after = '', max = 1000) {
    const x = await get(`${FEED_URL}?list-type=2&prefix=${site}/${n}/&max-keys=${max}` + (after ? '&start-after=' + encodeURIComponent(after) : ''), 'text');
    return [...x.matchAll(/<Key>([^<]+)<\/Key>\s*<LastModified>([^<]+)</g)]
      .map(m => ({ ...parseKey(m[1]), up: Date.parse(m[2]) })).filter(k => k.key);
  }
  async function pool(items, size, fn) {
    const out = []; let i = 0;
    await Promise.all(Array.from({ length: size }, async () => { while (i < items.length && !feed.stopped) { const j = i++; out[j] = await fn(items[j]); } }));
    return out;
  }

  // The two newest volumes, oldest first. A folder can still hold data from its last time around (days ago), so look
  // for data from the past day first; only a station that has been silent that long needs its whole folders read.
  async function findNewest() {
    const x = await get(`${FEED_URL}?list-type=2&prefix=${site}/&delimiter=/&max-keys=1000`, 'text');
    const nums = [...x.matchAll(/<Prefix>\w{4}\/(\d+)\/<\/Prefix>/g)].map(m => +m[1]).sort((a, b) => a - b);
    if (!nums.length) return [];
    const dayAgo = new Date(now() - 86400e3).toISOString().replace(/[-:]/g, '').replace('T', '-').slice(0, 15);
    let recent = true;
    const probe = async i => {
      const k = recent ? (await listKeys(nums[i], `${site}/${nums[i]}/${dayAgo}`, 1))[0] : (await listKeys(nums[i])).at(-1);
      return { i, n: nums[i], stamp: k ? k.stamp : '', time: k ? k.time : 0 };
    };
    const newest = list => list.reduce((a, b) => (b.time > a.time ? b : a));
    const step = Math.ceil(Math.sqrt(nums.length)), coarse = [];
    for (let i = 0; i < nums.length; i += step) coarse.push(i);
    let hit = newest(await pool(coarse, 8, probe)); const fine = [];
    if (!hit.time) { recent = false; hit = newest(await pool(coarse, 8, probe)); }
    const near = hit.i;
    for (let i = near - 1; i < near + step; i++) fine.push((i + nums.length) % nums.length);
    return (await pool([...new Set(fine)], 8, probe)).filter(v => v && v.time).sort((a, b) => a.time - b.time).slice(-2);
  }

  const openVolume = v => { vol = { ...v, after: `${site}/${v.n}/${v.stamp}`, upTo: 0, seen: new Map(), again: [], wanted: null, cuts: [1], ended: false }; };

  function usePlan(plan) {
    feed.vcp = plan.vcp;
    const scan = plan.cuts.map((c, i) => ({ ...c, num: i + 1 })), sweeps = scan.filter(c => c.wave === 1);
    const low = Math.min(...(sweeps.length ? sweeps : scan).map(c => c.el));
    const cuts = (sweeps.length ? sweeps : scan.slice(0, 1)).filter(c => c.el < low + 0.1).map(c => c.num);
    if (!cuts.length) return;
    vol.cuts = cuts; vol.wanted = new Map();
    let idx = 2;
    for (const c of scan) { const len = c.half ? 6 : 3; if (cuts.includes(c.num)) for (let k = 0; k < len; k++) vol.wanted.set(idx + k, c.num); idx += len; }
  }

  function addRows(rows, v) {
    for (const r of rows) {
      const id = v.stamp + '#' + r.cut;
      let s = feed.scans.find(x => x.id === id);
      if (!s) {
        const G = 1840;
        s = { id, start: r.time, end: r.time, el: r.el, count: 0, last: -1, times: new Float64Array(720), data: new Uint8Array(720 * G), gates: G };
        const prev = feed.scans.filter(x => x.start < s.start).at(-1);
        if (prev && s.start - prev.start < GAP) {
          const gap = s.start - prev.start;
          feed.interval = feed.interval ? (feed.interval + gap) / 2 : gap;
        }
        feed.scans.push(s); feed.scans.sort((a, b) => a.start - b.start);
        feed.scans.splice(0, feed.scans.length - 3);
      }
      const put = row => { if (!s.times[row]) s.count++; s.times[row] = r.time; s.data.set(r.line, row * s.gates); };
      const skipped = (r.row - s.last + 720) % 720;
      if (s.last >= 0 && skipped === 2 && !s.times[(s.last + 1) % 720]) put((s.last + 1) % 720);   // dish jitter leaves odd rows out
      put(r.row); s.last = r.row;
      s.start = Math.min(s.start, r.time); s.end = Math.max(s.end, r.time);
      onScan && onScan(s);
    }
  }

  async function takeChunk(k, v) {
    const r = await decode(await get(FEED_URL + k.key), v.cuts);
    if (feed.stopped) return;
    if (v.wanted && v.wanted.has(k.idx) && r.cut !== v.wanted.get(k.idx)) {      // plan and data disagree: read everything
      v.wanted = null; v.redo = true;
    }
    addRows(r.rows, v);
  }

  async function readVolume(lastScanOnly) {
    let fresh = (await listKeys(vol.n, vol.after)).filter(k => k.stamp === vol.stamp && !vol.seen.has(k.idx));
    if (fresh.length) {
      lastNew = now(); for (const k of fresh) vol.seen.set(k.idx, k);
      while (vol.seen.has(vol.upTo + 1)) vol.after = vol.seen.get(++vol.upTo).key;      // a piece that shows up late is still found
      feed.lastUpload = Math.max(feed.lastUpload, ...fresh.map(k => k.up));
      if (fresh.some(k => k.type === 'E')) vol.ended = true;
      const head = fresh.find(k => k.idx === 1);
      if (head) try { const r = await decode(await get(FEED_URL + head.key), []); if (r.plan) usePlan(r.plan); } catch (e) { console.warn('plan', e); }
      if (lastScanOnly && vol.wanted) {
        const cut = Math.max(0, ...fresh.map(k => vol.wanted.get(k.idx) || 0));
        fresh = fresh.filter(k => vol.wanted.get(k.idx) === cut);
      }
    }
    // In order, so jitter filling works. A piece that fails is tried again on the next rounds; until then the older scan shows there.
    const take = async ks => {
      for (const k of ks) {
        if (feed.stopped) return;
        if (k.idx > 1 && !k.done && (!vol.wanted || vol.wanted.has(k.idx))) {
          k.done = true;
          try { await takeChunk(k, vol); } catch (e) { console.warn(k.key, e); k.tries = (k.tries || 0) + 1; if (k.tries < 4) { k.done = false; vol.again.push(k); } }
        }
      }
    };
    await take([...vol.again.splice(0), ...fresh]);
    if (vol.redo) { vol.redo = false; await take([...vol.seen.values()].sort((a, b) => a.idx - b.idx)); }
    return fresh.length;
  }

  async function search() {
    lastSearch = now();
    const [a, b] = await findNewest(), newest = b || a;
    if (!newest) throw new Error('no data for ' + site);
    if (vol && newest.time <= vol.time) { searchWait = Math.min(600e3, searchWait * 2); return; }
    searchWait = 60000;
    if (b && b.time - a.time < GAP) { openVolume(a); await readVolume(true); }
    openVolume(newest);
  }

  async function step() {
    // First run, or the computer slept: go straight to the newest volume instead of through every missed one.
    if (!vol || (now() - vol.time > GAP && now() - lastSearch > searchWait)) await search();
    const got = await readVolume(false), quiet = now() - lastNew;
    if (vol.ended || (!got && quiet > 20000)) {
      const n = vol.n % 999 + 1, next = (await listKeys(n, `${site}/${n}/${vol.stamp}`)).at(-1);      // only what is newer than this volume
      if (next && next.time > vol.time && next.time - vol.time < GAP) { openVolume(next); await readVolume(false); }
      else if (quiet > 90000 && now() - lastSearch > searchWait) await search();
    }
  }

  feed.run = async () => {
    lastNew = now();
    while (!feed.stopped) {
      try { await step(); feed.error = ''; feed.checkedAt = now(); } catch (e) { if (!feed.stopped) { feed.error = String(e.message || e); console.warn('feed', e); } }
      if (!feed.stopped) await sleep(now() - lastNew > 600e3 ? 15000 : 4000);
    }
  };
  feed.stop = () => { feed.stopped = true; quit.abort(); };
  return feed;
}
if (typeof module !== 'undefined') module.exports = { makeFeed, FEED_URL };
