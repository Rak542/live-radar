// Page: map, sweep line, labels. Data comes from feed.js; the map from map-data.js.
'use strict';
const STATIONS = {                                // positions as each radar reports them in its own data
  KAMA: ['Amarillo', 35.2333, -101.7093], KEWX: ['Austin / San Antonio', 29.7041, -98.0286],
  KBRO: ['Brownsville', 25.9160, -97.4190], KGRK: ['Killeen / Temple / Waco', 30.7218, -97.3829],
  KCRP: ['Corpus Christi', 27.7840, -97.5113], KFWS: ['Dallas / Fort Worth', 32.5730, -97.3031],
  KDFX: ['Del Rio', 29.2731, -100.2803], KDYX: ['Abilene', 32.5385, -99.2543], KEPZ: ['El Paso', 31.8731, -106.6980],
  KHGX: ['Houston / Galveston', 29.4719, -95.0787], KLBB: ['Lubbock', 33.6541, -101.8142],
  KMAF: ['Midland / Odessa', 31.9435, -102.1892], KSJT: ['San Angelo', 31.3713, -100.4925],
  KFDR: ['Wichita Falls (Frederick, OK)', 34.3622, -98.9767], KSHV: ['East Texas (Shreveport)', 32.4508, -93.8412],
  KLCH: ['Beaumont (Lake Charles, LA)', 30.1253, -93.2159], KPOE: ['Lufkin / Jasper (Fort Polk, LA)', 31.1553, -92.9761],
};
const LATE = 150e3, STOPPED = 360e3;              // no new piece from the feed for this long
const SCAN_LATE = 780e3, SCAN_STOPPED = 1200e3;   // or no new low scan decoded (the slowest scan plan takes 10 minutes)
const { GRID } = makeRadarCore(), RANGE = GRID.first + GRID.gates * GRID.step;
const $ = id => document.getElementById(id);
const store = {
  get(k) { try { return localStorage.getItem('liveRadar.' + k); } catch { return null; } },
  set(k, v) { try { localStorage.setItem('liveRadar.' + k, v); } catch { /* private window: just not remembered */ } },
};

// ---------- decoding happens in a worker so the line never stutters ----------
const makeWorker = () => new Worker(URL.createObjectURL(new Blob([`const core = (${makeRadarCore})();
onmessage = e => { const { id, bytes, cuts } = e.data;
  try { const d = core.decodeChunk(bytes); postMessage({ id, plan: d.plan, cut: d.radials[0] && d.radials[0].cut, rows: core.toRows(d.radials, cuts) }); }
  catch (err) { postMessage({ id, fail: String(err.message || err) }); } };`], { type: 'text/javascript' })));
const jobs = new Map(); let jobId = 0;
let worker = null;
function startWorker() {
  if (worker) worker.terminate();
  for (const j of jobs.values()) j.no(new Error('decoder restarted'));      // feed.js tries those pieces again
  jobs.clear(); worker = makeWorker(); worker.onerror = startWorker;
  worker.onmessage = e => { const j = jobs.get(e.data.id); if (!j) return; jobs.delete(e.data.id); e.data.fail ? j.no(new Error(e.data.fail)) : j.ok(e.data); };
}
startWorker();
const decode = (bytes, cuts) => new Promise((ok, no) => {
  const id = ++jobId; jobs.set(id, { ok, no }); worker.postMessage({ id, bytes, cuts }, [bytes.buffer]);
  setTimeout(() => { if (jobs.has(id)) startWorker(); }, 20000);
});

// ---------- where things are: km east and north of the radar, true distance and direction ----------
const RAD = Math.PI / 180;
function project(lat0, lon0) {
  const s0 = Math.sin(lat0 * RAD), c0 = Math.cos(lat0 * RAD);
  return (lon, lat) => {
    const s = Math.sin(lat * RAD), c = Math.cos(lat * RAD), d = (lon - lon0) * RAD;
    const x = c * Math.sin(d), y = c0 * s - s0 * c * Math.cos(d), h = Math.hypot(x, y);
    const k = h < 1e-9 ? 6371 : 6371 * Math.atan2(h, s0 * s + c0 * c * Math.cos(d)) / h;
    return [x * k, y * k];
  };
}
function decodeLine(str) {                        // see encode() in build/make_map_data.py
  const out = []; let i = 0, x = 0, y = 0;
  const next = () => { let r = 0, sh = 0, b; do { b = str.charCodeAt(i++) - 63; r |= (b & 31) << sh; sh += 5; } while (b >= 32); return r & 1 ? ~(r >> 1) : r >> 1; };
  while (i < str.length) { x += next(); y += next(); out.push(x / 1e4, y / 1e4); }
  return out;
}
const RAW = Object.fromEntries(['county', 'state', 'minor', 'major'].map(k => [k, MAP_DATA[k].map(decodeLine)]));
let map = null;
function buildMap(lat, lon) {
  const to = project(lat, lon), far = RANGE + 60;
  map = { lines: {}, to };
  for (const k in RAW) map.lines[k] = RAW[k].map(l => {
    const p = new Float32Array(l.length); let x0 = 1e9, y0 = 1e9, x1 = -1e9, y1 = -1e9;
    for (let i = 0; i < l.length; i += 2) {
      const [x, y] = to(l[i], l[i + 1]); p[i] = x; p[i + 1] = y;
      if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y;
    }
    return { p, x0, y0, x1, y1 };
  }).filter(l => l.x0 < far && l.x1 > -far && l.y0 < far && l.y1 > -far);
  const place = ([name, x, y, pop]) => { const q = to(x, y); return { name, x: q[0], y: q[1], pop }; };
  map.towns = MAP_DATA.towns.map(place).filter(t => Math.hypot(t.x, t.y) < far);
  map.counties = MAP_DATA.counties.map(place).filter(t => Math.hypot(t.x, t.y) < far);
}

// ---------- colors: dBZ -> color, the familiar green / yellow / red ----------
const STOPS = [[5, 70, 110, 130, 0], [14, 62, 128, 140, .45], [20, 52, 168, 92, .9], [28, 24, 132, 52, 1], [34, 16, 100, 40, 1], [36, 244, 228, 70, 1],
  [43, 240, 160, 32, 1], [49, 232, 60, 36, 1], [56, 160, 16, 24, 1], [62, 214, 60, 200, 1], [70, 250, 235, 255, 1]];
function colorAt(dbz) {
  if (dbz <= STOPS[0][0]) return STOPS[0].slice(1);
  for (let i = 1; i < STOPS.length; i++) if (dbz <= STOPS[i][0]) {
    const a = STOPS[i - 1], b = STOPS[i], f = (dbz - a[0]) / (b[0] - a[0]);
    return [1, 2, 3, 4].map(k => a[k] + (b[k] - a[k]) * f);
  }
  return STOPS.at(-1).slice(1);
}
$('bar').style.background = 'linear-gradient(90deg,' + Array.from({ length: 23 }, (_, i) => { const c = colorAt(12 + i * 2.5); return `rgba(${c.slice(0, 3).map(Math.round)},${c[3].toFixed(2)})`; }) + ')';

// ---------- the radar picture (WebGL): one texture row per half degree, replaced as the line passes ----------
const glc = $('gl'), gl = glc.getContext('webgl2', { antialias: false, alpha: false, powerPreference: 'low-power' });
let G = null;
function initGL() {
  const sh = (type, src) => { const s = gl.createShader(type); gl.shaderSource(s, src); gl.compileShader(s); if (!gl.getShaderParameter(s, gl.COMPILE_STATUS)) throw new Error(gl.getShaderInfoLog(s)); return s; };
  const prog = gl.createProgram();
  gl.attachShader(prog, sh(gl.VERTEX_SHADER, `#version 300 es
    void main(){ vec2 p = vec2((gl_VertexID<<1)&2, gl_VertexID&2); gl_Position = vec4(p*2.-1.,0,1); }`));
  gl.attachShader(prog, sh(gl.FRAGMENT_SHADER, `#version 300 es
    precision highp float; precision highp sampler2D;
    uniform sampler2D pic, held, ramp;            // held = the old row the line is crossing right now
    uniform vec2 size, center; uniform float scale, line, gray, dpr; uniform int heldRow;
    out vec4 color;
    const float GATES = ${GRID.gates}., FIRST = ${GRID.first}, STEP = ${GRID.step};
    float cell(int row, int g, bool ahead){
      if (g < 0 || g >= ${GRID.gates}) return 0.;
      row = (row + 720) % 720;
      return (row == heldRow && ahead) ? texelFetch(held, ivec2(g,0), 0).r : texelFetch(pic, ivec2(g,row), 0).r;
    }
    // Smooth between neighbouring measurements; "nothing there" counts as a very low value.
    float at(float az, float km, bool ahead){
      float r = az*2. - .5, g = (km - FIRST)/STEP, fr = fract(r), fg = fract(g); int ri = int(floor(r)), gi = int(floor(g));
      vec4 v = vec4(cell(ri,gi,ahead), cell(ri+1,gi,ahead), cell(ri,gi+1,ahead), cell(ri+1,gi+1,ahead))*255.;
      v = max(v, 66.);                            // 0 dBZ
      return mix(mix(v.x,v.y,fr), mix(v.z,v.w,fr), fg);
    }
    void main(){
      vec2 px = gl_FragCoord.xy - size*.5, km = px/scale + center;
      float d = length(km), az = mod(degrees(atan(km.x, km.y)), 360.), behind = mod(line - az, 360.);
      vec3 c = vec3(.043,.067,.090);
      if (d < ${RANGE.toFixed(3)}) {
        c = vec3(.055,.086,.112);
        bool ahead = behind > 180.;
        float w = 1./scale, n = clamp(ceil(w/STEP), 1., 8.), v = 0.;
        for (float i = 0.; i < n; i++) v += at(az, d + w*((i+.5)/n - .5), ahead);
        vec4 q = texture(ramp, vec2((v/n + .5)/256., .5));
        c = mix(c, q.rgb, q.a);
        c = mix(c, vec3(dot(c, vec3(.3,.59,.11))), gray);
        float live = 1. - gray;
        c += vec3(.10,.30,.19) * live * exp(-behind/9.) * .8 * smoothstep(0., 6., d*scale/dpr);
        float off = radians(behind > 180. ? behind - 360. : behind);
        float dist = abs(off) < 1.57 ? abs(sin(off))*d*scale : 1e6;
        c = mix(c, mix(vec3(.75,1.,.86), vec3(.55), gray), (1. - smoothstep(.6*dpr, 1.7*dpr, dist)) * .95);
      }
      color = vec4(c, 1.);
    }`));
  gl.linkProgram(prog);
  if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) throw new Error(gl.getProgramInfoLog(prog));
  gl.useProgram(prog); gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
  const tex = (unit, w, h, fmt, fmt2, data, filter) => {
    gl.activeTexture(gl.TEXTURE0 + unit); gl.bindTexture(gl.TEXTURE_2D, gl.createTexture());
    gl.texImage2D(gl.TEXTURE_2D, 0, fmt, w, h, 0, fmt2, gl.UNSIGNED_BYTE, data);
    for (const [a, b] of [[gl.TEXTURE_MIN_FILTER, filter], [gl.TEXTURE_MAG_FILTER, filter], [gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE], [gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE]]) gl.texParameteri(gl.TEXTURE_2D, a, b);
  };
  const ramp = new Uint8Array(1024);
  for (let i = 0; i < 256; i++) { const c = colorAt(i / 2 - 33); ramp.set([c[0], c[1], c[2], c[3] * 255], i * 4); }
  tex(0, GRID.gates, 720, gl.R8, gl.RED, paint.data, gl.NEAREST);
  tex(1, GRID.gates, 1, gl.R8, gl.RED, null, gl.NEAREST);
  tex(2, 256, 1, gl.RGBA8, gl.RGBA, ramp, gl.LINEAR);
  G = {}; for (const u of ['pic', 'held', 'ramp', 'size', 'center', 'scale', 'line', 'gray', 'dpr', 'heldRow']) G[u] = gl.getUniformLocation(prog, u);
  gl.uniform1i(G.pic, 0); gl.uniform1i(G.held, 1); gl.uniform1i(G.ramp, 2);
}

// What is on screen now: the data, and for each row when it was measured and from which scan.
const paint = { data: new Uint8Array(720 * GRID.gates), time: new Float64Array(720), scan: new Array(720).fill(''), held: -1 };
function putRow(row, scan) {
  const line = scan.data.subarray(row * GRID.gates, (row + 1) * GRID.gates);
  paint.data.set(line, row * GRID.gates); paint.time[row] = scan.times[row]; paint.scan[row] = scan.id;
  gl.activeTexture(gl.TEXTURE0); gl.texSubImage2D(gl.TEXTURE_2D, 0, 0, row, GRID.gates, 1, gl.RED, gl.UNSIGNED_BYTE, line);
}
function crossInto(row) {                         // the line enters a row: keep the old one for the part still ahead of it
  gl.activeTexture(gl.TEXTURE1);
  gl.texSubImage2D(gl.TEXTURE_2D, 0, 0, 0, GRID.gates, 1, gl.RED, gl.UNSIGNED_BYTE, paint.data.subarray(row * GRID.gates, (row + 1) * GRID.gates));
  paint.held = row;
  const from = [...sweep.ready].reverse().find(s => s.times[row]);
  if (from && from.times[row] >= paint.time[row]) putRow(row, from);
}
function clearPicture() {
  paint.data.fill(0); paint.time.fill(0); paint.scan.fill(''); paint.held = -1;
  gl.activeTexture(gl.TEXTURE0); gl.texSubImage2D(gl.TEXTURE_2D, 0, 0, 0, GRID.gates, 720, gl.RED, gl.UNSIGNED_BYTE, paint.data);
}

// ---------- the line ----------
// The dish measures the lowest tilt in about 30 seconds, then looks higher for minutes. The line is slowed so one
// turn takes as long as the wait between low scans; that way every pass draws rain the last pass didn't have.
let feed = null, site = '', turnSecs = +(store.get('turn') || 0);
const sweep = { angle: 0, speed: 0, ready: [], releasedAt: 0, begun: false, settled: false };

function releaseScans(t) {
  for (const s of feed.scans) {
    if (sweep.begun && s.start - newestScan().start > 900e3) { sweep.begun = false; sweep.ready = []; }   // long break: start a new picture
    if (sweep.ready.includes(s) || (sweep.ready.length && s.start < sweep.ready.at(-1).start)) continue;
    if (!sweep.begun) {                           // first picture: the last finished scan
      clearPicture(); sweep.begun = true; sweep.ready.push(s); sweep.releasedAt = t; continue;
    }
    // Wait until the dish has passed the line; from there it stays ahead, so the line never outruns the data.
    const row = Math.floor(sweep.angle * 2); let ok = true;
    for (let k = 1; k <= 24 && ok; k++) ok = s.times[(row + k) % 720] > 0;
    if (ok || s.count >= 700 || t - s.start > 90e3) { sweep.ready.push(s); sweep.releasedAt = t; }
  }
  sweep.ready = sweep.ready.filter(s => feed.scans.includes(s));
  // Blank directions don't wait for the line: fill them from the oldest scan as soon as its pieces are in.
  for (let r = 0; r < 720; r++) if (!paint.time[r]) { const s = sweep.ready.find(x => x.times[r]); if (s) putRow(r, s); }
  // Loading can bring in several scans (storm mode has up to four a volume): open on the one just before the newest.
  if (!sweep.settled && feed.checkedAt) {
    sweep.settled = true; const s = sweep.ready.at(-2);
    if (s) for (let r = 0; r < 720; r++) if (s.times[r] > paint.time[r]) putRow(r, s);
  }
}
const newestScan = () => sweep.ready.at(-1);
const undrawn = s => { let n = 0; for (let r = 0; r < 720; r++) if (s.times[r] && paint.time[r] < s.times[r]) n++; return n; };
const nextDue = s => Math.min(sweep.releasedAt + feed.interval, s.start + feed.interval + 45e3);

function wantedSpeed(t) {
  const s = newestScan(), level = health(t).level; if (!s || level === 'stop' || level === 'wait') return 0;
  if (turnSecs) return 360 / turnSecs;
  const T = Math.min(720, Math.max(60, (feed.interval || 240e3) / 1000)), base = 360 / T;
  if (!feed.interval) return base;
  return Math.min(1.5 * base, Math.max(.6 * base, (undrawn(s) + 720 - s.count) / 2 / Math.max(5, (nextDue(s) - t) / 1000)));
}
function advance(dt, t) {
  releaseScans(t);
  if (!sweep.begun) return;
  const want = wantedSpeed(t);
  sweep.speed += (want - sweep.speed) * Math.min(1, dt / 1.5);
  if (!want && sweep.speed < .02) sweep.speed = 0;
  const from = Math.floor(sweep.angle * 2), next = sweep.angle + Math.min(360, sweep.speed * dt);
  for (let r = from + 1; r <= Math.floor(next * 2); r++) crossInto(r % 720);
  sweep.angle = next % 360;
}

function health(t) {
  if (!feed) return { level: 'wait' };
  const age = feed.lastUpload ? t - feed.lastUpload : 0;
  if (!feed.lastUpload) return { level: feed.error ? 'stop' : 'wait', age };
  if (age > LATE && !feed.error && t - feed.checkedAt > 60e3) return { level: 'wait', age };        // just woke up: look first
  const s = feed.scans.at(-1), scanAge = s ? t - s.end : 0;
  if (!s && t - feed.began > 120e3) return { level: 'stop', age: t - feed.began, noScan: true };   // pieces arrive but none can be read
  if (age <= STOPPED && scanAge > SCAN_LATE) return { level: scanAge > SCAN_STOPPED ? 'stop' : 'late', age: scanAge, noScan: true };
  return { level: age > STOPPED ? 'stop' : age > LATE ? 'late' : 'ok', age };
}

// ---------- words ----------
const clock = t => new Date(t).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' });
const when = t => (new Date(t).toDateString() === new Date().toDateString() ? '' : new Date(t).toLocaleDateString([], { month: 'short', day: 'numeric' }) + ', ') + clock(t);
function span(ms) {
  const s = Math.max(0, Math.round(ms / 1000));
  if (s < 60) return s + ' sec';
  if (s < 3600) return Math.floor(s / 60) + ' min' + (s < 600 && s % 60 ? ' ' + s % 60 + ' sec' : '');
  return s < 172800 ? Math.floor(s / 3600) + ' hr ' + Math.floor(s % 3600 / 60) + ' min' : Math.floor(s / 86400) + ' days';
}
function setText(id, text) { if ($(id).textContent !== text) $(id).textContent = text; }
function updateLabel() {
  if (!feed) return;
  const t = Date.now(), h = health(t), s = newestScan(), row = Math.floor(sweep.angle * 2) % 720, at = paint.time[row];
  $('info').className = 'panel ' + (h.level === 'late' ? 'warn' : h.level === 'stop' ? 'stop' : '');
  const offline = feed.error && !/no data/.test(feed.error);
  $('banner').hidden = h.level !== 'stop' && !!G;
  if (!G) { setText('banner', 'The graphics stopped. Reloading in a moment.'); setText('behind', 'No picture'); setText('state', ''); return; }
  if (h.level === 'stop') {
    const b = document.createElement('b'), rest = document.createElement('span');
    b.textContent = offline ? "Can't reach the radar feed" : h.noScan ? `No new scan from ${site}` : `${site} has stopped sending`;
    rest.textContent = (offline ? 'Check the internet. ' : 'Another station may cover you. ') +
      (at ? `The gray picture is old: ${when(at)}. ` : '') + 'Still trying.';
    if ($('banner').textContent !== b.textContent + rest.textContent) $('banner').replaceChildren(b, rest);
    setText('behind', feed.lastUpload && at ? `Stopped ${span(h.age)} ago` : 'No picture yet');
    setText('state', feed.lastUpload ? `Last data ${when(h.noScan ? t - h.age : feed.lastUpload)}` : 'Trying again every few seconds');
    return;
  }
  if (!sweep.begun || !s || h.level === 'wait') { setText('behind', 'Getting the latest scan…'); setText('state', site); return; }
  setText('behind', at ? `${span(t - at)} behind live` : 'No data in this direction yet');
  const left = undrawn(s), due = feed.interval ? nextDue(s) - t : 0, soon = due > 20e3 ? `in about ${due < 90e3 ? Math.ceil(due / 15e3) * 15 + ' sec' : Math.round(due / 60e3) + ' min'}` : 'any moment';
  setText('state', h.level === 'late' ? `Feed is running late: nothing new for ${span(h.age)}`
    : left > 4 || t - s.start < 40e3 ? `Drawing the ${clock(s.start)} scan` : `${clock(s.start)} scan is ${s.count < 716 ? 'drawn, but part of it never arrived' : 'all drawn'}. Next one ${soon}`);
  const every = feed.interval ? span(Math.round(feed.interval / 15e3) * 15e3) : 'a few minutes';
  setText('about', `Real rain from the National Weather Service radar ${site}, at its lowest tilt. The dish measures that tilt in about ${span(Math.max(20e3, s.end - s.start))}, ` +
    `then looks higher up and comes back about every ${every} (more often in storms). ` +
    (turnSecs ? 'The line turns faster than that, so some passes draw the same scan again until the next one arrives.' : 'The line is slowed to match, so each turn draws a new scan. Ahead of the line is the scan before it.') +
    ' “Behind live” is the age of the rain right under the line. Faint blue-gray near the radar is often birds, bugs or ground, not rain.');
}

// ---------- map lines and names (2D canvas, redrawn only when the view changes) ----------
const top2 = $('top'), ctx = top2.getContext('2d'), view = { x: 0, y: 0, s: 2 }; let dirty = true, W = 0, H = 0, dpr = 1, glDpr = 1, glMax = 2, me = null;   // glMax: the TV app lowers it
function fit() { view.x = view.y = 0; view.s = Math.min(W, H) / 2 / 215; dirty = true; }
function resize() {
  const first = !W; dpr = Math.min(2, devicePixelRatio || 1); W = innerWidth; H = innerHeight;
  glDpr = Math.min(glMax, dpr);
  for (const [c, d] of [[glc, glDpr], [top2, dpr]]) { c.width = Math.round(W * d); c.height = Math.round(H * d); }
  if (first) fit(); dirty = true;
}
function drawMap() {
  const s = view.s, X = x => W / 2 + (x - view.x) * s, Y = y => H / 2 - (y - view.y) * s;
  const hx = W / 2 / s, hy = H / 2 / s, x0 = view.x - hx, x1 = view.x + hx, y0 = view.y - hy, y1 = view.y + hy;
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0); ctx.clearRect(0, 0, W, H);
  if (!map) return;
  const lines = (kind, color, width) => {
    ctx.beginPath();
    for (const l of map.lines[kind]) {
      if (l.x1 < x0 || l.x0 > x1 || l.y1 < y0 || l.y0 > y1 || (l.x1 - l.x0 + l.y1 - l.y0) * s < 1.5) continue;
      const p = l.p; ctx.moveTo(X(p[0]), Y(p[1]));
      for (let i = 2; i < p.length; i += 2) ctx.lineTo(X(p[i]), Y(p[i + 1]));
    }
    ctx.strokeStyle = color; ctx.lineWidth = width; ctx.lineJoin = 'round'; ctx.stroke();
  };
  if (s > 2.6) lines('minor', `rgba(214,190,150,${Math.min(.34, (s - 2.6) * .12)})`, .8);
  lines('county', 'rgba(205,222,235,.24)', .8);
  lines('major', `rgba(236,200,140,${Math.min(.62, .3 + s * .05)})`, s > 4 ? 1.7 : 1.1);
  lines('state', 'rgba(232,241,248,.6)', 1.5);

  ctx.textAlign = 'center'; ctx.textBaseline = 'middle'; ctx.lineJoin = 'round';
  const boxes = [], text = (str, x, y, font, fill) => { ctx.font = font; ctx.strokeStyle = 'rgba(6,10,14,.8)'; ctx.lineWidth = 3; ctx.strokeText(str, x, y); ctx.fillStyle = fill; ctx.fillText(str, x, y); };
  const free = (l, t, r, b) => { if (boxes.some(q => l < q[2] && r > q[0] && t < q[3] && b > q[1])) return false; boxes.push([l, t, r, b]); return true; };
  for (const mi of [50, 100, 150, 200, 250]) {    // distance rings
    const r = mi * 1.609344 * s;
    ctx.beginPath(); ctx.arc(X(0), Y(0), r, 0, 7); ctx.strokeStyle = 'rgba(125,255,176,.13)'; ctx.lineWidth = 1; ctx.stroke();
    if (free(X(0) - 20, Y(0) + r - 8, X(0) + 20, Y(0) + r + 8)) text(mi + ' mi', X(0), Y(0) + r, '11px "Segoe UI",system-ui,sans-serif', 'rgba(150,220,180,.65)');
  }
  for (const t of map.towns) {                    // biggest first; smaller ones where there is room
    const x = X(t.x), y = Y(t.y); if (x < -40 || x > W + 40 || y < -10 || y > H + 10) continue;
    const size = t.pop > 400000 ? 15 : t.pop > 80000 ? 13.5 : t.pop > 10000 ? 12.5 : 11.5, pad = t.pop > 80000 ? 6 : s > 6 ? 8 : 16;
    const w = t.name.length * size * .54 + 8;
    if (!free(x - w / 2 - pad, y - 5 - pad / 2, x + w / 2 + pad, y + size + 5 + pad / 2)) continue;
    ctx.beginPath(); ctx.arc(x, y, 1.8, 0, 7); ctx.fillStyle = '#fff'; ctx.fill();
    text(t.name, x, y + size * .75 + 2, `${t.pop > 80000 ? 600 : 400} ${size}px "Segoe UI",system-ui,sans-serif`, t.pop > 10000 ? '#fff' : 'rgba(255,255,255,.85)');
  }
  if (s > 3.2) for (const c of map.counties) {
    const x = X(c.x), y = Y(c.y), n = c.name.toUpperCase(), w = n.length * 8;
    if (x > 0 && x < W && y > 0 && y < H && free(x - w / 2, y - 8, x + w / 2, y + 8)) text(n, x, y, '10.5px "Segoe UI",system-ui,sans-serif', 'rgba(170,195,212,.75)');
  }
  if (me) {
    const [mx, my] = map.to(me[1], me[0]), x = X(mx), y = Y(my);
    ctx.beginPath(); ctx.arc(x, y, 7, 0, 7); ctx.fillStyle = '#3d9bff'; ctx.fill(); ctx.lineWidth = 2.5; ctx.strokeStyle = '#fff'; ctx.stroke();
  }
}

let last = 0;
function frame(ms) {
  const t = Date.now(), dt = last ? (ms - last) / 1000 : 0; last = ms;
  if (feed && G) {
    advance(dt, t);
    gl.viewport(0, 0, glc.width, glc.height);
    gl.uniform2f(G.size, glc.width, glc.height); gl.uniform2f(G.center, view.x, view.y); gl.uniform1f(G.scale, view.s * glDpr);
    gl.uniform1f(G.line, sweep.angle); gl.uniform1f(G.gray, ['stop', 'wait'].includes(health(t).level) ? 1 : 0); gl.uniform1f(G.dpr, glDpr); gl.uniform1i(G.heldRow, paint.held);
    gl.drawArrays(gl.TRIANGLES, 0, 3);
  }
  if (dirty) { dirty = false; drawMap(); }
  requestAnimationFrame(frame);
}

// ---------- moving around ----------
function zoomAt(f, x = W / 2, y = H / 2) {
  const s = Math.min(60, Math.max(.45, view.s * f)), dx = x - W / 2, dy = H / 2 - y;
  view.x += dx / view.s - dx / s; view.y += dy / view.s - dy / s; view.s = s; keepNear();
}
function keepNear() { const d = Math.hypot(view.x, view.y); if (d > RANGE) { view.x *= RANGE / d; view.y *= RANGE / d; } dirty = true; }
const fingers = new Map();
top2.addEventListener('pointerdown', e => { top2.setPointerCapture(e.pointerId); fingers.set(e.pointerId, [e.clientX, e.clientY]); });
for (const type of ['pointerup', 'pointercancel', 'lostpointercapture']) top2.addEventListener(type, e => fingers.delete(e.pointerId));
top2.addEventListener('pointermove', e => {
  const was = fingers.get(e.pointerId); if (!was) return;
  const other = [...fingers].find(([id]) => id !== e.pointerId);
  view.x -= (e.clientX - was[0]) / view.s / fingers.size; view.y += (e.clientY - was[1]) / view.s / fingers.size;
  if (other) {
    const [ox, oy] = other[1], a = Math.hypot(was[0] - ox, was[1] - oy), b = Math.hypot(e.clientX - ox, e.clientY - oy);
    if (a > 10 && b > 10) zoomAt(b / a, (e.clientX + ox) / 2, (e.clientY + oy) / 2);
  }
  fingers.set(e.pointerId, [e.clientX, e.clientY]); keepNear();
});
top2.addEventListener('wheel', e => { e.preventDefault(); zoomAt(Math.exp(-e.deltaY * .0015), e.clientX, e.clientY); }, { passive: false });
top2.addEventListener('dblclick', e => zoomAt(2, e.clientX, e.clientY));
$('in').onclick = () => zoomAt(1.5); $('out').onclick = () => zoomAt(1 / 1.5); $('home').onclick = fit;
addEventListener('resize', resize);

// ---------- choosing a station ----------
let noteTimer = 0;
function note(text) { $('note').textContent = text; $('note').hidden = false; clearTimeout(noteTimer); noteTimer = setTimeout(() => { $('note').hidden = true; }, 9000); }
function choose(id) {
  if (feed) feed.stop();
  site = id; store.set('station', id); $('station').value = id;
  for (const k of ['info', 'zoom', 'key']) $(k).hidden = false;
  $('welcome').hidden = $('banner').hidden = true; glc.hidden = false;
  Object.assign(sweep, { angle: 0, speed: 0, ready: [], releasedAt: 0, begun: false, settled: false }); clearPicture();
  buildMap(STATIONS[id][1], STATIONS[id][2]); fit();
  document.title = `Live Radar: ${STATIONS[id][0]}`;
  feed = makeFeed({ site: id, decode }); feed.began = Date.now(); feed.run(); updateLabel();
}
function locate() {
  if (!navigator.geolocation) return note("This browser can't share your location. Pick a station from the list.");
  note('Asking your browser where you are…'); const before = site;
  navigator.geolocation.getCurrentPosition(p => {
    me = [p.coords.latitude, p.coords.longitude];   // kept in this page only: not saved, not sent
    const near = Object.entries(STATIONS).map(([id, s]) => [Math.hypot(...project(s[1], s[2])(me[1], me[0])), id]).sort((a, b) => a[0] - b[0])[0];
    if (near[1] !== site && site === before) choose(near[1]);   // unless he picked one while waiting
    dirty = true; note(`Closest radar: ${STATIONS[near[1]][0]}, ${Math.round(near[0] / 1.609344)} miles away. The blue dot is you.`);
  }, () => note("Your browser didn't share your location. Pick a station from the list."), { timeout: 15000, maximumAge: 600000 });
}
const options = () => Object.entries(STATIONS).sort((a, b) => a[1][0].localeCompare(b[1][0])).map(([id, s]) => new Option(`${s[0]} (${id})`, id));
$('station').append(...options()); $('station2').append(new Option('Or pick from the list…', ''), ...options());
$('station').onchange = e => choose(e.target.value); $('station2').onchange = e => e.target.value && choose(e.target.value);
$('locate').onclick = $('locate2').onclick = locate;
$('turn').value = String(turnSecs); if ($('turn').selectedIndex < 0) { turnSecs = 0; $('turn').value = '0'; }
$('turn').onchange = e => { turnSecs = +e.target.value; store.set('turn', turnSecs); updateLabel(); };

resize();
if (!gl) { $('banner').hidden = false; $('banner').textContent = 'This browser has 3D graphics (WebGL) turned off, and the radar needs it.'; }
else {
  initGL();
  glc.addEventListener('webglcontextlost', e => { e.preventDefault(); G = null; setTimeout(() => { if (!G) location.reload(); }, 6000); });
  glc.addEventListener('webglcontextrestored', () => { paint.held = -1; initGL(); });
  setInterval(updateLabel, 1000); requestAnimationFrame(frame);
  if (STATIONS[store.get('station')]) choose(store.get('station')); else $('welcome').hidden = false;
}
