// NEXRAD Level II real-time chunk decoder: bzip2 + Message 31 (radials) + Message 5 (scan plan).
// Runs in the page's worker and in Node (tests). No dependencies.
// Format: NWS ICD 2620002 (messages) and 2620010 (volume header, compressed records).
function makeRadarCore() {
  'use strict';

  // ---------- bzip2 ----------
  function bunzip2(src) {
    let pos = 0, bitBuf = 0, bitCnt = 0;
    const bits = n => {
      let v = 0;
      while (n > 0) {
        if (bitCnt === 0) {
          if (pos >= src.length) throw new Error('bzip2: data ended early');
          bitBuf = src[pos++]; bitCnt = 8;
        }
        const take = Math.min(n, bitCnt);
        v = v * (1 << take) + ((bitBuf >> (bitCnt - take)) & ((1 << take) - 1));
        bitCnt -= take; n -= take;
      }
      return v;
    };
    if (bits(24) !== 0x425a68) throw new Error('bzip2: bad header');
    const blockMax = (bits(8) - 48) * 100000;
    if (!(blockMax >= 100000 && blockMax <= 900000)) throw new Error('bzip2: bad block size');
    const tt = new Uint32Array(blockMax);
    let out = new Uint8Array(1 << 20), outLen = 0;
    const put = (b, n) => {
      if (outLen + n > out.length) {
        const bigger = new Uint8Array(Math.max(out.length * 2, outLen + n));
        bigger.set(out); out = bigger;
      }
      out.fill(b, outLen, outLen + n); outLen += n;
    };

    for (;;) {
      const magicHi = bits(24), magicLo = bits(24);
      if (magicHi === 0x177245 && magicLo === 0x385090) return out.subarray(0, outLen);
      if (magicHi !== 0x314159 || magicLo !== 0x265359) throw new Error('bzip2: bad block');
      bits(32);                                   // block checksum (S3 already checks the transfer)
      if (bits(1)) throw new Error('bzip2: randomised block');
      const origPtr = bits(24);

      const used = [];
      const groups = bits(16);
      for (let i = 0; i < 16; i++) if (groups & (0x8000 >> i)) {
        const m = bits(16);
        for (let j = 0; j < 16; j++) if (m & (0x8000 >> j)) used.push(i * 16 + j);
      }
      const nTables = bits(3), nSel = bits(15);
      if (!used.length || nTables < 2 || nTables > 6 || !nSel) throw new Error('bzip2: bad tables');
      const mtfT = [0, 1, 2, 3, 4, 5], selectors = new Uint8Array(nSel);
      for (let i = 0; i < nSel; i++) {
        let j = 0;
        while (bits(1)) if (++j >= nTables) throw new Error('bzip2: bad selector');
        const v = mtfT.splice(j, 1)[0]; mtfT.unshift(v); selectors[i] = v;
      }
      const alpha = used.length + 2, tables = [];
      for (let t = 0; t < nTables; t++) {
        const len = new Uint8Array(alpha);
        let L = bits(5);
        for (let i = 0; i < alpha; i++) {
          for (;;) {
            if (L < 1 || L > 20) throw new Error('bzip2: bad code length');
            if (!bits(1)) break;
            L += bits(1) ? -1 : 1;
          }
          len[i] = L;
        }
        const count = new Int32Array(22), perm = [];
        for (let l = 1; l <= 20; l++) for (let i = 0; i < alpha; i++) if (len[i] === l) { perm.push(i); count[l]++; }
        const limit = new Int32Array(22).fill(-1), base = new Int32Array(22);
        let code = 0, idx = 0;
        for (let l = 1; l <= 20; l++) {
          base[l] = idx - code; code += count[l]; idx += count[l];
          limit[l] = code - 1; code <<= 1;
        }
        tables.push({ limit, base, perm });
      }

      const counts = new Uint32Array(256), eob = alpha - 1;
      let n = 0, run = 0, runBit = 1, sel = 0, left = 0, table = null;
      const mtf = used.slice();
      for (;;) {
        if (left === 0) {
          if (sel >= nSel) throw new Error('bzip2: ran out of selectors');
          table = tables[selectors[sel++]]; left = 50;
        }
        left--;
        let l = 1, code = bits(1);
        while (code > table.limit[l]) { if (++l > 20) throw new Error('bzip2: bad code'); code = code * 2 + bits(1); }
        const sym = table.perm[code + table.base[l]];
        if (sym === undefined) throw new Error('bzip2: bad code');
        if (sym <= 1) { run += runBit << sym; runBit <<= 1; if (run > blockMax) throw new Error('bzip2: bad run'); continue; }
        if (run) {
          if (n + run > blockMax) throw new Error('bzip2: block too long');
          const b = mtf[0]; counts[b] += run; tt.fill(b, n, n + run); n += run; run = 0; runBit = 1;
        }
        if (sym === eob) break;
        if (n >= blockMax) throw new Error('bzip2: block too long');
        const j = sym - 1, b = mtf[j];
        mtf.copyWithin(1, 0, j); mtf[0] = b;
        counts[b]++; tt[n++] = b;
      }
      if (origPtr >= n) throw new Error('bzip2: bad pointer');

      const start = new Uint32Array(256);
      for (let i = 0, s = 0; i < 256; i++) { start[i] = s; s += counts[i]; }
      for (let i = 0; i < n; i++) tt[start[tt[i] & 255]++] |= i << 8;
      let p = tt[origPtr] >>> 8, last = -1, same = 0;
      for (let i = 0; i < n; i++) {
        const v = tt[p], b = v & 255; p = v >>> 8;
        if (same === 4) { put(last, b); same = 0; last = -1; continue; }
        if (b === last) same++; else { last = b; same = 1; }
        if (outLen === out.length) put(b, 1); else out[outLen++] = b;
      }
    }
  }

  // ---------- Archive II records ----------
  // Yields each decompressed record of a chunk. The first chunk of a volume starts with a 24-byte header.
  function* records(bytes) {
    const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    let p = bytes[0] === 0x41 && bytes[1] === 0x52 ? 24 : 0;       // "AR2V"
    while (p + 4 <= bytes.length) {
      const size = Math.abs(dv.getInt32(p)); p += 4;
      if (!size) break;
      if (p + size > bytes.length) throw new Error('chunk is cut short');
      yield bunzip2(bytes.subarray(p, p + size));
      p += size;
    }
  }

  function readRadial(dv, b, at, end) {           // at = start of the Message 31 body
    const r = {
      time: (dv.getUint16(at + 8) - 1) * 86400000 + dv.getUint32(at + 4),
      num: dv.getUint16(at + 10),
      az: dv.getFloat32(at + 12),
      spacing: dv.getUint8(at + 20) === 1 ? 0.5 : 1,
      status: dv.getUint8(at + 21) & 0x7f,
      cut: dv.getUint8(at + 22),
      el: dv.getFloat32(at + 24),
      moments: {},
    };
    const nBlocks = dv.getUint16(at + 30);
    for (let i = 0; i < nBlocks && i < 10; i++) {
      const q = at + dv.getUint32(at + 32 + 4 * i);
      if (q === at || q + 28 > end) continue;
      const name = String.fromCharCode(b[q + 1], b[q + 2], b[q + 3]);
      if (name === 'VOL') {
        r.lat = dv.getFloat32(q + 8); r.lon = dv.getFloat32(q + 12); r.vcp = dv.getUint16(q + 40);
      } else if (b[q] === 0x44) {
        const gates = dv.getUint16(q + 8), word = dv.getUint8(q + 19), len = gates * word / 8;
        if (q + 28 + len > end) continue;
        r.moments[name.trim()] = {
          gates, word, first: dv.getUint16(q + 10) / 1000, step: dv.getUint16(q + 12) / 1000,   // km
          scale: dv.getFloat32(q + 20), offset: dv.getFloat32(q + 24),
          raw: b.slice(q + 28, q + 28 + len),     // value = (raw - offset) / scale; 0 = nothing, 1 = range folded
        };
      }
    }
    return r;
  }

  function readPlan(dv, at) {                     // Message 5: the volume's list of cuts
    const plan = { vcp: dv.getUint16(at + 4), cuts: [] }, n = dv.getUint16(at + 6);
    for (let i = 0; i < n && i < 40; i++) {
      const q = at + 22 + 46 * i, rate = dv.getUint16(q + 8), supp = dv.getUint16(q + 28);
      let angle = dv.getUint16(q) * 180 / 32768; if (angle > 180) angle -= 360;
      let dps = 0; for (let k = 3; k < 16; k++) if (rate & (1 << k)) dps += 22.5 / (1 << (14 - k)) ;
      plan.cuts.push({
        el: angle, wave: dv.getUint8(q + 3),      // 1 surveillance, 2 Doppler, 3 Doppler w/o ambiguity, 4 batch, 5 staggered
        half: (dv.getUint8(q + 4) & 1) === 1,     // half-degree radials
        rate: dps, sails: (supp & 1) === 1,
      });
    }
    return plan;
  }

  // Decode one chunk: { plan?, radials: [] }
  function decodeChunk(bytes) {
    const out = { plan: null, radials: [] };
    for (const b of records(bytes)) {
      const dv = new DataView(b.buffer, b.byteOffset, b.byteLength);
      let p = 0;
      while (p + 28 <= b.length) {                // 12 bytes of padding, then a 16-byte message header
        const size = dv.getUint16(p + 12) * 2, type = dv.getUint8(p + 15), body = p + 28;
        if (type === 31) {
          const end = p + 12 + size;
          if (size < 48 || end > b.length) throw new Error('radial is cut short');
          out.radials.push(readRadial(dv, b, body, end));
          p = end;
        } else {
          if (type === 5 && p + 2432 <= b.length) out.plan = readPlan(dv, body);
          p += 2432;                              // every other message sits in fixed-size frames
        }
      }
    }
    return out;
  }

  // ---------- fixed grid for painting: 720 rows of half a degree, GATES steps of 0.25 km ----------
  const GRID = { rows: 720, gates: 1840, first: 2.125, step: 0.25 };

  // Reflectivity of the wanted cuts as grid rows. Byte: 0 = nothing there, else (dBZ + 33) * 2.
  function toRows(radials, cuts) {
    const use = radials.filter(r => r.moments.REF && (!cuts || cuts.includes(r.cut)));
    const out = [];
    for (const r of use) {
      const m = r.moments.REF, line = new Uint8Array(GRID.gates), lut = new Uint8Array(256);
      if (m.word !== 8 || !m.scale) continue;
      for (let v = 2; v < 256; v++) lut[v] = Math.max(1, Math.min(255, Math.round(((v - m.offset) / m.scale + 33) * 2)));
      const wide = Math.max(1, Math.round(m.step / GRID.step)), at = Math.round((m.first - m.step / 2 - GRID.first + GRID.step / 2) / GRID.step);
      for (let g = 0; g < m.gates; g++) for (let k = 0; k < wide; k++) {
        const i = at + g * wide + k;
        if (i >= 0 && i < GRID.gates) line[i] = lut[m.raw[g]];
      }
      const row = Math.floor(((r.az % 360) + 360) % 360 / r.spacing) * (r.spacing * 2);
      for (let k = 0; k < r.spacing * 2; k++) out.push({ row: (row + k) % GRID.rows, time: r.time, cut: r.cut, el: r.el, line });
    }
    return out;
  }

  return { bunzip2, decodeChunk, toRows, GRID };
}
if (typeof module !== 'undefined') module.exports = makeRadarCore();
