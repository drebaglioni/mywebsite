/* A garment going in or out of the O of its name.
   How the fabric moves was worked out beforehand: two panels sewn together, with sleeves, an open neck and an open hem,
   drawn through a ring that gives. It is kept as one average pose and a few dozen ways to differ from it, and those
   are mixed again here, moment by moment. Lengths are garment heights from the middle of the O: x right, y down, z to the viewer.
   This file also runs as a helper in the background, which unpacks the movements so that the page never stutters. */
(() => {
    'use strict';

    const LIP = 0.03;       // how far the edge of the O is rounded
    const RATE = 60;        // moments a second

    const clamp = (v, a = 0, b = 1) => Math.min(b, Math.max(a, v));
    const smooth = (a, b, v) => { const k = clamp((v - a) / (b - a)); return k * k * (3 - 2 * k); };

    // ------------------------------------------------------------ unpacking

    const unpack = async (address) => {
        const file = await fetch(address);
        if (!file.ok) throw new Error(`${address}: ${file.status}`);
        return new Uint8Array(await new Response(file.body.pipeThrough(new DecompressionStream('deflate'))).arrayBuffer());
    };
    /** Whole numbers of one or two bytes, with the sign in the last bit. */
    const reader = (bytes, at) => (count, wide) => {
        const out = new Int32Array(count);
        for (let i = 0; i < count; i++) {
            const v = wide > 1 ? bytes[at + i] | bytes[at + count + i] << 8 : bytes[at + i];
            out[i] = v & 1 ? -((v + 1) >> 1) : v >> 1;
        }
        at += count * wide;
        return out;
    };

    /** What a garment is made of: its threads, the triangles between them, and where each thread is in the photos. */
    class Shape {
        constructor(bytes) {
            const view = new DataView(bytes.buffer, bytes.byteOffset), whole = (i) => view.getUint32(i * 4, true);
            const n = this.n = whole(0), hidden = whole(4), unit = whole(5), close = whole(8), wide = bytes.subarray(36, 47), read = reader(bytes, 48);
            this.counts = [whole(1), whole(2), whole(3)];                               // front, back, and the inside of the back seen past an edge
            this.hangs = [view.getFloat32(24, true), view.getFloat32(28, true)];        // where the garment's middle is, from the O
            const total = this.counts[0] + this.counts[1] + this.counts[2];
            const place = read(n * 2, wide[0]), back = read(n * 2, wide[1]), far = read(hidden, wide[2]), shift = read(hidden * 2, wide[3]), dim = read(n, wide[4]);
            const [a, b, c] = [5, 6, 7].map((k) => read(total, wide[k])), corners = this.corners = new Uint32Array(total * 3);
            for (let i = 0, q = 0; i < total; i++) { q += a[i]; corners[i * 3] = q; corners[i * 3 + 1] = q - b[i]; corners[i * 3 + 2] = q - c[i]; }
            const beside = read(close, wide[8]), aside = [9, 10].map((k) => read(close * 2, wide[k]));
            this.meet();
            for (const [list, rows] of [[place, 2], [back, 2], [dim, 1]]) this.undo(list, rows);
            this.place = Float32Array.from({ length: n * 2 }, (_, i) => place[(i & 1) * n + (i >> 1)] / unit);      // on the front photo
            this.front = Float32Array.from(this.place);                                                             // what it shows of that photo
            this.back = Float32Array.from({ length: n * 2 }, (_, i) => this.place[i] + back[(i & 1) * n + (i >> 1)] / unit);
            this.dim = Float32Array.from(dim, (v) => v / 255);                                                      // light on the inside
            this.hidden = new Uint8Array(n);
            for (let k = 0, i = 0; k < hidden; k++) {
                i += far[k]; this.hidden[i] = 1;
                this.front[i * 2] += shift[k] / unit; this.front[i * 2 + 1] += shift[hidden + k] / unit;
            }
            // Beside the line between body and sleeve, how far to stay clear of it on the front photo and on the back one,
            // so that neither piece shows an edge of the other once they part.
            [this.clearFront, this.clearBack] = aside.map((list) => {
                const clear = new Float32Array(n * 2);
                for (let k = 0, i = 0; k < close; k++) { i += beside[k]; clear[i * 2] = list[k] / unit; clear[i * 2 + 1] = list[close + k] / unit; }
                return clear;
            });
            this.refine();
        }

        /** Up to four of the latest neighbours before each thread, from which its place was guessed. */
        meet() {
            const { n, corners } = this, near = this.near = new Int32Array(n * 4), many = this.many = new Uint8Array(n);
            for (let k = 0; k < corners.length; k++) {
                const p = corners[k], q = corners[k % 3 === 2 ? k - 2 : k + 1], i = Math.max(p, q) , j = Math.min(p, q), m = many[i], at = i * 4;
                let s = 0;
                while (s < m && near[at + s] > j) s++;
                if (s > 3 || (s < m && near[at + s] === j)) continue;
                for (let r = Math.min(m, 3); r > s; r--) near[at + r] = near[at + r - 1];
                near[at + s] = j;
                if (m < 4) many[i]++;
            }
        }

        undo(list, rows) {
            const { n, near, many } = this;
            for (let r = 0, o = 0; r < rows; r++, o += n) for (let i = 0; i < n; i++) {
                const m = many[i];
                let sum = 0;
                for (let s = 0; s < m; s++) sum += list[o + near[i * 4 + s]];
                if (m) list[o + i] += Math.floor(sum / m + 0.5);
            }
            return list;
        }

        /** Splits every triangle in four and rounds the surface off. Front and back are separate sheets that share a seam. */
        refine() {
            const { n, corners, counts } = this, cut = counts[0] * 3, slots = [0, 1].map(() => new Int32Array(n).fill(-1)), threads = [];
            this.knots = Uint32Array.from(corners, (i, k) => {
                const s = slots[k < cut ? 0 : 1];
                if (s[i] < 0) { s[i] = threads.length; threads.push(i); }
                return s[i];
            });
            const m = threads.length, { knots } = this, ids = new Map(), ends = [], across = [], faces = new Uint32Array(knots.length * 4);
            this.threads = Uint32Array.from(threads);
            this.split = Math.max(...knots.subarray(0, cut)) + 1;                         // slots before this belong to the front
            const edge = (a, b, c) => {
                const key = a < b ? a * 65536 + b : b * 65536 + a;
                let id = ids.get(key);
                if (id === undefined) { ids.set(key, id = ends.length / 2); ends.push(a, b); across.push(c, -1); } else across[id * 2 + 1] = c;
                return m + id;
            };
            for (let k = 0, f = 0; k < knots.length; k += 3) {
                const a = knots[k], b = knots[k + 1], c = knots[k + 2], ab = edge(a, b, c), bc = edge(b, c, a), ca = edge(c, a, b);
                for (const v of [a, ab, ca, ab, b, bc, ca, bc, c, ab, bc, ca]) faces[f++] = v;
            }
            const around = Array.from({ length: m }, () => []), rim = Array.from({ length: m }, () => []);
            for (let e = 0; e < ends.length; e += 2) {
                const a = ends[e], b = ends[e + 1];
                around[a].push(b); around[b].push(a);
                if (across[e + 1] < 0) { rim[a].push(b); rim[b].push(a); }
            }
            const from = [0], list = [], share = [], add = (...pairs) => { for (const [i, w] of pairs) { list.push(i); share.push(w); } from.push(list.length); };
            for (let i = 0; i < m; i++) {
                if (rim[i].length === 2) add([i, 0.75], ...rim[i].map((j) => [j, 0.125]));
                else if (rim[i].length) add([i, 1]);
                else { const k = around[i].length, w = k === 3 ? 3 / 16 : 3 / (8 * k); add([i, 1 - k * w], ...around[i].map((j) => [j, w])); }
            }
            for (let e = 0; e < ends.length; e += 2) {
                if (across[e + 1] < 0) add([ends[e], 0.5], [ends[e + 1], 0.5]);
                else add([ends[e], 0.375], [ends[e + 1], 0.375], [across[e], 0.125], [across[e + 1], 0.125]);
            }
            Object.assign(this, { faces, points: from.length - 1, from: Uint32Array.from(from), list: Uint32Array.from(list), share: Float32Array.from(share) });
        }

        /** The parts the page needs, without those that only help with unpacking. */
        get plain() { return Object.fromEntries(Object.entries(this).filter(([k]) => k !== 'near' && k !== 'many')); }

        /** Carries values, eight at a time, from the threads of both sheets to every point that is drawn. */
        spread(v, out) {
            const { points, from, list, share } = this;
            for (let i = 0, o = 0, s = 0; i < points; i++, o += 8) {
                let a = 0, b = 0, c = 0, d = 0, e = 0, f = 0, g = 0, h = 0;
                for (const end = from[i + 1]; s < end; s++) {
                    const q = list[s] * 8, w = share[s];
                    a += v[q] * w; b += v[q + 1] * w; c += v[q + 2] * w; d += v[q + 3] * w;
                    e += v[q + 4] * w; f += v[q + 5] * w; g += v[q + 6] * w; h += v[q + 7] * w;
                }
                out[o] = a; out[o + 1] = b; out[o + 2] = c; out[o + 3] = d; out[o + 4] = e; out[o + 5] = f; out[o + 6] = g; out[o + 7] = h;
            }
            return out;
        }
    }

    /** One movement. */
    class Move {
        constructor(bytes, shape) {
            const view = new DataView(bytes.buffer, bytes.byteOffset), F = this.frames = view.getUint16(0, true), r = view.getUint16(2, true), { n } = shape;
            const floats = (at, count) => Float32Array.from({ length: count }, (_, i) => view.getFloat32(at + i * 4, true));
            this.step = view.getFloat32(4, true);
            this.seconds = (F - 1) / RATE;
            const most = floats(8, r);
            let at = 8 + r * 4;
            this.amounts = Float32Array.from({ length: r * F }, (_, i) => view.getInt16(at + i * 2, true) / 32767 * most[Math.floor(i / F)]);
            at += r * F * 2;
            this.rings = floats(at, F * 5);
            at += F * 20;
            const wide = bytes.subarray(at, at += r + 1), read = reader(bytes, Math.ceil(at / 4) * 4);
            this.parts = Array.from(wide, (w) => {
                const flat = shape.undo(read(n * 4, w), 4), part = new Int16Array(n * 4);
                for (let i = 0; i < n; i++) for (let k = 0; k < 4; k++) part[i * 4 + k] = flat[k * n + i];
                return part;
            });
        }

        /** The pose at a time, as x, y, z and light for every thread. */
        at(seconds, out) {
            const { parts, amounts, frames, step } = this, t = clamp(seconds * RATE, 0, frames - 1), i = Math.min(frames - 2, Math.floor(t)), f = t - i, size = out.length;
            const much = (k) => { const o = (k - 1) * frames + i; return (amounts[o] + (amounts[o + 1] - amounts[o]) * f) * step; };
            const mean = parts[0];
            for (let q = 0; q < size; q++) out[q] = mean[q] * step;
            for (let k = 1; k < parts.length; k += 4) {
                const a = parts[k], b = parts[k + 1] || mean, c = parts[k + 2] || mean, d = parts[k + 3] || mean;
                const ka = much(k), kb = b === mean ? 0 : much(k + 1), kc = c === mean ? 0 : much(k + 2), kd = d === mean ? 0 : much(k + 3);
                for (let q = 0; q < size; q++) out[q] += a[q] * ka + b[q] * kb + c[q] * kc + d[q] * kd;
            }
            return out;
        }

        /** How the O is pulled out of shape: its radius, how far it has moved, and how oval it is. */
        ring(seconds) {
            const t = clamp(seconds * RATE, 0, this.frames - 1), i = Math.min(this.frames - 2, Math.floor(t)), f = t - i;
            return [0, 1, 2, 3, 4].map((k) => this.rings[i * 5 + k] * (1 - f) + this.rings[i * 5 + 5 + k] * f);
        }
    }

    // ------------------------------------------------------------ the helper

    const shapes = new Map();
    /** Fetches and unpacks one file: the shape with the way out, or the way in. */
    const open = async (address, version, way) => {
        if (way === 'in' && !shapes.has(address)) await open(address, version, 'out');      // the second file is read with the help of the first
        const bytes = await unpack(`${address}${way === 'in' ? '-in' : ''}.bin?v=${version}`);
        if (way === 'in') return { move: { ...new Move(bytes, shapes.get(address)) } };
        const size = new DataView(bytes.buffer).getUint32(0, true), shape = new Shape(bytes.slice(4, 4 + size));
        shapes.set(address, shape);
        return { shape: shape.plain, move: { ...new Move(bytes.slice(4 + size), shape) } };
    };
    if (typeof document === 'undefined') {
        self.onmessage = async ({ data: [id, ...what] }) => {
            try {
                const made = await open(...what), lists = [made.shape, made.move].flatMap((o) => Object.values(o || {})).flat();
                self.postMessage([id, made], [...new Set(lists.filter(ArrayBuffer.isView).map((v) => v.buffer))]);
            } catch { self.postMessage([id, null]); }
        };
        return;
    }
    const asked = new Map(), source = document.currentScript?.src;
    let helper = null;
    try {
        helper = new Worker(source);
        // what the helper cannot get, the page tries once more itself
        helper.onmessage = ({ data: [id, made] }) => { const [done, , again] = asked.get(id); asked.delete(id); if (made) done(made); else again(); };
        helper.onerror = () => { helper = null; for (const [, , again] of asked.values()) again(); asked.clear(); };
    } catch { helper = null; }
    const ask = (...what) => (helper ? new Promise((done, fail) => {
        const id = asked.size ? Math.max(...asked.keys()) + 1 : 1;
        asked.set(id, [done, fail, () => open(...what).then(done, fail)]);
        helper.postMessage([id, ...what]);
    }) : open(...what));

    // ------------------------------------------------------------ a garment on its way

    class Flight {
        static async load(address, version) {
            const full = new URL(address, document.baseURI).href, alive = (kind, data) => Object.assign(Object.create(kind.prototype), data);
            const { shape, move } = await ask(full, version, 'out'), flight = new Flight(alive(Shape, shape));
            flight.out = alive(Move, move);
            flight.rest = flight.out.at(flight.out.seconds, new Float32Array(flight.shape.n * 4));
            let away = null;
            /** The way back in is fetched later than the way out. */
            flight.fetch = () => (away ||= ask(full, version, 'in').then(({ move: m }) => { flight.in = alive(Move, m); }).catch((error) => { away = null; throw error; }));
            return flight;
        }

        constructor(shape) {
            this.shape = shape;
            this.pose = new Float32Array(shape.n * 4);
            this.world = new Float32Array(shape.n * 4);       // in px on the screen, and light
            this.start = null;                                // where it was before it set off
            this.knots = new Float32Array(shape.threads.length * 8);
            this.points = new Float32Array(shape.points * 8);
        }

        /** Places a moment of a movement on this screen, where the garment may hang a little nearer to the O or further away.
            settled: 0 near the O, 1 once it hangs. left: how much of its earlier pose it still has.
            sway: how it turns, tips and drifts as it hangs, and much: how much of that it does already.
            whirl: how far it still has to turn round. */
        fly(move, seconds, { size, ring, at, depth, settled = 0, left = 0, sway = null, much = 0, whirl = 0 }) {
            const { shape, pose, world, start } = this, [hx, hy] = shape.hangs, far = Math.hypot(hx, hy), light = 1 / 0.03;
            const dx = (at.x - ring.x) / size - hx, dy = (at.y - ring.y) / size - hy;
            move.at(seconds, pose);
            if (much || whirl) {
                const { yaw, pitch, roll, x: ox, y: oy, z: oz, pivot } = sway || { yaw: 0, pitch: 0, roll: 0, x: 0, y: 0, z: depth, pivot: 0 }, k = sway ? much : 0;
                const [cy, sy, cp, sp, cr, sr] = [yaw * k + whirl, pitch * k, roll * k].flatMap((a) => [Math.cos(a), Math.sin(a)]), top = hy + pivot;
                const lift = depth + (oz - depth) * k + 0.4 * Math.abs(Math.sin(whirl));         // clear of the wall
                for (let q = 0; q < pose.length; q += 4) {
                    const x = pose[q] - hx, y = pose[q + 1] - top, z = pose[q + 2] - depth, x1 = x * cr - y * sr, y1 = x * sr + y * cr, z1 = z * cy - x1 * sy;
                    pose[q] = x1 * cy + z * sy + hx + ox * k;
                    pose[q + 1] = y1 * cp - z1 * sp + top + oy * k;
                    pose[q + 2] = y1 * sp + z1 * cp + lift;
                }
            }
            for (let q = 0; q < pose.length; q += 4) {
                let x = pose[q], y = pose[q + 1], z = pose[q + 2];
                let way = settled;
                if (way < 1) {
                    let k = (Math.sqrt(x * x + y * y) / far - 0.12) / 0.78;
                    k = k < 0 ? 0 : k > 1 ? 1 : k * k * (3 - 2 * k);
                    if (k > way) way = k;
                }
                x += dx * way; y += dy * way; z += LIP * (1 - way);
                if (left > 0) { x += start[q] * left; y += start[q + 1] * left; z += start[q + 2] * left; }
                world[q] = ring.x + x * size; world[q + 1] = ring.y + y * size; world[q + 2] = z * size; world[q + 3] = pose[q + 3] * light;
            }
        }

        /** Takes the pose of the hanging cloth. turned: we are looking at its back, so the photo of the back has to match. */
        copy(cloth, { size, at, depth }, turned = false) {
            const { shape: { n, place: before, back: behind }, rest, world } = this, place = turned ? behind : before, { x, y, z, nx, ny, cell, restX, restY } = cloth, x0 = restX[0], y0 = restY[0];
            for (let i = 0; i < n; i++) {
                const u = clamp((place[i * 2] - x0) / cell, 0, nx - 1.001), v = clamp((place[i * 2 + 1] - y0) / cell, 0, ny - 1.001), c = Math.floor(u), r = Math.floor(v), f = u - c, g = v - r;
                const a = r * nx + c, b = a + 1, d = a + nx, e = d + 1;
                const wa = (1 - f) * (1 - g), wb = f * (1 - g), wd = (1 - f) * g, we = f * g;
                const ux = (x[b] - x[a]) * (1 - g) + (x[e] - x[d]) * g, uy = (y[b] - y[a]) * (1 - g) + (y[e] - y[d]) * g, uz = (z[b] - z[a]) * (1 - g) + (z[e] - z[d]) * g;
                const vx = (x[d] - x[a]) * (1 - f) + (x[e] - x[b]) * f, vy = (y[d] - y[a]) * (1 - f) + (y[e] - y[b]) * f, vz = (z[d] - z[a]) * (1 - f) + (z[e] - z[b]) * f;
                const px = uy * vz - uz * vy, py = uz * vx - ux * vz, pz = ux * vy - uy * vx, out = (rest[i * 4 + 2] - depth) / (Math.sqrt(px * px + py * py + pz * pz) + 1e-9);
                world[i * 4] = at.x + (x[a] * wa + x[b] * wb + x[d] * wd + x[e] * we + px * out) * size;
                world[i * 4 + 1] = at.y + (y[a] * wa + y[b] * wb + y[d] * wd + y[e] * we + py * out) * size;
                world[i * 4 + 2] = (z[a] * wa + z[b] * wb + z[d] * wd + z[e] * we + pz * out) * size;
                world[i * 4 + 3] = 1;
            }
        }

        /** Remembers how far it is from the first moment of the way in, so that it can set off from wherever it is.
            cloth: the hanging cloth that it takes over from, if any. */
        leave(where, cloth, turned) {
            const { world } = this, now = Float32Array.from(world), start = this.start ||= new Float32Array(world.length);
            this.fly(this.in, 0, { ...where, settled: 1 });
            for (let q = 0; q < world.length; q++) start[q] = (now[q] - world[q]) / where.size;
            world.set(now);
            this.held = cloth && { turned, world: now, x: Float32Array.from(cloth.x), y: Float32Array.from(cloth.y), z: Float32Array.from(cloth.z) };
        }

        /** The threads of the hanging cloth, each with the nearest of this one: two in front of it and two behind. */
        match(cloth, turned = false) {
            const key = turned ? 'behind' : 'before';
            if (this[key]) return this[key];
            const { place: before, back: behind, hidden, corners, counts } = this.shape, place = turned ? behind : before, wide = 0.03, bin = (u, v) => Math.round(u / wide) * 1000 + Math.round(v / wide);
            const sheets = [[0, counts[0]], [counts[0], counts[0] + counts[1]]].map(([a, b]) => {
                const bins = new Map();
                for (const i of new Set(corners.subarray(a * 3, b * 3))) if (!hidden[i]) { const k = bin(place[i * 2], place[i * 2 + 1]); if (!bins.has(k)) bins.set(k, []); bins.get(k).push(i); }
                return bins;
            });
            const ids = new Int32Array(cloth.list.length * 4), share = new Float32Array(cloth.list.length * 4);
            cloth.list.forEach((j, k) => sheets.forEach((bins, half) => {
                const u = cloth.restX[j], v = cloth.restY[j], best = [];
                for (let reach = 1; best.length < 2 && reach < 8; reach++) {
                    best.length = 0;
                    for (let a = -reach; a <= reach; a++) for (let b = -reach; b <= reach; b++) for (const i of bins.get(bin(u + a * wide, v + b * wide)) || []) best.push([(place[i * 2] - u) ** 2 + (place[i * 2 + 1] - v) ** 2 + 1e-6, i]);
                }
                const two = best.sort((p, q) => p[0] - q[0]).slice(0, 2), sum = two.reduce((s, [d]) => s + 1 / d, 0);
                two.forEach(([d, i], s) => { ids[k * 4 + half * 2 + s] = i; share[k * 4 + half * 2 + s] = 0.5 / d / sum; });
            }));
            return (this[key] = { ids, share });
        }

        /** Takes the hanging cloth along, for as long as that is still drawn. */
        tow(cloth, { size }) {
            const { world, held } = this, { ids, share } = this.match(cloth, held.turned);
            cloth.list.forEach((j, k) => {
                let dx = 0, dy = 0, dz = 0;
                for (let s = k * 4; s < k * 4 + 4; s++) {
                    const q = ids[s] * 4, w = share[s];
                    dx += (world[q] - held.world[q]) * w; dy += (world[q + 1] - held.world[q + 1]) * w; dz += (world[q + 2] - held.world[q + 2]) * w;
                }
                cloth.x[j] = held.x[j] + dx / size; cloth.y[j] = held.y[j] + dy / size; cloth.z[j] = held.z[j] + dz / size;
            });
        }

        /** Every point that is drawn: where it is, how much light reaches it, and which way it faces. */
        fill() {
            const { shape, world, knots, points } = this, { threads, knots: corners } = shape;
            for (let s = 0; s < threads.length; s++) {
                const q = threads[s] * 4, o = s * 8;
                knots[o] = world[q]; knots[o + 1] = world[q + 1]; knots[o + 2] = world[q + 2]; knots[o + 3] = world[q + 3];
                knots[o + 4] = knots[o + 5] = knots[o + 6] = 0;
            }
            for (let k = 0; k < corners.length; k += 3) {
                const a = corners[k] * 8, b = corners[k + 1] * 8, c = corners[k + 2] * 8;
                const ux = knots[b] - knots[a], uy = knots[b + 1] - knots[a + 1], uz = knots[b + 2] - knots[a + 2], vx = knots[c] - knots[a], vy = knots[c + 1] - knots[a + 1], vz = knots[c + 2] - knots[a + 2];
                const nx = uy * vz - uz * vy, ny = uz * vx - ux * vz, nz = ux * vy - uy * vx;
                knots[a + 4] += nx; knots[a + 5] += ny; knots[a + 6] += nz;
                knots[b + 4] += nx; knots[b + 5] += ny; knots[b + 6] += nz;
                knots[c + 4] += nx; knots[c + 5] += ny; knots[c + 6] += nz;
            }
            for (let o = 4; o < knots.length; o += 8) {
                const l = 1 / (Math.sqrt(knots[o] * knots[o] + knots[o + 1] * knots[o + 1] + knots[o + 2] * knots[o + 2]) + 1e-9);
                knots[o] *= l; knots[o + 1] *= l; knots[o + 2] *= l;
            }
            return shape.spread(knots, points);
        }
    }

    window.Flight = Flight;
})();
