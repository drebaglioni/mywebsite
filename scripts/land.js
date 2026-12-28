// Real ground, drawn the way games drew it in 1995: big pixels, front to back, in about forty colours at a time.
// The maps are satellite pictures and measured heights, laid out along the route flown (assets/land/CREDITS.txt).
window.Land = (canvas) => {
    const FAR = 30000;
    // Heights run from low to high metres; near, cell, grow and side describe how the map is stretched along the route.
    // A route is two stops, with another for screens that are taller than wide: metres right and forward, height above the ground, and where to look, in degrees.
    const PLACES = [
        { name: 'artegna', low: 100.8, high: 1899, relief: 1.5, near: 600, cell: 15, grow: 0.0016, side: [500, 0.8], hours: ['morning'], route: [[0, 0, 1330, -3], [830, 4270, 1130, 4]], upright: [[0, 0, 1330, 0], [830, 4270, 1130, 9]] },
        { name: 'wales', low: 126.3, high: 859.2, relief: 2.3, near: 600, cell: 15, grow: 0.0018, side: [500, 0.8], hours: ['rain'], route: [[0, 0, 1500, 0], [300, 3000, 2050, -4]] },
        { name: 'princeton', low: -0.7, high: 137, relief: 2, near: 500, cell: 13, grow: 0.0018, side: [400, 0.8], hours: ['autumn'], route: [[0, 0, 850, 2], [-200, 2600, 760, -3]] },
        { name: 'bay', low: 0, high: 776.6, relief: 1.8, near: 600, cell: 22, grow: 0.0014, side: [1500, 0.62], hours: ['gold', 'sunset', 'dusk', 'night', 'dawn', 'day'], route: [[0, 0, 1700, -2], [-400, 8200, 340, -10.5]], upright: [[0, 0, 1700, -4], [-200, 5600, 420, -11.6]] }
    ];
    // The air at each hour: sky above and at the horizon, cloud and its shaded side, how much cloud, how far you can see, and the light on the land.
    const HOURS = {
        morning: { top: [92, 172, 236], low: [210, 230, 243], cloud: [255, 255, 255], shade: [206, 224, 240], cover: 0.53, haze: 24000, tint: [1, 1, 1], night: 0, sun: 9 },
        rain: { top: [142, 151, 160], low: [184, 193, 198], cloud: [212, 218, 221], shade: [146, 156, 164], cover: 0.41, haze: 12500, tint: [1, 1, 1], night: 0, sun: 9 },
        autumn: { top: [152, 184, 214], low: [253, 217, 162], cloud: [255, 242, 212], shade: [240, 210, 180], cover: 0.51, haze: 10500, tint: [1, 1, 1], night: 0, sun: 9 },
        gold: { top: [132, 178, 214], low: [255, 226, 160], cloud: [255, 246, 214], shade: [240, 206, 172], cover: 0.52, haze: 26000, tint: [1.05, 0.98, 0.84], night: 0, sun: 0.42 },
        sunset: { top: [230, 132, 112], low: [255, 206, 112], cloud: [255, 230, 176], shade: [222, 126, 116], cover: 0.5, haze: 24000, tint: [0.74, 0.55, 0.56], night: 0, sun: 0.03 },
        dusk: { top: [58, 50, 112], low: [240, 128, 100], cloud: [176, 92, 116], shade: [92, 60, 112], cover: 0.5, haze: 24000, tint: [0.34, 0.26, 0.4], night: 0.45, sun: -0.2 },
        night: { top: [8, 10, 32], low: [38, 44, 92], cloud: [40, 44, 82], shade: [20, 22, 54], cover: 0.56, haze: 30000, tint: [0.12, 0.13, 0.26], night: 1, sun: -1 },
        dawn: { top: [112, 146, 204], low: [252, 196, 184], cloud: [255, 218, 206], shade: [196, 168, 198], cover: 0.5, haze: 20000, tint: [0.66, 0.62, 0.74], night: 0, sun: 9 },
        day: { top: [84, 164, 232], low: [208, 231, 243], cloud: [255, 255, 255], shade: [206, 224, 240], cover: 0.52, haze: 28000, tint: [1.12, 1.1, 1.08], night: 0, sun: 9 }
    };
    // Forty colours for each hour.
    const PALETTES = {
        morning: '2b40263b522c3d524352525549643a4064535364575d764854833e62766879754b75798070885a75887b4d93cc8c885d889c6c889a8f5cacecaf99729fac806db9f39eb0a488bef3aac189bfb993b1c3c488d0f49cd0faacd0f4bed0f3cdd5bee5cdaac0e2fadee0b3cee0f0d2e6f3e7f2fcf6f5daffffff',
        rain: '41523c4e644648764364745a666e775a88538876647288637885838988646b9a6287889a859a746aac66889a9a939a84929ca4999aac8cac77a5ac8a9cacac8bbf79acacbea6be89b1be9facbebeaad093d1be9abbc2c8acdd81bfd09fd2d0b0bfe2a4d0d0dbd3e2aff4d0bed2dee0e6e2bde2e2e2e5f4c3',
        autumn: '5d422a6b59329f612583742995712e986f4f978938b3833f9ca22ab2953ed4863a829eb890ba20c29674caa05e88be9aceb04998b8d6e4a964bec73eacbebea7bed2bebec7e4be79d0bebbacd0d7bed0d0cfd0c7dfd0acf4d084f7ce98e7d0bee2d0d0f4d0acf0d2b4fdd9a2fae2acffe399fae2c1fff6d4',
        gold: '2e2e1c45402c54523269503c52642e7064438c6446f3422072766f897a537688758b8874a5806bb088627099b89c9b63979a78d08864af9a71af9b8886afd3b6ac81d4a87e9abebe96bed4acbebeadbed0c2bebbf1bd94bbd0c7dfc992ced1add0d0bfe4d0b4f4d0a9efe2aaffe5a0fce4b8fff6d6fffcd7',
        sunset: '2a1c12401c142d2e1a402e1d572e2340401f584026ba211278403167474264522f76523876643a8f594194585888644aac64409b76479e7265b26f60c6705fae8851e2766ac7886ade7e74c59a57e48670f4886df39a64f39a79dfb061f4ac64faac76f4b390ffbe72ffd073ffd99dffe6b0fff490fff4b1',
        dusk: '1b0a0c2e0a0f1c1c0a2d1c1b431c1c3f1c2f2e1c646612102f285f402e404c2e2d3c306c522e40642e1c642e36532e6652406d63403f5c3c7064407679403e6c40647840766452767652648e524285516c9e5269956448b05c74b8604fa8646da27654c16467cf7563b58863e77662e18864f48464ffd679',
        night: '00000000000a00001c0a000a030518000a0a000a1c0a0a0a0a0a1c0a0a2e0a0a401c0a1c0f102b1c0a2e0a1c1c0a1c2e1416360a1c401c1c1c1c1c2e4510101c1c401c1c521c2e52282c52262c5c262e642e2e526f88b2d0ac76dcac64e2be68e2be76e2be76f4be71f4d064f4d076ffd478ffd4bbffffff',
        dawn: '251c1e2f2e29483c33524052a5261c6440435252656a52406c52526a536488525b6364727664607864768864629a64765f7cb082767697788a9e7e7e708dcaa08876839ad09b9abec094929e9ad0be9abe9aacd0acacbeacacd0c4a8c6beacc8d2ac9ad1acbed0acd0d9becdeabebdfec4bef9d0c8ffded0',
        day: '2e1c1c2f372e522e524b4e496d564c58634f60656779636f8c6444547689777a667d777e52889af34c2c468cc86b8897a57e687d9a9e9b9098989c805aa8e976ace2c5978ebaa68b75bef2a9b1bb8abef2d0b7b697d0f4ecbaaae2c49cafd0f4b5e2f4cee0f0d0e4f4fad7cbd0f4fee7f4fffff4e2ffffff'
    };

    /* ---- Mixing colours out of a small palette, in a fixed pattern of dots ---- */
    const B4 = new Uint8Array(64), D8 = new Uint8Array(64), T8 = new Float32Array(64);
    for (let y = 0; y < 8; y++) for (let x = 0; x < 8; x++) {
        let v = 0;
        for (let k = 0; k < 3; k++) v += [0, 2, 3, 1][(x >> k & 1) | (y >> k & 1) << 1] * [16, 4, 1][k];
        const i = y << 3 | x;
        T8[i] = (v + 0.5) / 64;
        D8[i] = v >> 2;
        B4[i] = [0, 8, 2, 10, 12, 4, 14, 6, 3, 11, 1, 9, 15, 7, 13, 5][(y & 3) << 2 | x & 3];
    }
    const mixes = {};
    // For each of 4096 colours: the 16 palette entries that average out to it, darkest first.
    function mixesOf(hour) {
        if (mixes[hour]) return mixes[hour];
        const colours = (PALETTES[hour] || '').match(/.{6}/g);
        const table = new Uint32Array(4096 * 16);
        if (!colours) {
            for (let i = 0; i < 4096; i++) table.fill(0xff000000 | (i & 15) * 17 << 16 | (i >> 4 & 15) * 17 << 8 | (i >> 8) * 17, i * 16, i * 16 + 16);
            return mixes[hour] = table;
        }
        const all = colours.map((hex) => [0, 2, 4].map((at) => parseInt(hex.slice(at, at + 2), 16)));
        const n = all.length, R = all.map((c) => c[0]), G = all.map((c) => c[1]), B = all.map((c) => c[2]);
        const packed = all.map((c) => (0xff000000 | c[2] << 16 | c[1] << 8 | c[0]) >>> 0);
        const light = all.map((c) => c[0] * 0.3 + c[1] * 0.59 + c[2] * 0.11), order = light.map((_, i) => i).sort((a, b) => light[a] - light[b]);
        const rank = new Uint8Array(n);
        order.forEach((entry, i) => { rank[entry] = i; });
        const chosen = new Uint8Array(16), stray = new Float64Array(n);
        for (let i = 0; i < 4096; i++) {
            const r = (i >> 8) * 17, g = (i >> 4 & 15) * 17, b = (i & 15) * 17;
            let er = 0, eg = 0, eb = 0;
            for (let j = 0; j < n; j++) stray[j] = 0.2 * ((r - R[j]) ** 2 * 0.32 + (g - G[j]) ** 2 * 0.56 + (b - B[j]) ** 2 * 0.2);
            for (let k = 0; k < 16; k++) {
                const wr = r + er * 0.7, wg = g + eg * 0.7, wb = b + eb * 0.7;
                let best = 1e9, at = 0;
                for (let j = 0; j < n; j++) {
                    const x = wr - R[j], y = wg - G[j], z = wb - B[j], far = x * x * 0.32 + y * y * 0.56 + z * z * 0.2 + stray[j];
                    if (far < best) { best = far; at = j; }
                }
                chosen[k] = rank[at];
                er += r - R[at]; eg += g - G[at]; eb += b - B[at];
            }
            chosen.sort();
            for (let k = 0; k < 16; k++) table[i * 16 + k] = packed[order[chosen[k]]];
        }
        return mixes[hour] = table;
    }

    /* ---- Clouds: soft noise that repeats without a seam ---- */
    const N = 256, noise = new Float32Array(N * N);
    let seed = 11;
    const random = () => { seed = seed + 0x6D2B79F5 | 0; let t = Math.imul(seed ^ seed >>> 15, 1 | seed); t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t; return ((t ^ t >>> 14) >>> 0) / 4294967296; };
    for (let size = 8, strength = 1, total = 0; size <= 128; size *= 2, strength *= 0.52) {
        const grid = Float32Array.from({ length: size * size }, random);
        for (let y = 0; y < N; y++) for (let x = 0; x < N; x++) {
            const u = x / N * size, v = y / N * size, i = u | 0, j = v | 0, a = u - i, b = v - j, p = a * a * (3 - 2 * a), q = b * b * (3 - 2 * b);
            const k = (i + 1) % size, l = (j + 1) % size * size;
            noise[y * N + x] += strength * ((grid[j * size + i] * (1 - p) + grid[j * size + k] * p) * (1 - q) + (grid[l + i] * (1 - p) + grid[l + k] * p) * q);
        }
        total += strength;
        if (size === 128) for (let i = 0; i < N * N; i++) noise[i] /= total;
    }
    const stars = Array.from({ length: 170 }, () => [random(), Math.pow(random(), 1.2), random()]);
    const drops = Array.from({ length: 150 }, () => [random(), random(), random()]);
    const sparkle = Float32Array.from({ length: 4096 }, random);

    /* ---- Maps ---- */
    async function pixels(file) {
        const image = new Image();
        image.src = file;
        await image.decode();
        const sheet = document.createElement('canvas');
        sheet.width = image.naturalWidth;
        sheet.height = image.naturalHeight;
        const pen = sheet.getContext('2d', { willReadFrequently: true });
        pen.drawImage(image, 0, 0);
        return pen.getImageData(0, 0, sheet.width, sheet.height);
    }
    function load(place) {
        return place.loading ||= (async () => {
            const [colour, height] = await Promise.all([pixels(`assets/land/${place.name}.webp`), pixels(`assets/land/${place.name}-heights.webp`)]);
            const wide = colour.width, tall = colour.height, hw = height.width, hh = height.height, span = (place.high - place.low) * place.relief;
            const paint = new Uint32Array(colour.data.buffer), rise = new Float32Array(wide * tall), measured = new Float32Array(hw * hh);
            const bay = place.name === 'bay';
            const breathe = () => new Promise((done) => setTimeout(done));
            for (let i = 0; i < measured.length; i++) { const v = height.data[i * 4]; measured[i] = bay && v < 3 ? -20 : Math.max(0, (v - 4) / 251) ** 2 * span; }
            await breathe();
            for (let y = 0; y < tall; y++) for (let x = 0; x < wide; x++) {
                if (!x && y % 160 === 159) await breathe();
                const u = Math.min(hw - 1.001, Math.max(0, (x + 0.5) * hw / wide - 0.5)), v = Math.min(hh - 1.001, Math.max(0, (y + 0.5) * hh / tall - 0.5));
                const i = u | 0, j = v | 0, a = u - i, b = v - j, n = j * hw + i, at = y * wide + x;
                rise[at] = (measured[n] * (1 - a) + measured[n + 1] * a) * (1 - b) + (measured[n + hw] * (1 - a) + measured[n + hw + 1] * a) * b;
                if (!bay) continue;
                // The top byte says what a point is: 0 water, 1 a street lamp after dark, 255 anything else.
                if (rise[at] < 0) { paint[at] &= 0xffffff; rise[at] = 0; continue; }
                const c = paint[at], r = c & 255, g = c >> 8 & 255, bl = c >> 16 & 255;
                if (r + g + bl > 330 && g < r * 1.02 && sparkle[at * 7 & 4095] > 0.72) paint[at] = (c & 0xffffff | 1 << 24) >>> 0;
            }
            // Which line of the map lies at each distance, every 20 metres.
            const lines = new Float32Array(FAR * 1.6 / 20 + 2), spread = new Float32Array(lines.length);
            const straight = Math.ceil((6000 - place.near) / place.cell), turnAt = place.near + straight * place.cell;
            for (let i = 0; i < lines.length; i++) {
                const y = i * 20, v = y < turnAt ? (y - place.near) / place.cell : straight + Math.log(1 + (y - turnAt) * place.grow / (place.cell + (turnAt - 6000) * place.grow)) / Math.log(1 + place.grow);
                lines[i] = Math.min(tall - 1.01, Math.max(0, v));
                spread[i] = 1 / (place.side[0] + Math.max(y, place.near) * place.side[1]);
            }
            const ridge = new Float32Array(FAR * 1.6 / 250 + 2);
            for (let i = 0; i < ridge.length; i++) for (let y = lines[Math.min(lines.length - 1, i * 12.5 | 0)] | 0, end = Math.min(tall - 1, lines[Math.min(lines.length - 1, (i + 1) * 12.5 | 0)] + 1); y <= end; y++) for (let x = 0; x < wide; x += 3) ridge[i] = Math.max(ridge[i], rise[y * wide + x]);
            for (const hour of place.hours) { await breathe(); mixesOf(hour); }
            Object.assign(place, { wide, tall, paint, rise, lines, spread, ridge });
            place.ready = true;
        })();
    }

    /* ---- The picture ---- */
    const pen = canvas.getContext('2d', { alpha: false });
    let W = 0, H = 0, focal = 0, horizon = 0, frame, dots, tops, behind = {}, rowA, rowB, dyeA, dyeB, from, cloud, light;
    function size(wide, high, level, zoom) {
        W = wide; H = high; horizon = Math.round(H * level); focal = zoom;
        canvas.width = W; canvas.height = H;
        frame = pen.createImageData(W, H);
        dots = new Uint32Array(frame.data.buffer);
        tops = new Int32Array(W);
        behind = { bridge: new Int32Array(W), city: new Int32Array(W) };
        rowA = new Float32Array(W); rowB = new Float32Array(W); dyeA = new Uint32Array(W); dyeB = new Uint32Array(W); from = new Uint8Array(W);
        cloud = new Float32Array(((W >> 1) + 2) * ((H >> 1) + 2));
        light = new Float32Array(H * 3);
    }

    // One line across the ground at one distance: how high it is, and what colour.
    function read(place, x, y, dx, dy, line, heights, dyes) {
        const { wide, paint, rise, lines, spread } = place, half = wide / 2, right = wide - 1.01, last = lines.length - 2;
        for (let i = 0; i < W; i++, x += dx, y += dy) {
            let at = y * 0.05;
            if (at < 0) at = 0; else if (at > last) at = last;
            const n = at | 0, v = lines[n] + (lines[n + 1] - lines[n]) * (at - n);
            let u = (x * spread[n] + 1) * half;
            if (u < 0) u = 0; else if (u > right) u = right;
            const p = u | 0, q = v | 0, a = u - p, b = v - q, k = q * wide + p;
            heights[i] = (rise[k] * (1 - a) + rise[k + 1] * a) * (1 - b) + (rise[k + wide] * (1 - a) + rise[k + wide + 1] * a) * b;
            const d = (line & 7) << 3 | i & 7;
            dyes[i] = paint[k + (a > T8[d] ? 1 : 0) + (b > T8[d ^ 27] ? wide : 0)];
        }
    }
    const blend = (a, b, t) => a + (b - a) * t;
    const smooth = (t) => t <= 0 ? 0 : t >= 1 ? 1 : t * t * (3 - 2 * t);
    function stand(place, along, look) {
        const [a, b] = W < H && place.upright || place.route, yaw = (blend(a[3], b[3], along) + look) * Math.PI / 180;
        return { x: blend(a[0], b[0], along), y: blend(a[1], b[1], along), z: blend(a[2], b[2], along), sin: Math.sin(yaw), cos: Math.cos(yaw), yaw };
    }

    // view: { a, b: places, turn: how far a has become b, alongA, alongB, hours: [from, to, how far], look, drift, time }
    function draw(view) {
        const A = PLACES[view.a], B = view.turn > 0 ? PLACES[view.b] : A, turn = view.turn > 0 ? view.turn : 0;
        const landA = A.ready ? A : null, landB = B.ready ? B : null;
        const [one, two, share] = view.hours, m = HOURS[one], w = HOURS[two];
        const mixA = mixesOf(one), mixB = mixesOf(two), both = share > 0 && share < 1, only = share >= 1 ? mixB : mixA;
        const air = {};
        for (const key of ['top', 'low', 'cloud', 'shade', 'tint']) air[key] = m[key].map((v, i) => blend(v, w[key][i], share));
        for (const key of ['cover', 'haze', 'night']) air[key] = blend(m[key], w[key], share);
        const here = stand(A, view.alongA, view.look), there = turn ? stand(B, view.alongB, view.look) : here, up = blend(here.z, there.z, smooth(turn));
        const { night } = air, [tr, tg, tb] = air.tint, scale = 240 / 255, [hr, hg, hb] = air.low;
        const clear = view.clear ?? 1;

        // The sun stands over the Golden Gate, and only there.
        const sunUp = view.sun ?? 9, bay = B.name === 'bay' && landB ? there : null;
        const gate = bay ? Math.atan2(GATE[0] - bay.x, GATE[1] - bay.y) - bay.yaw : 0;
        const sunX = bay ? W / 2 + Math.tan(gate) * focal : -999, ball = Math.max(9, Math.round(focal * 0.052)), sunY = horizon - ball * 0.35 - sunUp * horizon;
        const warm = Math.min(1, Math.max(0, sunUp * 3)), shining = bay && sunUp < 1.2 && sunUp > -0.4 ? smooth(turn || 1) : 0;

        for (let y = 0; y < H; y++) {
            const k = Math.pow(Math.max(0, (horizon - y) / horizon), 0.72);
            light[y * 3] = blend(air.low[0], air.top[0], k); light[y * 3 + 1] = blend(air.low[1], air.top[1], k); light[y * 3 + 2] = blend(air.low[2], air.top[2], k);
        }

        /* Land, from the nearest line to the farthest */
        tops.fill(H);
        behind.bridge.fill(H); behind.city.fill(H);
        if (landA || landB) {
            const peak = Math.max(landA && turn < 1 ? (A.high - A.low) * A.relief : 0, landB ? (B.high - B.low) * B.relief : 0);
            const crest = (place, y) => place.ridge[Math.min(place.ridge.length - 1, Math.max(0, y / 250) | 0)];
            let z = 100, line = 0;
            while (z < 8000 && (up - Math.max(landA && turn < 1 ? crest(A, here.y + z) : 0, landB && turn ? crest(B, there.y + z) : 0)) * focal / z > H - horizon) z += 60;
            const first = Math.log(z), whole = Math.log(FAR) - first, flat = 1 / (focal * up);
            const bridgeAt = bay ? 21100 - bay.y : 0, cityAt = bay ? CITY - bay.y : 0;
            let bridged = !bay, citied = !bay;
            while (z < FAR) {
                const s = focal / z, near = 1 - (Math.log(z) - first) / whole;
                const w = turn ? Math.min(1, Math.max(0, (turn * 1.45 - near) / 0.45)) : 0;
                const side = z / focal, half = W / 2 * side;
                let heights = rowA, dyes = dyeA;
                if (w < 1) {
                    if (landA) read(A, here.x + here.sin * z - here.cos * half, here.y + here.cos * z + here.sin * half, here.cos * side, -here.sin * side, line, rowA, dyeA);
                    else { rowA.fill(0); dyeA.fill(0xff000000); }
                }
                if (w > 0) {
                    if (landB) read(B, there.x + there.sin * z - there.cos * half, there.y + there.cos * z + there.sin * half, there.cos * side, -there.sin * side, line, rowB, dyeB);
                    else { rowB.fill(0); dyeB.fill(0xff000000); }
                    if (w >= 1) { heights = rowB; dyes = dyeB; from.fill(1); }
                    else {
                        const e = smooth(w);
                        for (let x = 0; x < W; x++) {
                            rowA[x] += (rowB[x] - rowA[x]) * e;
                            if (T8[(line & 7) << 3 | x & 7] < w) { dyeA[x] = dyeB[x]; from[x] = 1; } else from[x] = 0;
                        }
                    }
                } else from.fill(0);
                if (!bridged && z >= bridgeAt) { behind.bridge.set(tops); bridged = true; }
                if (!citied && z >= cityAt) { behind.city.set(tops); citied = true; }
                const thick = 1 - Math.exp(-Math.pow(z / (air.haze * clear), 1.7)), keep = (1 - thick) * scale;
                const kr = keep * tr, kg = keep * tg, kb = keep * tb, fr = hr * thick * scale, fg = hg * thick * scale, fb = hb * thick * scale, lamp = night * (1 - thick * 0.5);
                const base = horizon + up * s;
                for (let x = 0; x < W; x++) {
                    let y = base - heights[x] * s | 0;
                    const bottom = tops[x];
                    if (y >= bottom) continue;
                    if (y < 0) y = 0;
                    tops[x] = y;
                    const c = dyes[x], kind = c >>> 24;
                    const table = turn ? from[x] ? mixB : mixA : only;
                    let r, g, b;
                    if (kind === 0) {
                        // Water shows the sky upside down, and the sun as a broken path.
                        const path = shining ? Math.abs(x - sunX) : 1e9;
                        for (let i = y * W + x; y < bottom; y++, i += W) {
                            const mirror = Math.max(0, 2 * horizon - y) * 3, d = (y & 7) << 3 | x & 7;
                            r = ((c & 255) * tr * 0.42 + light[mirror] * 0.5) * (1 - thick) + hr * thick;
                            g = ((c >> 8 & 255) * tg * 0.42 + light[mirror + 1] * 0.5) * (1 - thick) + hg * thick;
                            b = ((c >> 16 & 255) * tb * 0.42 + light[mirror + 2] * 0.5) * (1 - thick) + hb * thick;
                            if (path < ball * 0.8 + (y - horizon) * 0.3) {
                                const glint = sparkle[(y * 131 + (x >> 1) * 17 + (view.time * 7 | 0) * 53) & 4095] * (1 - path / (ball * 0.8 + (y - horizon) * 0.3));
                                if (glint > 0.42) { const e = shining * Math.min(1, 0.4 + sunUp + 0.6) * Math.max(0, 1 + sunUp * 4 < 0 ? 0 : 1); r += (255 - r) * e; g += (238 - g) * e; b += (176 - b) * e; }
                            }
                            const t = both && !turn ? T8[d] < share ? mixB : mixA : table;
                            dots[i] = t[((r * scale + D8[d] >> 4) << 8 | (g * scale + D8[d] >> 4) << 4 | b * scale + D8[d] >> 4) << 4 | B4[d]];
                        }
                        continue;
                    }
                    r = (c & 255) * kr + fr; g = (c >> 8 & 255) * kg + fg; b = (c >> 16 & 255) * kb + fb;
                    if (kind === 1 && lamp > 0.05) { r += (240 - r) * lamp; g += (196 - g) * lamp; b += (112 - b) * lamp; }
                    r = r > 239 ? 239 : r | 0; g = g > 239 ? 239 : g | 0; b = b > 239 ? 239 : b | 0;
                    for (let i = y * W + x; y < bottom; y++, i += W) {
                        const d = (y & 7) << 3 | x & 7, e = D8[d], t = both && !turn ? T8[d] < share ? mixB : mixA : table;
                        dots[i] = t[(r + e >> 4 << 8 | g + e >> 4 << 4 | b + e >> 4) << 4 | B4[d]];
                    }
                }
                z += Math.max(4, Math.min(z * z * flat, z * 0.006));
                // Stop once nothing farther off could still show.
                if ((++line & 15) === 0) {
                    const highest = horizon + (up - peak) * focal / z;
                    let open = highest >= H;
                    for (let x = 0; x < W && !open; x++) open = tops[x] > highest;
                    if (!open) break;
                }
            }
            if (!bridged) behind.bridge.set(tops);
            if (!citied) behind.city.set(tops);
        }

        /* Sky, wherever the land left room */
        const cw = (W >> 1) + 2, yaw = view.look * Math.PI / 180, cs = Math.cos(yaw), sn = Math.sin(yaw), gx = view.drift * 0.35, gy = view.drift;
        for (let j = 0; j * 2 < horizon + 2; j++) {
            const e = (horizon - j * 2) / horizon, far = 1 / Math.max(0.02, (horizon - j * 2) / focal) * 11, soft = Math.min(1, Math.max(0, e * 5 - 0.05));
            for (let i = 0; i < cw; i++) {
                const side = (i * 2 - W / 2) / focal * far;
                const u = side * cs + far * sn + gx + 4096, v = far * cs - side * sn + gy + 4096, p = u | 0, q = v | 0, a = u - p, b = v - q;
                const k = (q & 255) << 8, l = (q + 1 & 255) << 8, o = p & 255, t = p + 1 & 255;
                const n = (noise[k | o] * (1 - a) + noise[k | t] * a) * (1 - b) + (noise[l | o] * (1 - a) + noise[l | t] * a) * b;
                cloud[j * cw + i] = Math.min(1, Math.max(0, (n - air.cover) * 6.5)) * soft;
            }
        }
        const [cr, cg, cb] = air.cloud, [sr, sg, sb] = air.shade, glow = ball * 4.5, disc = smooth(shining * 2 - 1);
        for (let y = 0; y < H; y++) {
            const lr = light[y * 3], lg = light[y * 3 + 1], lb = light[y * 3 + 2], j = (y >> 1) * cw, half = (y & 1) * cw, inSun = shining && Math.abs(y - sunY) < glow, above = y < horizon;
            for (let x = 0, i = y * W; x < W; x++, i++) {
                if (y >= tops[x]) continue;
                let r = lr, g = lg, b = lb, n = 0;
                if (above) {
                    const k = j + (x >> 1);
                    n = (cloud[k] + cloud[k + (x & 1)] + cloud[k + half] + cloud[k + half + (x & 1)]) * 0.25;
                }
                if (n > 0) {
                    const k = n < 0.5 ? n * 2 : 1, l = n < 0.5 ? 0 : n * 2 - 1;
                    r += (sr + (cr - sr) * l - r) * k; g += (sg + (cg - sg) * l - g) * k; b += (sb + (cb - sb) * l - b) * k;
                }
                if (inSun) {
                    const dx = x - sunX, dy = y - sunY, far = Math.sqrt(dx * dx + dy * dy);
                    if (far < glow) { const e = Math.min(1, 1 - (far - ball) / (glow - ball)), f = e * e * 0.7 * shining; r += (255 - r) * f; g += (226 - g) * f; b += (140 - b) * f; }
                    if (far < ball) { r += (255 - r) * disc; g += (blend(232, 250, warm) - g) * disc; b += (blend(128, 222, warm) - b) * disc; }
                }
                const d = (y & 7) << 3 | x & 7, e = D8[d], t = both ? T8[d] < share ? mixB : mixA : only;
                dots[i] = t[(r * scale + e >> 4 << 8 | g * scale + e >> 4 << 4 | b * scale + e >> 4) << 4 | B4[d]];
            }
        }
        if (night > 0.3) for (const [a, b, c] of stars) {
            const x = a * W | 0, y = b * horizon | 0;
            if (c * 0.7 + 0.3 < night && y < tops[x] && (c > 0.4 || Math.sin(view.time * 2 + a * 90) > -0.6)) dots[y * W + x] = c > 0.8 ? 0xffffffff : c > 0.6 ? 0xffb8d0ff : 0xffb08870;
        }
        if (bay) landmarks(bay, up, air, view.time, smooth((air.haze * clear - 13000) / 7000));
        if (view.rain > 0) for (let n = 0; n < drops.length * view.rain; n++) {
            const [a, b, c] = drops[n], fall = (b + view.time * (1.5 + c)) % 1, y = fall * (H + 20) - 10 | 0, long = 4 + c * 6 | 0, x = ((a + fall * 0.05) % 1) * W | 0;
            for (let k = 0; k < long; k++) { const at = (y + k) * W + x - (k >> 2); if (y + k >= 0 && y + k < H && at >= 0) dots[at] = 0xffe6e0d8; }
        }
        pen.putImageData(frame, 0, 0);
        const middle = Math.round(horizon * 0.45) * 3;
        return { ink: light[middle] * 0.3 + light[middle + 1] * 0.59 + light[middle + 2] * 0.11, warm: light[middle] - light[middle + 2], top: air.top };
    }

    /* ---- The Golden Gate Bridge and the towers of San Francisco, where they really stand ---- */
    // Metres right and forward along the route over the bay, height and half width; the last mark is the pyramid.
    const towers = [[-5994, 15630, 326, 24], [-5284, 15960, 260, 26, 1], [-5597, 16146, 237, 34], [-6066, 15505, 245, 15], [-5950, 15544, 197, 17], [-5608, 15837, 212, 20], [-5459, 15406, 174, 26], [-5660, 15520, 170, 22]];
    for (let i = 0; i < 70; i++) {
        const a = random() * 6.28, d = Math.sqrt(random());
        towers.push([-5760 + Math.cos(a) * d * 760, 16050 + Math.sin(a) * d * 800, 46 + (1 - d) * 120 * random() + 34 * random(), 15 + random() * 17]);
    }
    towers.sort((a, b) => b[1] - a[1]);
    const SOUTH = [-1386, 21689], NORTH = [-124, 21433], GATE = [-755, 21561], CITY = 15300, SUTRO = [-8268, 21449];
    function landmarks(at, up, air, time, seen) {
        if (!seen) return;
        const relief = 1.8, day = 1 - air.night, [tr, tg, tb] = air.tint;
        const tone = (r, g, b) => (0xff000000 | Math.min(255, b) << 16 | Math.min(255, g) << 8 | Math.min(255, r)) >>> 0;
        const put = (x, y, z) => {
            const dx = x - at.x, dy = y - at.y, far = dx * at.sin + dy * at.cos, side = dx * at.cos - dy * at.sin;
            return far < 400 ? null : [W / 2 + side / far * focal, horizon + (up - z * relief) / far * focal, far];
        };
        const dot = (x, y, c, front) => { x |= 0; y |= 0; if (x >= 0 && x < W && y >= 0 && y < H && y < front[x]) dots[y * W + x] = c; };
        const line = (a, b, c, front) => {
            if (!a || !b) return;
            const n = Math.max(1, Math.ceil(Math.max(Math.abs(a[0] - b[0]), Math.abs(a[1] - b[1]))));
            for (let i = 0; i <= n; i++) dot(blend(a[0], b[0], i / n), blend(a[1], b[1], i / n), c, front);
        };
        // The mast on the hill behind the city
        const [lr, lg, lb] = air.low, mast = tone(blend(lr, 120 * tr + lr * 0.3, seen), blend(lg, 90 * tg + lg * 0.3, seen), blend(lb, 92 * tb + lb * 0.3, seen));
        const hill = put(SUTRO[0], SUTRO[1], 0), prongs = hill && 34 * focal / hill[2] > 1.6 ? [-1, 0, 1] : [0];
        for (const side of prongs) line(put(SUTRO[0] + side * 34, SUTRO[1], 254), put(SUTRO[0] + side * 17, SUTRO[1], 552), mast, behind.bridge);
        for (const [x, y, tall, wide, point] of towers) {
            const top = put(x, y, tall), foot = put(x, y, 0);
            if (!top || !foot) continue;
            const half = Math.max(0.5, wide * focal / top[2]), thick = 1 - Math.exp(-Math.pow(top[2] / air.haze, 1.7)), keep = (1 - thick) * (0.8 + ((x * 13 + y * 7 | 0) & 15) / 40);
            const c = tone(168 * tr * keep + air.low[0] * thick, 158 * tg * keep + air.low[1] * thick, 166 * tb * keep + air.low[2] * thick), dim = tone(118 * tr * keep + air.low[0] * thick, 108 * tg * keep + air.low[1] * thick, 122 * tb * keep + air.low[2] * thick), lit = tone(255, 210, 122);
            const left = Math.round(top[0] - half), right = Math.max(left, Math.round(top[0] + half) - 1);
            for (let py = Math.round(top[1]); py <= foot[1]; py++) {
                const w = point ? half * Math.min(1, (py - top[1]) / (foot[1] - top[1]) * 1.1) : 0;
                for (let px = left; px <= right; px++) {
                    if (point && Math.abs(px + 0.5 - top[0]) > Math.max(0.5, w)) continue;
                    dot(px, py, day < 0.7 && sparkle[((px - left) * 37 + py * 101 + (x | 0)) & 4095] > 0.45 + day * 0.7 ? lit : px > (left + right) / 2 ? dim : c, behind.city);
                }
            }
        }
        const red = tone(blend(lr, 216 * Math.min(1.1, tr * 1.15) + 150 * air.night, seen), blend(lg, 72 * tg + 58 * air.night, seen), blend(lb, 46 * tb + 34 * air.night, seen));
        const along = (t, z) => put(blend(SOUTH[0], NORTH[0], t), blend(SOUTH[1], NORTH[1], t), z);
        const DECK = 72, TOP = 227, END = 0.28;
        const cable = (t) => t < 0 ? DECK + (TOP - DECK) * (t + END) / END : t > 1 ? DECK + (TOP - DECK) * (1 + END - t) / END : 82 + (TOP - 82) * (2 * t - 1) ** 2;
        line(along(-0.6, DECK - 10), along(1 + END, DECK), red, behind.bridge);
        const a = along(0, 0), b = along(1, 0), wide = a && b ? Math.abs(b[0] - a[0]) : 0, steps = Math.max(12, Math.min(200, wide * 1.6 | 0)), gap = wide > 90 ? Math.max(3, Math.round(steps / wide * 4)) : 0;
        for (let i = 0; i < steps; i++) {
            const from = -END + (1 + 2 * END) * i / steps, to = -END + (1 + 2 * END) * (i + 1) / steps;
            line(along(from, cable(from)), along(to, cable(to)), red, behind.bridge);
            if (gap && i % gap === 0) line(along(from, cable(from)), along(from, DECK), red, behind.bridge);
        }
        for (const t of [0, 1]) {
            const top = along(t, TOP), foot = along(t, 0);
            if (!top) continue;
            const w = Math.max(1, Math.round(15 * focal / top[2]));
            for (let k = 0; k < w; k++) line([top[0] - w / 2 + k + 0.5, top[1]], [foot[0] - w / 2 + k + 0.5, foot[1]], red, behind.bridge);
            if (air.night > 0.4 && Math.sin(time * 3) > 0) dot(top[0], top[1] - 1, 0xff3030ff, behind.bridge);
        }
    }

    return { PLACES, HOURS, PALETTES, load: (i) => load(PLACES[i]), size, draw, mixesOf, tops: () => tops };
};
