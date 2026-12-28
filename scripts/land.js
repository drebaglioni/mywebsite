// Four real places, drawn the way games drew them in 1995: big pixels and about forty colours at a time.
// Two are flown over, from satellite pictures and measured heights. Two are walked up to, from photographs taken apart into layers (assets/land/CREDITS.txt).
window.Land = (canvas) => {
    const FAR = 30000;
    const PLACES = [
        // Flights. Heights run from low to high metres; near, cell, grow and side describe how the map is stretched along the route.
        // A route is two stops, with another for screens that are taller than wide: metres right and forward, height above the ground, and where to look, in degrees.
        { name: 'artegna', low: 100.8, high: 1899, relief: 1.5, near: 600, cell: 15, grow: 0.0016, side: [500, 0.8], hours: ['morning'], route: [[0, 0, 1330, -3], [830, 4270, 1130, 4]], upright: [[0, 0, 1330, 0], [830, 4270, 1130, 9]] },
        // Walks. eye is the photograph's horizon, middle the point walked towards, top the highest thing in it, floor how far away the ground is
        // (depth times rows below the horizon), walk how far one goes. Each layer: where it belongs in the photograph, its size, its first row in the file,
        // how far away it is (or, for what stands on the lawn, found from its foot), and where it meets the ground.
        { name: 'wales', eye: 330, middle: 320, top: 43, floor: 22.4, walk: 0.075, hours: ['rain'], wide: { edge: 640 }, tall: { centre: 455, least: 300 },
            layers: [
                { at: [-560, 192], size: [760, 140], row: 0, depth: [[0, 2.2]], foot: [[0, 332]] },
                { at: [189, 43], size: [555, 286], row: 140, depth: [[190, 1.45], [265, 1.33], [300, 1.24], [362, 1.16], [464, 1.02], [466, 0.98], [530, 0.92], [590, 0.97], [640, 1], [750, 1.05]], foot: [[0, 328]] },
                { at: [-228, 294], size: [978, 124], row: 426, foot: [[-300, 332.5], [-230, 333], [0, 350], [20, 353], [60, 357], [112, 362], [147, 366], [200, 375], [260, 382], [320, 388], [400, 393.5], [520, 402], [640, 410], [750, 418]] }
            ], ground: { at: [-560, 330], size: [1310, 260], row: 550 } },
        { name: 'princeton', eye: 309, middle: 409, top: 4, floor: 22, walk: 0.13, hours: ['autumn'], wide: { share: 0.7, at: 396 }, tall: { centre: 396, least: 250 },
            layers: [
                { at: [-560, 113], size: [1560, 220], row: 0, depth: [[0, 1.5]], foot: [[0, 333]] },
                { at: [88, 4], size: [630, 330], row: 220, depth: [[0, 1]], foot: [[0, 332]] },
                { at: [-62, 95], size: [910, 258], row: 550, foot: [[0, 352]] }
            ], ground: { at: [-560, 309], size: [1560, 260], row: 808 } },
        { name: 'bay', low: 0, high: 698.7, relief: 1.8, near: 600, cell: 22, grow: 0.0014, side: [1500, 0.62], hours: ['gold', 'sunset', 'dusk', 'night', 'dawn', 'day'], route: [[0, 0, 1700, -4], [888, 8162, 340, -6]], upright: [[0, 0, 1700, 5], [678, 5562, 420, -2.6]] }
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
        rain: '0000000b0a051d1c0a282626282f112c2b3d332e1f1440402c40553f4042484631544c4c5056696a5e4663732b6a6a6a75883383795f898086829a36998871a0a254a89a75ab9a899bacacaeac86a9a9bbbdac94bdbe78acbebecdbe9fbebecabed0d0d0d0d0dfd0a9d0d0e2ded0bed0e2e2e2e2e3ece3cb',
        autumn: '2e1c0f3530345e2d113a3d2e4548214f4d41794c21665141636f227764527b7425ad5b2c9b6d31797c68818926937965a58c3ec58043af9276989c96e78444e5a053b6b2a0cdb55b9abed9e4ac80b5bdcaacbee2abd0d7bed0d0d0cfbdfec868d0d0d0e5d0bdb5e6d2e2d0d0f3e2beffea87ffe2bdfff8d9',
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
    const along = (stops, x) => {
        if (x <= stops[0][0]) return stops[0][1];
        for (let i = 1; i < stops.length; i++) if (x <= stops[i][0]) return stops[i - 1][1] + (stops[i][1] - stops[i - 1][1]) * (x - stops[i - 1][0]) / (stops[i][0] - stops[i - 1][0]);
        return stops[stops.length - 1][1];
    };
    const breathe = () => new Promise((done) => setTimeout(done));
    async function unpack(place) {
        const sheet = await pixels(`assets/land/${place.name}.webp`), wide = sheet.width, tall = sheet.height, full = new Uint32Array(sheet.data.buffer);
        // Colours are kept already thinned by how solid they are, so that edges can be mixed without a dark rim.
        for (let i = 0; i < full.length; i++) {
            if (i % 200000 === 0) await breathe();
            const c = full[i], a = c >>> 24;
            if (a < 255) full[i] = (a << 24 | (c >> 16 & 255) * a / 255 << 16 | (c >> 8 & 255) * a / 255 << 8 | (c & 255) * a / 255) >>> 0;
        }
        // A half-size copy for small screens.
        const hw = wide >> 1, hh = tall >> 1, half = new Uint32Array(hw * hh);
        for (let y = 0; y < hh; y++) for (let x = 0, i = y * hw, j = y * 2 * wide; x < hw; x++, i++, j += 2) {
            const a = full[j], b = full[j + 1], c = full[j + wide], d = full[j + wide + 1];
            const one = (a & 0xff00ff) + (b & 0xff00ff) + (c & 0xff00ff) + (d & 0xff00ff), two = (a >>> 8 & 0xff00ff) + (b >>> 8 & 0xff00ff) + (c >>> 8 & 0xff00ff) + (d >>> 8 & 0xff00ff);
            half[i] = ((two >>> 2 & 0xff00ff) << 8 | one >>> 2 & 0xff00ff) >>> 0;
        }
        for (const layer of place.layers) {
            const n = layer.size[0];
            layer.feet = Float32Array.from({ length: n }, (_, i) => along(layer.foot, layer.at[0] + i));
            layer.far = Float32Array.from({ length: n }, (_, i) => layer.depth ? along(layer.depth, layer.at[0] + i) : place.floor / (layer.feet[i] - place.eye));
        }
        await breathe();
        mixesOf(place.hours[0]);
        Object.assign(place, { sheets: [{ wide, all: full }, { wide: hw, all: half }], ready: true });
    }
    function load(place) {
        return place.loading ||= place.layers ? unpack(place) : (async () => {
            const [colour, height] = await Promise.all([pixels(`assets/land/${place.name}.webp`), pixels(`assets/land/${place.name}-heights.webp`)]);
            const wide = colour.width, tall = colour.height, hw = height.width, hh = height.height, span = (place.high - place.low) * place.relief;
            const paint = new Uint32Array(colour.data.buffer), rise = new Float32Array(wide * tall), measured = new Float32Array(hw * hh);
            const bay = place.name === 'bay';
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
    const blend = (a, b, t) => a + (b - a) * t;
    const clamp = (v, low = 0, high = 1) => Math.min(high, Math.max(low, v));
    const smooth = (t) => t <= 0 ? 0 : t >= 1 ? 1 : t * t * (3 - 2 * t);
    let W = 0, H = 0, focal = 0, horizon = 0, frame, screen, pages = [], dots, solid, tops, behind = {}, heights, dyes, cloud, light, column, shift, grow, first, last;
    // level: where the horizon lies over open land. words: the lowest line of text by the time each place is left.
    function size(wide, high, level, zoom, words = []) {
        W = wide; H = high; focal = zoom;
        canvas.width = W; canvas.height = H;
        frame = pen.createImageData(W, H);
        screen = new Uint32Array(frame.data.buffer);
        pages = [0, 1].map(() => ({ dots: new Uint32Array(W * H), solid: new Uint8Array(W * H) }));
        tops = new Int32Array(W);
        behind = { bridge: new Int32Array(W), city: new Int32Array(W) };
        heights = new Float32Array(W); dyes = new Uint32Array(W);
        column = new Int32Array(W); shift = new Int32Array(W); grow = new Float32Array(W); first = new Float32Array(W); last = new Int32Array(W);
        cloud = new Float32Array(((W >> 1) + 2) * ((H >> 1) + 2));
        light = new Float32Array(H * 3);
        PLACES.forEach((place, i) => {
            place.level = level;
            if (!place.layers) return;
            // A building stands beside the words on a wide screen and below them on a tall one, as big as that allows.
            const tall = W < H * 1.1, end = 1 / (1 - place.walk);
            place.level = tall ? 0.77 : 0.78;
            const line = Math.round(H * place.level), room = line - (tall ? (words[i] || 0) + 10 : 34);
            const most = Math.min(room / (place.eye - place.top), tall ? W / place.tall.least : 9);
            place.scale = most / end;
            place.centre = tall ? W / 2 - (place.tall.centre - place.middle) * most : place.wide.edge ? W - (place.wide.edge - place.middle) * place.scale : W * place.wide.share - (place.wide.at - place.middle) * most;
        });
    }

    // One line across the land at one distance: how high it is, and what colour.
    function read(place, x, y, dx, dy, line) {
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
    function stand(place, along, look) {
        const [a, b] = W < H && place.upright || place.route, yaw = (blend(a[3], b[3], along) + look) * Math.PI / 180;
        return { x: blend(a[0], b[0], along), y: blend(a[1], b[1], along), z: blend(a[2], b[2], along), sin: Math.sin(yaw), cos: Math.cos(yaw), yaw };
    }

    // Open land, from the nearest line to the farthest.
    function fly(place, here, air, clear, sun, time) {
        const { night } = air, [tr, tg, tb] = air.tint, scale = 240 / 255, [hr, hg, hb] = air.low, { mixA, mixB, share } = air, both = share > 0 && share < 1, only = share >= 1 ? mixB : mixA;
        const bay = place.name === 'bay', up = here.z, peak = (place.high - place.low) * place.relief;
        const crest = (y) => place.ridge[Math.min(place.ridge.length - 1, Math.max(0, y / 250) | 0)];
        behind.bridge.fill(H); behind.city.fill(H);
        let z = 100, line = 0;
        while (z < 8000 && (up - crest(here.y + z)) * focal / z > H - horizon) z += 60;
        const flat = 1 / (focal * up), ahead = ([x, y]) => (x - here.x) * here.sin + (y - here.y) * here.cos, bridgeAt = bay ? ahead(GATE) - 460 : 0, cityAt = bay ? ahead(CITY) - 750 : 0;
        let bridged = !bay, citied = !bay;
        while (z < FAR) {
            const s = focal / z, side = z / focal, half = W / 2 * side;
            read(place, here.x + here.sin * z - here.cos * half, here.y + here.cos * z + here.sin * half, here.cos * side, -here.sin * side, line);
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
                let r, g, b;
                if (kind === 0) {
                    // Water shows the sky upside down, and the sun as a broken path.
                    const path = sun.shining ? Math.abs(x - sun.x) : 1e9;
                    for (let i = y * W + x; y < bottom; y++, i += W) {
                        const mirror = Math.max(0, 2 * horizon - y) * 3, d = (y & 7) << 3 | x & 7, reach = sun.ball * 0.8 + (y - horizon) * 0.3;
                        r = ((c & 255) * tr * 0.42 + light[mirror] * 0.5) * (1 - thick) + hr * thick;
                        g = ((c >> 8 & 255) * tg * 0.42 + light[mirror + 1] * 0.5) * (1 - thick) + hg * thick;
                        b = ((c >> 16 & 255) * tb * 0.42 + light[mirror + 2] * 0.5) * (1 - thick) + hb * thick;
                        if (path < reach) {
                            const glint = sparkle[(y * 131 + (x >> 1) * 17 + (time * 7 | 0) * 53) & 4095] * (1 - path / reach);
                            if (glint > 0.42) { const e = sun.shining * Math.min(1, 1 + sun.up) * (1 + sun.up * 4 < 0 ? 0 : 1); r += (255 - r) * e; g += (238 - g) * e; b += (176 - b) * e; }
                        }
                        const t = both && T8[d] < share ? mixB : only;
                        dots[i] = t[((r * scale + D8[d] >> 4) << 8 | (g * scale + D8[d] >> 4) << 4 | b * scale + D8[d] >> 4) << 4 | B4[d]];
                    }
                    continue;
                }
                r = (c & 255) * kr + fr; g = (c >> 8 & 255) * kg + fg; b = (c >> 16 & 255) * kb + fb;
                if (kind === 1 && lamp > 0.05) { r += (240 - r) * lamp; g += (196 - g) * lamp; b += (112 - b) * lamp; }
                r = r > 239 ? 239 : r | 0; g = g > 239 ? 239 : g | 0; b = b > 239 ? 239 : b | 0;
                for (let i = y * W + x; y < bottom; y++, i += W) {
                    const d = (y & 7) << 3 | x & 7, e = D8[d], t = both && T8[d] < share ? mixB : only;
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

    // A building and what stands around it. Each layer slides and grows by how far away it is. sunk: how much of it has gone down behind its lawn.
    function walk(place, share, look, sunk, table) {
        const s = place.scale, gone = place.walk * share, step = (share - 0.5) * 12 + look * 2.2, centre = place.centre + s * step;
        const small = s < 0.6 ? 1 : 0, { wide, all } = place.sheets[small], unit = small ? 0.5 : 1;
        {
            const { at, size, row } = place.ground, right = size[0] * unit - 1.01, deepest = size[1] - 1.01;
            for (let y = horizon; y < H; y++) {
                const d = place.floor * s / (y + 0.5 - horizon), e = d + gone, down = Math.min(deepest, Math.max(0, place.floor / e - 0.5));
                const v = (row + down + 0.5) * unit - 0.5, q = v | 0, fy = (v - q) * 256 | 0, over = q * wide, dx = d / (s * e) * unit;
                let u = (place.middle + ((0.5 - centre) * d / s + step) / e - at[0]) * unit - 0.5;
                for (let x = 0, i = y * W; x < W; x++, i++, u += dx) {
                    const c = u < 0 ? 0 : u > right ? right : u, p = c | 0, fx = (c - p) * 256 | 0, k = over + p;
                    const c0 = all[k], c1 = all[k + 1], c2 = all[k + wide], c3 = all[k + wide + 1], gx = 256 - fx, gy = 256 - fy;
                    const m = ((c0 & 0xff00ff) * gx + (c1 & 0xff00ff) * fx >>> 8) & 0xff00ff, n = ((c2 & 0xff00ff) * gx + (c3 & 0xff00ff) * fx >>> 8) & 0xff00ff;
                    const rb = (m * gy + n * fy >>> 8) & 0xff00ff, g = ((c0 >>> 8 & 255) * gx + (c1 >>> 8 & 255) * fx) * gy + ((c2 >>> 8 & 255) * gx + (c3 >>> 8 & 255) * fx) * fy >>> 16;
                    const a = (y & 7) << 3 | x & 7, o = D8[a];
                    dots[i] = table[((rb & 255) * 0.94 + o >> 4 << 8 | g * 0.94 + o >> 4 << 4 | (rb >>> 16) * 0.94 + o >> 4) << 4 | B4[a]];
                }
            }
        }
        if (sunk >= 1) return;
        for (const { at, size, row, far, feet } of place.layers) {
            const n = size[0], left = at[0] + 0.5 - place.middle, high = size[1] - 1.01;
            let before = NaN, x0 = W, x1 = 0, y0 = H, y1 = 0;
            for (let i = 0; i < n; i++) {
                const z = far[i] - gone;
                if (z < 0.05) { before = NaN; continue; }
                const now = centre + s * ((left + i) * far[i] - step) / z;
                if (now > before && now > 0 && before < W) for (let x = Math.max(0, Math.ceil(before - 0.5)), end = Math.min(W - 1, Math.ceil(now - 0.5) - 1); x <= end; x++) {
                    const u = (i - 1 + (x + 0.5 - before) / (now - before) + 0.5) * unit - 0.5, k = z / (s * far[i]);
                    column[x] = Math.max(0, u | 0); shift[x] = Math.max(0, (u - column[x]) * 256 | 0); grow[x] = k;
                    const top = place.eye + (0.5 - horizon) * k - 0.5 - at[1] - sunk * (feet[i] - at[1]);
                    first[x] = top;
                    last[x] = Math.min(H, Math.ceil(horizon + (feet[i] - place.eye) / k), Math.ceil((high - top) / k));
                    const from = Math.max(0, Math.ceil(-top / k));
                    if (from < y0) y0 = from;
                    if (last[x] > y1) y1 = last[x];
                    if (x < x0) x0 = x;
                    if (x > x1) x1 = x;
                }
                before = now;
            }
            for (let y = y0; y < y1; y++) for (let x = x0, i = y * W + x0; x <= x1; x++, i++) {
                const down = first[x] + y * grow[x];
                if (y >= last[x] || down < 0) continue;
                const v = Math.max(0, (row + down + 0.5) * unit - 0.5), q = v | 0, k = q * wide + column[x], c0 = all[k], c1 = all[k + 1], c2 = all[k + wide], c3 = all[k + wide + 1];
                if (!(c0 | c1 | c2 | c3)) continue;
                const fx = shift[x], fy = (v - q) * 256 | 0, gx = 256 - fx, gy = 256 - fy, d = (y & 7) << 3 | x & 7;
                const m2 = ((c0 >>> 8 & 0xff00ff) * gx + (c1 >>> 8 & 0xff00ff) * fx >>> 8) & 0xff00ff, n2 = ((c2 >>> 8 & 0xff00ff) * gx + (c3 >>> 8 & 0xff00ff) * fx >>> 8) & 0xff00ff;
                const ga = (m2 * gy + n2 * fy >>> 8) & 0xff00ff, a = ga >>> 16;
                if (a < 24 || a < T8[d] * 236) continue;
                const m = ((c0 & 0xff00ff) * gx + (c1 & 0xff00ff) * fx >>> 8) & 0xff00ff, w = ((c2 & 0xff00ff) * gx + (c3 & 0xff00ff) * fx >>> 8) & 0xff00ff;
                const rb = (m * gy + w * fy >>> 8) & 0xff00ff, full = a > 250 ? 0.94 : 239.7 / a, o = D8[d];
                const r = (rb & 255) * full, g = (ga & 255) * full, b = (rb >>> 16) * full;
                dots[i] = table[((r > 239 ? 239 : r) + o >> 4 << 8 | (g > 239 ? 239 : g) + o >> 4 << 4 | (b > 239 ? 239 : b) + o >> 4) << 4 | B4[d]];
                solid[i] = 1;
            }
        }
    }

    // Sky, wherever the land left room.
    function sky(air, look, drift, sun) {
        const scale = 240 / 255, { mixA, mixB, share } = air, both = share > 0 && share < 1, only = share >= 1 ? mixB : mixA;
        const cw = (W >> 1) + 2, yaw = look * Math.PI / 180, cs = Math.cos(yaw), sn = Math.sin(yaw), gx = drift * 0.35, gy = drift;
        for (let j = 0; j * 2 < horizon + 2; j++) {
            const e = (horizon - j * 2) / horizon, far = 1 / Math.max(0.02, (horizon - j * 2) / focal) * 11, soft = clamp(e * 5 - 0.05);
            for (let i = 0; i < cw; i++) {
                const side = (i * 2 - W / 2) / focal * far;
                const u = side * cs + far * sn + gx + 4096, v = far * cs - side * sn + gy + 4096, p = u | 0, q = v | 0, a = u - p, b = v - q;
                const k = (q & 255) << 8, l = (q + 1 & 255) << 8, o = p & 255, t = p + 1 & 255;
                const n = (noise[k | o] * (1 - a) + noise[k | t] * a) * (1 - b) + (noise[l | o] * (1 - a) + noise[l | t] * a) * b;
                cloud[j * cw + i] = Math.min(1, Math.max(0, (n - air.cover) * 6.5)) * soft;
            }
        }
        const [cr, cg, cb] = air.cloud, [sr, sg, sb] = air.shade, { ball, shining, warm } = sun, glow = ball * 4.5, disc = smooth(shining * 2 - 1);
        for (let y = 0; y < H; y++) {
            const lr = light[y * 3], lg = light[y * 3 + 1], lb = light[y * 3 + 2], j = (y >> 1) * cw, half = (y & 1) * cw, inSun = shining && Math.abs(y - sun.y) < glow, above = y < horizon;
            for (let x = 0, i = y * W; x < W; x++, i++) {
                if (y >= tops[x] || solid[i]) continue;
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
                    const dx = x - sun.x, dy = y - sun.y, far = Math.sqrt(dx * dx + dy * dy);
                    if (far < glow) { const e = Math.min(1, 1 - (far - ball) / (glow - ball)), f = e * e * 0.7 * shining; r += (255 - r) * f; g += (226 - g) * f; b += (140 - b) * f; }
                    if (far < ball) { r += (255 - r) * disc; g += (blend(232, 250, warm) - g) * disc; b += (blend(128, 222, warm) - b) * disc; }
                }
                const d = (y & 7) << 3 | x & 7, e = D8[d], t = both && T8[d] < share ? mixB : only;
                dots[i] = t[(r * scale + e >> 4 << 8 | g * scale + e >> 4 << 4 | b * scale + e >> 4) << 4 | B4[d]];
            }
        }
    }

    // One place, whole.
    function paint(page, place, share, hours, sunk, view) {
        ({ dots, solid } = page);
        solid.fill(0);
        const [one, two, turn] = hours, m = HOURS[one], w = HOURS[two], air = { mixA: mixesOf(one), mixB: mixesOf(two), share: turn };
        for (const key of ['top', 'low', 'cloud', 'shade', 'tint']) air[key] = m[key].map((v, i) => blend(v, w[key][i], turn));
        for (const key of ['cover', 'haze', 'night']) air[key] = blend(m[key], w[key], turn);
        for (let y = 0; y < H; y++) {
            const k = Math.pow(Math.max(0, (horizon - y) / horizon), 0.72);
            for (let i = 0; i < 3; i++) light[y * 3 + i] = blend(air.low[i], air.top[i], k);
        }
        // The sun stands over the Golden Gate, and only there.
        const ball = Math.max(9, Math.round(focal * 0.052)), sun = { up: view.sun ?? 9, ball, x: -999, y: 0, warm: 0, shining: 0 };
        const here = place.layers ? null : stand(place, share, view.look), bay = place.name === 'bay' && place.ready;
        if (bay) {
            sun.x = W / 2 + Math.tan(Math.atan2(GATE[0] - here.x, GATE[1] - here.y) - here.yaw) * focal;
            sun.y = horizon - ball * 0.35 - sun.up * horizon;
            sun.warm = clamp(sun.up * 3);
            sun.shining = sun.up < 1.2 && sun.up > -0.4 ? smooth(view.turn || 1) : 0;
        }
        tops.fill(H);
        if (place.ready && place.layers) { tops.fill(horizon); walk(place, share, view.look, sunk, air.mixA); }
        else if (place.ready) fly(place, here, air, view.clear ?? 1, sun, view.time);
        sky(air, view.look, view.drift, sun);
        if (air.night > 0.3) for (const [a, b, c] of stars) {
            const x = a * W | 0, y = b * horizon | 0;
            if (c * 0.7 + 0.3 < air.night && y < tops[x] && (c > 0.4 || Math.sin(view.time * 2 + a * 90) > -0.6)) dots[y * W + x] = c > 0.8 ? 0xffffffff : c > 0.6 ? 0xffb8d0ff : 0xffb08870;
        }
        if (bay) landmarks(here, here.z, air, view.time, smooth((air.haze * (view.clear ?? 1) - 13000) / 7000));
        const middle = Math.round(horizon * 0.45) * 3;
        return { warm: light[middle] - light[middle + 2], top: air.top };
    }

    // view: { a, b: places, turn: how far a has become b, alongA, alongB, hoursA, hoursB: [from, to, how far], risen: how far each building has come up, look, drift, time, rain, leaves }
    function draw(view) {
        const A = PLACES[view.a], B = PLACES[view.b], { turn } = view, e = smooth(turn), up = (place) => 1 - smooth(view.risen?.[PLACES.indexOf(place)] ?? 1);
        let seen;
        if (turn <= 0 || turn >= 1) {
            horizon = Math.round(H * B.level);
            seen = paint(pages[0], B, view.alongB, view.hoursB, up(B), view);
            screen.set(pages[0].dots);
        } else {
            // The old building sinks behind its lawn, the ground changes from the horizon forwards, and the new one comes up.
            horizon = Math.round(H * blend(A.level, B.level, e));
            const old = paint(pages[0], A, view.alongA, view.hoursA, Math.max(up(A), smooth(turn / 0.6)), view), now = paint(pages[1], B, view.alongB, view.hoursB, Math.max(up(B), 1 - smooth((turn - 0.32) / 0.68)), view);
            const [{ dots: a, solid: s }, { dots: b, solid: t }] = pages;
            for (let y = 0, i = 0; y < H; y++) {
                const near = (y - horizon) / (H - horizon), share = y < horizon ? e : clamp((turn * 1.55 - near) / 0.55);
                for (let x = 0; x < W; x++, i++) screen[i] = t[i] ? b[i] : s[i] ? a[i] : T8[(y & 7) << 3 | x & 7] < share ? b[i] : a[i];
            }
            seen = { warm: blend(old.warm, now.warm, e), top: old.top.map((v, i) => blend(v, now.top[i], e)) };
        }
        // How bright the picture is behind the words
        let ink = 0;
        for (let i = 0; i < 169; i++) { const c = screen[(H * (0.04 + (i / 13 | 0) * 0.037) | 0) * W + (W * (0.04 + i % 13 * (W < H * 1.1 ? 0.076 : 0.04)) | 0)]; ink += (c & 255) * 0.3 + (c >> 8 & 255) * 0.59 + (c >> 16 & 255) * 0.11; }
        seen.ink = ink / 169;
        if (view.rain > 0) for (let n = 0; n < drops.length * view.rain; n++) {
            const [a, b, c] = drops[n], fall = (b + view.time * (1.5 + c)) % 1, y = fall * (H + 20) - 10 | 0, long = 4 + c * 6 | 0, x = ((a + fall * 0.05) % 1) * W | 0;
            for (let k = 0; k < long; k++) { const at = (y + k) * W + x - (k >> 2); if (y + k >= 0 && y + k < H && at >= 0) screen[at] = 0xffe6e0d8; }
        }
        if (view.leaves > 0) for (let n = 0; n < 52 * view.leaves; n++) {
            const [a, b, c] = drops[n], fall = (b + view.time * (0.075 + c * 0.06)) % 1, y = fall * (H + 12) - 6 | 0, x = ((a + fall * 0.22 + view.time * 0.006) % 1) * W + Math.sin(view.time * 1.6 + a * 40) * (4 + c * 6) | 0;
            const wide = c > 0.45 ? 2 : 1, flat = Math.sin(view.time * 5 + b * 60) > 0, dye = [0xff2478d8, 0xff1e58bc, 0xff38a4ee][n % 3];
            for (let j = 0; j < (flat ? 1 : wide); j++) for (let i = 0; i <= (flat ? wide : 0); i++) if (x + i >= 0 && x + i < W && y + j >= 0 && y + j < H) screen[(y + j) * W + x + i] = dye;
        }
        pen.putImageData(frame, 0, 0);
        return seen;
    }

    /* ---- The Golden Gate Bridge and the towers of San Francisco, where they really stand ---- */
    // Metres right and forward along the route over the bay, height and half width; the last mark is the pyramid.
    const towers = [[-3475, 16375, 326, 24], [-2722, 16590, 260, 26, 1], [-3002, 16823, 237, 34], [-3566, 16263, 245, 15], [-3445, 16283, 197, 17], [-3062, 16519, 212, 20], [-2982, 16070, 174, 26], [-3162, 16214, 170, 22]];
    for (let i = 0; i < 70; i++) {
        const a = random() * 6.28, d = Math.sqrt(random());
        towers.push([-3178 + Math.cos(a) * d * 760, 16753 + Math.sin(a) * d * 800, 46 + (1 - d) * 120 * random() + 34 * random(), 15 + random() * 17]);
    }
    towers.sort((a, b) => b[1] - a[1]);
    const SOUTH = [2024, 21639], NORTH = [3230, 21189], GATE = [2627, 21414], CITY = [-3178, 16753], SUTRO = [-4811, 22478];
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
