/* Studio: one garment at a time hangs in a coloured room as moving cloth.
   Every name has an O. A garment leaves by being pulled through one, and the next comes out of its own.
   Needs scripts/cloth.js (how fabric hangs), scripts/flight.js (how it goes through an O) and scripts/room.js (how it is drawn).
   Without WebGL, or with motion turned off, the same page shows still pictures. */
(async () => {
    'use strict';

    const FONT = 'Boldonse', CAP = 1.19;        // how tall its capitals are, in font sizes
    const PITCH = 0.93;                         // the O's touch, like links in a chain
    const MOTION = 20270109;                    // the version of the files in assets/motion
    const EMAIL = 'aristotlecheckmate@gmail.com';

    const $ = (selector) => document.querySelector(selector);
    const make = (tag, props = {}, ...children) => { const el = Object.assign(document.createElement(tag), props); el.append(...children); return el; };
    const clamp = (v, a = 0, b = 1) => Math.min(b, Math.max(a, v));
    const lerp = (a, b, k) => a + (b - a) * k;
    const smooth = (a, b, v) => { const k = clamp((v - a) / (b - a)); return k * k * (3 - 2 * k); };
    const rgb = (hex) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255);
    const idle = () => new Promise((done) => (window.requestIdleCallback ? requestIdleCallback(done, { timeout: 600 }) : setTimeout(done, 60)));

    const canvas = $('#room'), names = $('#names'), facts = $('#facts'), colours = $('#colours'), turnButton = $('#turn'), factsButton = $('#facts-button'), email = $('#email'), said = $('#said'), still = $('#still');
    const [{ lattice, pieces }] = await Promise.all([
        fetch('data/swag.json?v=20270109').then((r) => r.json()),
        document.fonts.load(`100px ${FONT}`).catch(() => {})
    ]);

    const now = { piece: 0, colour: 0, open: false };
    const looks = pieces.map(() => 0);          // the colour last chosen for each garment
    const view = { words: [], lift: 0 };

    // ------------------------------------------------------------ measuring and placing

    const pen = document.createElement('canvas').getContext('2d', { willReadFrequently: true });
    const widthOf = (text) => { pen.font = `100px ${FONT}`; return pen.measureText(text.toUpperCase()).width / 100; };
    /** Where the ink of a line starts and ends, in font sizes. */
    const inkOf = (text) => { pen.font = `100px ${FONT}`; const m = pen.measureText(text.toUpperCase()); return [-m.actualBoundingBoxLeft / 100, m.actualBoundingBoxRight / 100]; };

    /** Where the hole of the O sits, in font sizes from the start of the letter and the baseline. */
    const ringOf = () => {
        const z = 240, w = z * 2, c = make('canvas', { width: w, height: w }), g = c.getContext('2d', { willReadFrequently: true });
        g.font = `${z}px ${FONT}`;
        g.fillText('O', z * 0.4, z * 1.6);
        const d = g.getImageData(0, 0, w, w).data, ink = (x, y) => d[(y * w + x) * 4 + 3] > 120;
        let l = w, r = 0, t = w, b = 0;
        for (let y = 0; y < w; y++) for (let x = 0; x < w; x++) if (ink(x, y)) { l = Math.min(l, x); r = Math.max(r, x); t = Math.min(t, y); b = Math.max(b, y); }
        const cx = Math.round((l + r) / 2), cy = Math.round((t + b) / 2);
        let hole = 0;
        while (hole < z && !ink(cx + hole, cy)) hole++;
        return { x: (cx - z * 0.4) / z, y: (cy - z * 1.6) / z, r: hole / z, half: (r - l) / 2 / z, wide: g.measureText('O').width / z };
    };
    const O = ringOf();
    const spans = pieces.map((p) => ({ before: widthOf(p.name.slice(0, p.ring)), all: widthOf(p.name) }));
    const left = Math.max(...spans.map((s) => s.before)), right = Math.max(...spans.map((s) => s.all - s.before));

    names.append(...pieces.map((p, i) => {
        const button = make('button', { type: 'button', textContent: p.name });
        button.addEventListener('click', () => choose(i));
        button.addEventListener('pointerenter', (e) => { if (e.pointerType === 'mouse') stage.tease(i, true); });
        button.addEventListener('pointerleave', () => stage.tease(i, false));
        return button;
    }));

    const place = () => {
        const w = innerWidth, h = innerHeight, wide = w > h * 0.92, style = getComputedStyle(document.documentElement);
        const gutter = parseFloat(style.getPropertyValue('--gutter')) || parseFloat(getComputedStyle($('.site-header')).paddingLeft);
        const head = $('.site-header').offsetHeight, foot = $('#controls').offsetHeight;
        const tall = CAP * (1 + PITCH * (pieces.length - 1));
        const room = wide ? w * 0.535 - gutter * 0.5 : w - gutter * 2;
        const size = Math.min(room / (left + right), (wide ? (h - head - foot) * 0.94 : h * 0.345) / tall);
        const block = tall * size, line = CAP * PITCH * size;
        const top = wide ? head + (h - head - foot - block) / 2 : h - foot - block;
        const start = wide ? gutter : (w - (left + right) * size) / 2;
        const words = pieces.map((p, i) => {
            const x = start + (left - spans[i].before) * size, y = top + i * line;
            const ring = { x: x + (spans[i].before + O.x) * size, y: y + (CAP + O.y) * size, r: O.r * size, half: O.half * size };
            const button = names.children[i];
            Object.assign(button.style, { left: `${x}px`, top: `${y}px`, fontSize: `${size}px` });
            return { ...(view.words[i] || { on: i === now.piece ? 1 : 0, was: i === now.piece ? 1 : 0, open: 0, sunk: 0, pull: [0, 0, 0, 0, 0], shift: 0 }), x, y, size, ring, width: spans[i].all * size };
        });
        const inner = wide ? start + (left + right) * size + gutter : gutter * 0.5;
        const box = wide ? { x: inner, y: head, w: w - inner - gutter, h: h - head - gutter * 0.75 } : { x: inner, y: head, w: w - inner * 2, h: top - head - 10 };
        Object.assign(view, { w, h, wide, gutter, head, foot, size, line, top, start, words, box, span: (left + right) * size, middle: { x: box.x + box.w / 2, y: box.y + box.h / 2 } });
        Object.assign(still.style, { left: `${box.x}px`, top: `${box.y}px`, width: `${box.w}px`, height: `${box.h}px` });
        write();
    };

    /** The chosen name moves to the top, and the facts stand under it, every line exactly as wide as the name.
        On a small screen the garment gives up some of its space for them. */
    const write = () => {
        const { name, facts: lines } = pieces[now.piece], word = view.words[now.piece], [from, to] = inkOf(name), gap = view.size * 0.11;
        const inks = lines.map(inkOf), full = (to - from) * view.size, under = view.h - view.foot - view.top - CAP * view.size - gap;
        const need = CAP * full * inks.reduce((sum, [l, r]) => sum + 1 / (r - l), 0) + gap * (lines.length - 1);
        view.lift = clamp(need - under, 0, view.wide ? view.top - view.head : view.box.h * 0.3);
        const wide = full * Math.min(1, (under + view.lift) / need);
        let y = view.top - view.lift + CAP * view.size + gap;
        facts.replaceChildren(...lines.map((text, i) => {
            const [l, r] = inks[i], size = wide / (r - l), el = make('span', { textContent: text });
            Object.assign(el.style, { left: `${word.x + from * view.size - l * size}px`, top: `${y}px`, fontSize: `${size}px` });
            y += CAP * size + gap;
            return el;
        }));
        facts.style.setProperty('--x', `${word.ring.x}px`);
        facts.style.setProperty('--y', `${word.ring.y - now.piece * view.line - view.lift}px`);
    };

    // ------------------------------------------------------------ the words and buttons

    /** Puts the room's colours on the menu and the buttons. when(x, y) is how many seconds the new colour needs to get there. */
    const tint = (when = () => 0) => {
        const look = pieces[now.piece].colours[now.colour], root = document.documentElement;
        const parts = [...document.querySelectorAll('.site-name, .site-links a, .menu-button, #controls > *')].map((el) => [el, el.getBoundingClientRect()]);
        for (const [el, r] of parts) el.style.transitionDelay = `${when(r.x + r.width / 2, r.y + r.height / 2).toFixed(2)}s`;
        root.style.setProperty('--room', look.room);
        root.style.setProperty('--quiet', look.quiet);
        root.style.setProperty('--on-room', look.ink);
        $('meta[name="theme-color"]').content = look.room;
    };

    const dress = () => {
        const p = pieces[now.piece], look = p.colours[now.colour];
        [...names.children].forEach((b, i) => { b.setAttribute('aria-pressed', i === now.piece); b.inert = now.open && i !== now.piece; b.style.transform = now.open && i === now.piece ? `translateY(${-i * view.line - view.lift}px)` : ''; });
        if (colours.dataset.piece !== p.id) {
            colours.dataset.piece = p.id;
            colours.replaceChildren(...p.colours.map((c, i) => {
                const input = make('input', { type: 'radio', name: 'colour', value: i, checked: i === now.colour });
                input.addEventListener('change', () => dye(i, input));
                const label = make('label', {}, input, make('span', { className: 'visually-hidden', textContent: c.name }));
                label.style.setProperty('--dot', c.swatch);
                return label;
            }));
        }
        colours.querySelectorAll('input').forEach((input, i) => { input.checked = i === now.colour; });
        colours.hidden = p.colours.length < 2;
        turnButton.hidden = !look.back;
        factsButton.textContent = now.open ? 'Close' : 'Details';
        factsButton.setAttribute('aria-expanded', now.open);
        email.hidden = !now.open;
        facts.classList.toggle('open', now.open);
        facts.inert = !now.open;
        said.textContent = `${p.name}, ${look.name}`;
    };

    const open = (yes) => { if (yes === now.open) return; now.open = yes; if (yes) write(); dress(); };

    const choose = (i, through = null) => {
        if (i === now.piece) { stage.stay(); if (now.open) open(false); else stage.poke(); return; }
        stage.queue(() => {
            Object.assign(now, { piece: i, colour: looks[i], open: false });
            dress();
            return stage.change(i, through);
        }, true);
    };
    const next = (by) => choose((now.piece + by + pieces.length) % pieces.length);
    const dye = (i, from) => {
        if (i === now.colour) return;
        const r = from.getBoundingClientRect();
        stage.queue(() => {
            looks[now.piece] = now.colour = i;
            dress();
            return stage.dye(i, r.x + r.width / 2, r.y + r.height / 2);
        });
    };

    email.href = `mailto:${EMAIL}?subject=Studio`;
    turnButton.addEventListener('click', () => stage.turn());
    factsButton.addEventListener('click', () => open(!now.open));
    addEventListener('keydown', (e) => {
        if (e.key === 'Escape') open(false);
        if (e.target.matches('input') || e.metaKey || e.ctrlKey || e.altKey || $('#site-menu').matches(':popover-open')) return;
        const by = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }[e.key];
        if (by) { e.preventDefault(); next(by); }
    });
    // One turn of the wheel or one push on a trackpad is one garment, however long it glides on.
    let wheeled = 0;
    addEventListener('wheel', (e) => {
        if (e.ctrlKey || $('#site-menu').matches(':popover-open')) return;
        const fresh = e.timeStamp - wheeled > 170, much = Math.abs(e.deltaY) > Math.abs(e.deltaX) ? e.deltaY : e.deltaX;
        if (Math.abs(much) < 4 && fresh) return;
        wheeled = e.timeStamp;
        if (fresh) next(Math.sign(much));
    }, { passive: true });

    // ------------------------------------------------------------ still pictures

    const stillStage = () => {
        document.documentElement.classList.add('is-still');
        let back = false;
        const show = () => {
            const look = pieces[now.piece].colours[now.colour], side = back ? look.back : look.front;
            tint();
            still.replaceChildren(make('img', { src: side.image, width: side.size[0], height: side.size[1], alt: `${pieces[now.piece].name}, ${look.name.toLowerCase()}${back ? ', from the back' : ''}` }));
        };
        const start = () => { back = false; show(); window.roomIsReady?.(); };
        return { queue: (job) => job(), change: start, dye: show, turn: () => { back = !back; show(); }, stay() {}, poke() {}, tease() {}, start, placed() {} };
    };

    // ------------------------------------------------------------ moving cloth

    const movingStage = () => {
        const room = new Room(canvas, pieces.length), files = new Map(), pictures = new Map();
        const pointer = { x: 0, y: 0, vx: 0, vy: 0, on: 0, here: false };
        const wave = { x: 0, y: 0, r: 1e5 };
        const scene = { eye: [0, 0, 1], light: [0, 0, 0], sun: [0, 0, 1], pointer: [0, 0, 0], wave: [0, 0, 1e5, 60], veil: [0, 0, 0], words: view.words, rings: new Float32Array(pieces.length * 4), forms: new Float32Array(pieces.length * 4), gulp: [0, 0, 1, 0], garments: [], flights: [] };
        const lean = [0, 0];
        let time = 0, ratio = Math.min(devicePixelRatio || 1, 2), veil = 0, hand = null, change = null, dyeing = null, waiting = null, impatient = false, busy = false, haste = 1;

        // ---- pictures

        const picture = (src) => {
            if (!files.has(src)) files.set(src, (async () => { const i = new Image(); i.src = src; await i.decode(); return i; })());
            return files.get(src);
        };
        const load = (piece, colour) => {
            const look = pieces[piece].colours[colour], key = look.front.image;
            if (!pictures.has(key)) {
                pictures.set(key, (async () => {
                    const sides = await Promise.all(['front', 'back'].filter((s) => look[s]).map(async (s) => {
                        const [p, relief] = await Promise.all([picture(look[s].image), picture(look[s].relief)]);
                        return { picture: p, relief, tall: look[s].box[3] - look[s].box[1] };
                    }));
                    const made = room.look(sides);
                    for (const s of ['front', 'back']) if (look[s]) for (const f of ['image', 'relief']) files.delete(look[s][f]);
                    return made;
                })());
            }
            return pictures.get(key);
        };
        /** The place in one colour's own picture that matches a point on the garment. */
        const spot = (piece, colour, made, side, x, y) => {
            const all = pieces[piece].colours, has = all[0].back ? side : 'front', first = all[0][has], look = all[colour][has], [x0, y0, x1, y1] = first.box, tall = y1 - y0;
            let u = clamp(((x0 + x1) / 2 + (side === 'back' && has === 'back' ? -x : x) * tall) / first.size[0]), v = clamp(((y0 + y1) / 2 + y * tall) / first.size[1]);
            if (look.map) {
                const [lx, ly] = lattice, gx = u * (lx - 1), gy = v * (ly - 1), i = Math.min(lx - 2, Math.floor(gx)), j = Math.min(ly - 2, Math.floor(gy)), a = gx - i, b = gy - j, at = (p, q) => look.map[(j + q) * lx + i + p];
                [u, v] = [0, 1].map((k) => clamp(lerp(lerp(at(0, 0)[k], at(1, 0)[k], a), lerp(at(0, 1)[k], at(1, 1)[k], a), b)));
            }
            const s = made.spots[has === 'back' ? 1 : 0];
            return [s.x + u * s.w, v * s.h];
        };

        // ---- garments

        const garments = pieces.map((p, i) => {
            const { x, y, step, across, cover } = p.shape, down = cover.length / across;
            const solid = (px, py) => {
                const fx = (px - x) / step, fy = (py - y) / step, a = Math.floor(fx), b = Math.floor(fy), at = (q, r) => (q < 0 || r < 0 || q >= across || r >= down ? 0 : cover.charCodeAt(r * across + q) - 48);
                return lerp(lerp(at(a, b), at(a + 1, b), fx - a), lerp(at(a, b + 1), at(a + 1, b + 1), fx - a), fy - b) / 9;
            };
            return { piece: i, p, solid, state: 'away', flights: {}, flight: null, time: 0, since: 9, free: 0, clear: 0, fade: 1, drop: 0, yaw: 0, turned: 0, speed: 0, aside: 0, tip: 0, tipSpeed: 0, whirl: 0, left: 0, wanted: false, word: i, shine: p.shine, lining: !p.colours[0].back };
        });
        const cut = (g) => {
            if (g.cloth) return;
            const { x, y, step, across, cover } = g.p.shape;
            g.cloth = new Cloth([x, y, x + step * (across - 1), y + step * (cover.length / across - 1)], g.solid);
            g.sewn = room.sew(g.cloth);
            g.spots = new Float32Array(g.cloth.n * 8);
            fit(g);
        };
        const fit = (g) => {
            const { front, back } = g.p.colours[0], { box } = view, tall = box.h - (view.wide ? 0 : view.lift * g.aside);
            g.aspect ||= Math.max(...[front, back].filter(Boolean).map(({ box: [x0, y0, x1, y1] }) => (x1 - x0) / (y1 - y0)));
            g.size = Math.min(tall, box.w / g.aspect) * 0.94;
            g.at = { x: view.middle.x, y: box.y + tall / 2 };
        };
        /** Puts one colour on a garment, with a second waiting to wash over it. */
        const wear = (g, from, to = null) => {
            const { cloth, spots } = g, a = from.made, b = (to || from).made, half = cloth.n * 4;
            for (let i = 0; i < cloth.n; i++) for (const [s, side] of [[0, 'front'], [half, 'back']]) {
                spots.set(spot(g.piece, from.colour, a, side, cloth.restX[i], cloth.restY[i]), s + i * 4);
                spots.set(spot(g.piece, (to || from).colour, b, side, cloth.restX[i], cloth.restY[i]), s + i * 4 + 2);
            }
            room.put(g.sewn.spots, cloth.nx, cloth.ny * 2, spots);
            g.colour = from.colour; g.from = a; g.to = to && b;
        };
        /** Its movements, which differ between a wide screen and a tall one. */
        const flightOf = (g, key = view.wide ? 'desk' : 'phone') => (g.flights[key] ||= Flight.load(`assets/motion/${g.p.id}-${key}`, MOTION)
            .then((flight) => { flight.made = room.cut(flight); return flight; })
            .catch((error) => { console.warn(error); g.flights[key] = null; return null; }));
        const ready = async (piece, colour) => {
            const g = garments[piece], [made] = await Promise.all([load(piece, colour), flightOf(g)]);
            cut(g);
            if (g.colour !== colour || !g.from) wear(g, { made, colour });
            return g;
        };
        /** Tells a garment on its way which part of the photos each of its points shows. */
        const print = (g) => {
            const { flight } = g;
            if (flight.colour === g.colour) return;
            const { shape } = flight, { threads, split, front, back, dim, clearFront, clearBack } = shape, all = new Float32Array(threads.length * 8);
            const faces = [['front', front, clearFront], g.p.colours[0].back ? ['back', back, clearBack] : ['back', front, clearFront]];
            const show = ([side, list, clear], i, k) => spot(g.piece, g.colour, g.from, side, list[i * 2] + clear[i * 2] * k, list[i * 2 + 1] + clear[i * 2 + 1] * k);
            threads.forEach((i, s) => {
                const face = faces[s < split ? 0 : 1], at = show(face, i, 0), clear = show(face, i, 1);
                all.set([...at, ...show(faces[0], i, 1), dim[i], clear[0] - at[0], clear[1] - at[1]], s * 8);
            });
            room.print(flight.made, shape.spread(all, new Float32Array(shape.points * 8)));
            flight.colour = g.colour;
        };

        const DEPTH = 0.13;
        /** How it turns, tips and drifts as it hangs. When it arrives it swings past its place and back. */
        const sway = (g) => {
            const late = g.since - 1, swing = late < 4 ? Math.sin(late * 6.5) * smooth(-0.5, -0.05, late) * Math.exp(-2.2 * Math.max(late, 0)) : 0;
            return {
                pivot: Cloth.PIVOT, yaw: g.yaw + Math.sin(time * 0.55) * 0.09 + lean[0] * 0.5, pitch: Math.sin(time * 0.43 + 1) * 0.035 + lean[1] * 0.18, roll: Math.sin(time * 0.37 + 2) * 0.016 - swing * (view.wide ? 0.05 : 0.025),
                x: Math.sin(time * 0.31) * 0.008 + (hand ? hand.dx * 0.16 : 0), y: Math.sin(time * 0.8) * 0.008 + (hand ? hand.dy * 0.12 : 0) + g.drop - swing * (view.wide ? 0 : 0.022), z: DEPTH + Math.sin(time * 0.5) * 0.01
            };
        };
        const hang = (g) => g.cloth.pose(sway(g));
        const folds = (g) => room.put(g.sewn.pull, g.cloth.nx, g.cloth.ny, g.cloth.pull, 'RG32F');

        // ---- changing outfits

        /** Where a garment is on this screen, and the O it goes through. */
        const about = (g) => { const w = view.words[g.word]; return { size: g.size, at: g.at, ring: { x: w.ring.x, y: w.ring.y + w.shift }, depth: DEPTH }; };
        /** Fabric meets resistance while it squeezes through an O, so there it goes slower: from when, until when, and how much. */
        const TIGHT = { in: [0.50, 0.80, 0.42], out: [0.13, 0.42, 0.30] };
        const rate = (way, t) => { const [from, to, much] = TIGHT[way]; return 1 - much * smooth(from, from + 0.1, t) * (1 - smooth(to - 0.1, to, t)); };
        const takes = (way, until) => { let sum = 0; for (let t = 0; t < until; t += 0.005) sum += 0.005 / rate(way, t); return sum; };
        const FREE = 0.62;          // when all of it is out, so that it can be sent away again
        const PEEK = 0.27;          // how far one peeks out when it is pointed at
        const hanging = (g) => g.state === 'here' || g.state === 'coming';

        const depart = async (g, by) => {
            const flight = await flightOf(g).then(async (f) => { await f?.fetch(); return f; }).catch(() => null);
            if (g.state === 'coming' && flight !== g.flight) land(g, 1);
            g.speed = 0;
            if (!flight) { g.state = 'dropping'; g.time = 0; return; }
            const hung = g.state === 'here', turn = Math.PI * 2;
            let turned = false;
            Object.assign(g, { flight, freed: hung ? 0 : g.free, layer: hung, whirl: 0 });
            if (hung) {
                // if it is not facing us it whirls round on its way in, the sleeve that goes first in front
                g.whirl = ((g.yaw % turn) + turn) % turn;
                if (g.whirl > turn * 0.75) g.whirl -= turn;
                turned = g.whirl > turn / 4 && Boolean(g.p.colours[0].back);
                g.cloth.hem();
                flight.copy(g.cloth, about(g), turned);
            }
            print(g);
            Object.assign(g, { word: by, state: 'leaving', time: 0 });
            flight.leave({ ...about(g), whirl: g.whirl }, hung && g.cloth, turned);
        };
        const changeTo = async (piece, through) => {
            const g = await ready(piece, looks[piece]), old = garments.find((o) => o !== g && hanging(o)), by = through ?? old?.piece;
            hand = null;
            if (old) await depart(old, by);
            if (g.state !== 'peeking') { Object.assign(g, { state: 'away', time: 0, tip: 0, yaw: 0, turned: 0, speed: 0, aside: 0, drop: 0, word: piece }); fit(g); }
            g.flight = await flightOf(g);
            if (g.flight) print(g);
            await new Promise((done) => { change = { t: 0, g, old, by, start: !old ? 0 : old.state === 'leaving' ? takes('in', old.flight.in.seconds) - 0.04 : 0.6, done }; });
        };
        /** It has arrived, and from here on it is cloth that hangs. */
        const land = (g, step) => {
            const { cloth } = g, on = ['x', 'y', 'z'];
            cloth.pose(g.swung);
            const before = on.map((k) => Float32Array.from(cloth[`t${k}`]));
            hang(g);
            cloth.settle();
            on.forEach((k, i) => { for (const j of cloth.list) cloth[`v${k}`][j] = (cloth[k][j] - before[i][j]) / step; });
            cloth.gather.fill(0);
            Object.assign(g, { state: 'here', fade: 0 });
        };

        // The new colour spreads from a point, faster the further it gets.
        const SLOW = 0.5, FAST = 1.7;
        const flood = (look, x, y) => {
            const most = Math.max(view.w, view.h);
            Object.assign(scene, { roomA: scene.roomB, shadeA: scene.shadeB, quietA: scene.quietB, inkA: scene.inkB, roomB: rgb(look.room), shadeB: rgb(look.shade), quietB: rgb(look.quiet), inkB: rgb(look.ink) });
            Object.assign(wave, { x, y, r: 0 });
            view.words.forEach((w, i) => { w.was = w.on; w.on = i === now.piece ? 1 : 0; });
            tint((a, b) => Math.log(1 + Math.hypot(a - x, b - y) / most * FAST / SLOW) / FAST / haste);
        };
        const reach = () => Math.hypot(Math.max(wave.x, view.w - wave.x), Math.max(wave.y, view.h - wave.y)) + 260;

        const dyeTo = async (colour, x, y) => {
            const g = garments[now.piece], made = await load(now.piece, colour);
            while (g.state !== 'here' || g.fade < 1) await new Promise((go) => setTimeout(go, 16));
            const from = { made: g.from, colour: g.colour };
            wear(g, from, { made, colour });
            flood(g.p.colours[colour], x, y);
            await new Promise((done) => { dyeing = { g, made, colour, done }; });
        };
        /** One thing at a time. quick: it need not wait until the garment before it has quite settled. */
        const queue = async (job, quick = false) => {
            waiting = job; impatient = quick;
            if (busy) { haste = 1.7; return; }
            busy = true;
            while (waiting) { const next = waiting; waiting = null; if (!waiting) haste = 1; await next(); }
            busy = false; haste = 1;
        };

        const advance = (dt) => {
            const go = dt * haste;
            for (const w of view.words) w.wish = 0;
            if (change) {
                const { g, old, by, start, done } = change, t = change.t += go;
                if (t > start - 0.13 && t < start) view.words[g.piece].wish = 1;
                if (t >= start && !hanging(g)) {
                    const { ring } = view.words[g.piece];
                    if (old) flood(g.p.colours[g.colour], ring.x, ring.y);
                    if (g.flight) Object.assign(g, { state: 'coming', time: g.state === 'waiting' ? g.time : 0, fade: 0 });
                    else { Object.assign(g, { state: 'here', drop: -1.9, fade: 1 }); hang(g); g.cloth.settle(); }
                } else if (g.state === 'here' || (waiting && impatient && g.time > FREE)) { change = null; done(); }
                // what was swallowed travels behind the wall to the next O
                const k = old?.flight && by !== g.piece ? clamp((t - start + 0.22) / 0.30) : 0, a = view.words[by ?? g.piece].ring, b = view.words[g.piece].ring, way = smooth(0, 1, k);
                scene.gulp = [lerp(a.x, b.x, way), lerp(a.y, b.y, way), a.half * 0.95, Math.sin(Math.PI * k) * a.half * 0.5];
            }
            for (const g of garments) {
                if (g.wanted && g.state === 'away' && g.from && !busy && !g.asked) {
                    g.asked = true;
                    flightOf(g).then((flight) => { g.asked = false; if (flight && g.state === 'away') { Object.assign(g, { flight, state: 'peeking', word: g.piece, tip: 0, tipSpeed: 0, yaw: 0, turned: 0, aside: 0, drop: 0 }); fit(g); print(g); } });
                }
                if (g.state === 'peeking' && change?.g === g) g.state = 'waiting';
                const { flight } = g, { ring } = view.words[g.word];
                if (g.state === 'peeking' || g.state === 'waiting') {
                    g.tipSpeed += (((g.wanted && !busy) || g.state === 'waiting' ? 1 : 0) - g.tip) * 120 * dt - g.tipSpeed * 12 * dt;
                    g.tip += g.tipSpeed * dt;
                    g.time = clamp(g.tip + (g.tip > 0.5 ? Math.sin(time * 5) * 0.03 : 0), 0, 1.3) * PEEK;
                    if (g.tip < 0.02 && g.state === 'peeking' && !g.wanted) { g.state = 'away'; continue; }
                    flight.fly(flight.out, g.time, about(g));
                    g.free = g.clear = 1; use(g, flight.out, 1);
                } else if (g.state === 'coming') {
                    g.time += go * rate('out', g.time);
                    if (g.time >= flight.out.seconds) { land(g, Math.max(dt, 0.004)); use(g, flight.out, 0); continue; }
                    g.since = g.time; g.swung = sway(g);
                    flight.fly(flight.out, g.time, { ...about(g), settled: smooth(0.5, 1, g.time), sway: g.swung, much: smooth(0.4, 1.2, g.time) });
                    g.free = 1 - smooth(0.92, 1.28, g.time); g.clear = 1 - smooth(1.18, 1.31, g.time); use(g, flight.out, g.time < 0.56 ? 1 : 0);
                } else if (g.state === 'leaving') {
                    g.time += go * rate('in', g.time);
                    if (g.time >= flight.in.seconds) { g.state = 'away'; use(g, flight.in, 0); continue; }
                    g.left = g.whirl * (1 - smooth(-0.06, 0.36, g.time));
                    flight.fly(flight.in, g.time, { ...about(g), settled: 1 - smooth(0.1, 0.4, g.time), left: 1 - smooth(0, 0.24, g.time), whirl: g.left });
                    g.free = Math.max(g.freed, smooth(0, 0.3, g.time)); g.clear = Math.max(g.freed, smooth(0, 0.12, g.time)); use(g, flight.in, 1);
                    g.fade = g.layer ? 1 - smooth(0, 0.13, g.time) : 0;
                    if (g.fade > 0) flight.tow(g.cloth, about(g));
                } else if (g.state === 'dropping') {
                    g.time += go; g.drop = g.time * g.time * 3.4;
                    if (g.drop > 2.2) g.state = 'away';
                }
            }
            if (dyeing && wave.r > reach()) {
                const { g, made, colour, done } = dyeing;
                wear(g, { made, colour }); dyeing = null; done();
            }
            const most = Math.max(view.w, view.h);
            if (wave.r < 1e5) wave.r += dt * haste * most * (SLOW + wave.r / most * FAST);
        };

        /** An O takes the shape that the fabric in it gives it. */
        const use = (g, move, wish) => { const w = view.words[g.word]; w.pull = move.ring(g.time).map((v) => v * g.size); w.wish = Math.max(w.wish, wish); };
        /** What stirs the cloth: a passing pointer or, when there is none, a little air every few seconds. */
        const wind = (g) => {
            if (pointer.here) return { x: (pointer.x - g.at.x) / g.size, y: (pointer.y - g.at.y) / g.size, vx: pointer.vx / g.size, vy: pointer.vy / g.size };
            const t = (time % 6.5 - 4) / 1.3, way = Math.floor(time / 6.5) % 2 ? -1 : 1;
            return t > 0 && t < 1 ? { x: way * lerp(-0.5, 0.5, t), y: 0.22 - t * 0.12, vx: way * 0.7 * Math.sin(t * Math.PI), vy: -0.25 } : null;
        };

        // ---- one moment

        const tick = (dt) => {
            time += dt;
            const most = Math.max(view.w, view.h), { middle } = view, ease = (rate) => 1 - Math.exp(-dt * rate);
            const want = pointer.here ? [(pointer.x - middle.x) / view.w, (pointer.y - middle.y) / view.h] : [Math.sin(time * 0.4) * 0.12 - 0.08, Math.cos(time * 0.33) * 0.1 - 0.1];
            const shine = pointer.here ? [pointer.x, pointer.y] : [middle.x - view.w * 0.2 + Math.sin(time * 0.4) * view.w * 0.08, middle.y - view.h * 0.34];
            for (const i of [0, 1]) { lean[i] += (want[i] - lean[i]) * ease(3); scene.light[i] += (shine[i] - scene.light[i]) * ease(5); }
            scene.light[2] = most * 0.42;
            scene.eye = [middle.x, middle.y, most * 1.7];
            scene.sun = [middle.x + (scene.light[0] - middle.x) * 0.55 - view.w * 0.05, middle.y + (scene.light[1] - middle.y) * 0.55 - view.h * 0.55, most * 0.95];
            pointer.on += ((pointer.here ? 1 : 0) - pointer.on) * ease(4);
            scene.pointer = [pointer.x, pointer.y, pointer.on];

            advance(dt);
            for (const g of garments) if (g.state === 'here' || g.state === 'dropping') {
                g.since += dt;
                if (g.state === 'here') g.drop -= g.drop * ease(4.5);
                g.aside += ((now.open ? 1 : 0) - g.aside) * ease(8);
                fit(g);
                const steps = Math.max(1, Math.min(4, Math.round(dt * 120))), h = dt / steps, weight = g.p.weight;
                for (let i = 0; i < steps; i++) {
                    g.speed += ((g.turned - g.yaw) * 62 - g.speed * 10.8) * h;
                    g.yaw += g.speed * h;
                    if (Math.abs(g.speed) > 0.02) g.cloth.spin(g.speed * h, DEPTH);
                    hang(g);
                    g.cloth.step(h, time, { weight, hand, whirl: g.speed * g.speed * 0.16, wind: hand ? null : wind(g) });
                }
                // for a moment both are drawn, the hanging cloth over the one that brought it
                if (g.fade < 1) { g.fade = Math.min(1, g.fade + dt / 0.17); g.free = 0; if (g.fade < 1) { g.cloth.fill(g.size, g.at); g.flight.copy(g.cloth, about(g)); } }
            }
            pointer.vx *= Math.exp(-dt * 10); pointer.vy *= Math.exp(-dt * 10);

            const shown = change && change.t < change.start && change.old ? change.old.piece : now.piece;
            view.words.forEach((w, i) => {
                w.on += ((i === shown ? 1 : garments[i].wanted || i === now.piece ? 0.4 : 0) - w.on) * ease(7);
                w.shift += ((now.open && i === now.piece ? -i * view.line - view.lift : 0) - w.shift) * ease(9);
                w.open += (w.wish - w.open) * ease(20);
                w.sunk += ((w.wish ? w.ring.r * 5 : 0) - w.sunk) * ease(w.wish ? 8 : 17);
                if (w.open < 0.002) w.sunk = 0;
                const [h, cx, cy, a, b] = w.pull, { r } = w.ring;
                scene.rings.set([w.ring.x, w.ring.y + w.shift, r, lerp(r, Math.max(h, r * 0.8), w.open)], i * 4);
                scene.forms.set([cx, cy, a, b].map((v) => v * w.open), i * 4);
            });
            const ring = view.words[now.piece].ring;
            veil += ((now.open ? 1 : 0) - veil) * ease(now.open ? 6 : 8);
            scene.veil = [ring.x, ring.y + view.words[now.piece].shift, veil * view.span * 1.2];
            scene.wave = [wave.x, wave.y, wave.r, 64];
            scene.words = view.words;
            scene.garments = garments.filter((g) => g.state === 'here' || g.state === 'dropping' || (g.state === 'leaving' && g.fade > 0));
            scene.flights = garments.filter((g) => ['peeking', 'waiting', 'coming', 'leaving'].includes(g.state) || (g.state === 'here' && g.fade < 1));
            scene.crossing = scene.garments.length > 1 || Boolean(hand) || scene.garments.some((g) => Math.abs(g.speed) > 0.3);
            for (const { flight } of scene.flights) flight.fill();
        };

        // ---- hands

        const local = (g, x, y) => { const k = (scene.eye[2] - DEPTH * g.size) / scene.eye[2]; return [((x - scene.eye[0]) * k + scene.eye[0] - g.at.x) / g.size, ((y - scene.eye[1]) * k + scene.eye[1] - g.at.y) / g.size]; };
        const touching = (x, y) => { const g = garments.find((o) => o.state === 'here'); return g && !busy ? g.cloth.grip(...local(g, x, y), g.solid) : null; };
        let press = null;
        addEventListener('pointermove', (e) => {
            if (pointer.here) { pointer.vx = lerp(pointer.vx, (e.clientX - pointer.x) * 60, 0.5); pointer.vy = lerp(pointer.vy, (e.clientY - pointer.y) * 60, 0.5); }
            Object.assign(pointer, { x: e.clientX, y: e.clientY, here: true });
            if (press && press.id === e.pointerId) {
                press.most = Math.max(press.most, Math.hypot(e.clientX - press.x, e.clientY - press.y));
                if (hand) {
                    const g = garments.find((o) => o.state === 'here');
                    if (!g) { hand = null; return; }
                    // it follows the hand at first, then resists
                    const [x, y] = local(g, e.clientX, e.clientY), far = Math.hypot(x - hand.x0, y - hand.y0) + 1e-6, give = far < 0.2 ? 1 : (0.2 + 0.2 * (1 - Math.exp((0.2 - far) / 0.2))) / far;
                    const dx = (x - hand.x0) * give, dy = (y - hand.y0) * give;
                    Object.assign(hand, { x: hand.x0 + dx, y: hand.y0 + dy, z: DEPTH + 0.1, dx, dy });
                    // feed it into an O and it goes through
                    const by = view.words.findIndex((w) => Math.hypot(w.ring.x - e.clientX, w.ring.y - e.clientY) < w.ring.half * 1.05);
                    if (by >= 0 && !now.open) { hand = null; press = null; choose(by === now.piece ? (by + 1) % pieces.length : by, by); }
                }
            } else if (e.target === canvas && e.pointerType === 'mouse') canvas.style.cursor = touching(e.clientX, e.clientY) ? 'grab' : '';
        });
        canvas.addEventListener('pointerdown', (e) => {
            if (e.button) return;
            Object.assign(pointer, { x: e.clientX, y: e.clientY, here: true });
            const g = garments.find((o) => o.state === 'here');
            press = { id: e.pointerId, x: e.clientX, y: e.clientY, at: e.timeStamp, most: 0 };
            hand = touching(e.clientX, e.clientY);
            press.cloth = Boolean(hand);
            if (hand) { const [x, y] = local(g, e.clientX, e.clientY); Object.assign(hand, { x0: x, y0: y, x, y, dx: 0, dy: 0 }); g.cloth.pinch(hand); folds(g); canvas.style.cursor = 'grabbing'; }
            canvas.setPointerCapture(e.pointerId);
        });
        // a swipe counts wherever it starts, also on a name or a button
        addEventListener('pointerdown', (e) => {
            if (e.target !== canvas && e.pointerType !== 'mouse' && e.isPrimary && !e.target.closest?.('.site-menu')) press = { id: e.pointerId, x: e.clientX, y: e.clientY, at: e.timeStamp, most: 0, beside: true };
        });
        const release = (e) => {
            if (!press || press.id !== e.pointerId) return;
            // a slow swipe on a garment tugs it; anywhere else it is still a swipe
            const quick = e.timeStamp - press.at < (press.most < 90 ? 320 : press.cloth ? 520 : 1200), dx = e.clientX - press.x, dy = e.clientY - press.y, was = press;
            hand = null; press = null; canvas.style.cursor = '';
            if (e.type === 'pointerup') {
                if (was.most < 8 && !was.beside) { if (was.cloth) { if (pieces[now.piece].colours[0].back) stage.turn(); else stage.poke(); } else if (now.open) open(false); }
                else if (quick && e.pointerType !== 'mouse' && was.most > 44) next(Math.abs(dx) > Math.abs(dy) ? -Math.sign(dx) : -Math.sign(dy));
            }
            if (e.pointerType !== 'mouse') pointer.here = false;
        };
        addEventListener('pointerup', release);
        addEventListener('pointercancel', release);
        document.documentElement.addEventListener('pointerleave', () => { pointer.here = false; });

        // ---- the names, drawn once at the size they are shown

        const paint = () => {
            for (const [i, w] of view.words.entries()) {
                const pad = Math.ceil(w.size * 0.42), frame = [w.x - pad, w.y - pad, w.width + pad * 2, CAP * w.size + pad * 2];
                const c = make('canvas', { width: Math.ceil(frame[2] * ratio), height: Math.ceil(frame[3] * ratio) }), g = c.getContext('2d', { willReadFrequently: true }), cw = c.width, ch = c.height;
                frame[2] = cw / ratio; frame[3] = ch / ratio;
                g.scale(ratio, ratio);
                g.font = `${w.size}px ${FONT}`;
                g.fillText(pieces[i].name.toUpperCase(), pad, pad + CAP * w.size);
                const d = g.getImageData(0, 0, cw, ch).data, out = new Uint8Array(cw * ch * 2), rx = (w.ring.x - frame[0]) * ratio, ry = (w.ring.y - frame[1]) * ratio, wide = w.ring.r * ratio;
                for (let k = 0; k < cw * ch; k++) out[k * 2] = d[k * 4 + 3];
                for (let y = Math.floor(ry - wide - 3); y < ry + wide + 3; y++) for (let x = Math.floor(rx - wide - 3); x < rx + wide + 3; x++) {
                    const k = y * cw + x;
                    if ((x + 0.5 - rx) ** 2 + (y + 0.5 - ry) ** 2 < (wide + 3) ** 2) out[k * 2 + 1] = 255 - d[k * 4 + 3];
                }
                w.frame = frame;
                w.texture = room.word(w.texture, cw, ch, out);
            }
        };
        const placed = () => {
            room.size(view.w, view.h, ratio);
            paint();
            for (const g of garments) if (g.cloth) fit(g);
            if (change) { const { ring } = view.words[change.g.piece]; Object.assign(wave, { x: ring.x, y: ring.y }); }
        };

        // ---- running

        // If drawing cannot keep up, draw fewer pixels; if that does not help, put them back.
        const pace = { sum: 0, n: 0, before: 0, tried: 0 };
        const watch = (ms) => {
            if (busy || document.hidden || ms > 200 || pace.tried > 2) { pace.sum = pace.n = 0; return; }
            pace.sum += ms;
            if (++pace.n < 50) return;
            const mean = pace.sum / pace.n;
            pace.sum = pace.n = 0;
            if (pace.before && mean > pace.before * 0.88) { ratio = pace.ratio; pace.tried = 3; placed(); }
            else if (mean > 21 && ratio > 1) { Object.assign(pace, { before: mean, ratio }); pace.tried++; ratio = Math.max(1, ratio * 0.78); placed(); }
            else pace.before = 0;
        };
        let last = 0;
        const loop = (t) => {
            if (!canvas.isConnected) return;
            requestAnimationFrame(loop);
            const ms = last ? t - last : 16;
            last = t;
            watch(ms);
            tick(Math.min(ms / 1000, 0.034));
            room.draw(scene);
        };
        canvas.addEventListener('webglcontextlost', giveUp);

        const start = async () => {
            const look = pieces[now.piece].colours[now.colour];
            scene.roomA = scene.roomB = rgb(look.room);
            scene.shadeA = scene.shadeB = rgb(look.shade);
            scene.quietA = scene.quietB = rgb(look.quiet);
            scene.inkA = scene.inkB = rgb(look.ink);
            scene.light = [view.middle.x - view.w * 0.2, view.middle.y - view.h * 0.3, 0];
            tick(0.001);
            requestAnimationFrame(loop);
            document.documentElement.classList.add('is-moving');
            // Drawing once out of sight gets the slow first time over with, before the way in opens.
            const g = await ready(now.piece, now.colour);
            fit(g);
            g.flight = await flightOf(g);
            if (g.flight) { print(g); g.flight.fly(g.flight.out, 0, about(g)); g.flight.fill(); }
            room.draw({ ...scene, garments: [g], flights: g.flight ? [g] : [], crossing: true });
            room.draw(scene);
            window.roomIsReady?.();
            // The first garment comes out of its ring while the way in is still opening.
            const opening = await window.roomOpens;
            if (opening) await new Promise((go) => setTimeout(go, opening * 0.4));
            await queue(() => changeTo(now.piece, null));
            const away = async (one) => { const flight = await flightOf(one); await flight?.fetch().catch(() => {}); flight?.match(one.cloth); };
            await away(g);
            for (let c = 0; c < 4; c++) for (const [i, p] of pieces.entries()) {
                if (!p.colours[c]) continue;
                do await idle(); while (busy);
                if (c) await load(i, c); else { await ready(i, looks[i]); await away(garments[i]); }
            }
        };

        return {
            queue, placed, start, change: changeTo, dye: dyeTo,
            turn() { const g = garments[now.piece]; if (g.state === 'here') g.turned += Math.PI; },
            /** The last click counts, so one that asks for what is already on its way takes back the one before it. */
            stay() { if (impatient) waiting = null; },
            poke() { const g = garments[now.piece]; if (g.state === 'here') g.speed += 9; },
            tease(i, yes) { garments[i].wanted = yes && i !== now.piece && !now.open; }
        };
    };

    // ------------------------------------------------------------ begin

    let stage = null;
    /** Carries on with still pictures. */
    const giveUp = () => { canvas.remove(); stage = stillStage(); stage.start(); };
    place();
    if (!matchMedia('(prefers-reduced-motion: reduce)').matches) {
        try { stage = movingStage(); } catch (error) { console.warn(error); }
    }
    stage = stage || stillStage();
    stage.placed();
    dress();
    tint();
    let width = innerWidth, height = innerHeight;
    addEventListener('resize', () => { if (innerWidth === width && innerHeight === height) return; width = innerWidth; height = innerHeight; place(); stage.placed(); });
    try { await stage.start(); } catch (error) { console.warn(error); if (canvas.isConnected) giveUp(); }
})();
