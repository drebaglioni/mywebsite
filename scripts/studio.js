/* Studio: one garment at a time, cut into its own panels along its own seams.
   One garment becomes the next panel by panel, so on the way you see clothes that do not exist. A click on
   a single panel changes only that one. Needs scripts/room.js (how it is drawn), data/swag.json (the garments)
   and data/cuts.json (their seams). Without WebGL the same page shows still pictures. */
(async () => {
    'use strict';

    const FONT = 'Boldonse', CAP = 1.19;        // how tall its capitals are, in font sizes
    const PITCH = 1.035;                        // from one name to the next: a hairline stays open, like the cuts in the clothes
    const EMAIL = 'aristotlecheckmate@gmail.com';

    const $ = (selector) => document.querySelector(selector);
    const make = (tag, props = {}, ...children) => { const el = Object.assign(document.createElement(tag), props); el.append(...children); return el; };
    const clamp = (v, a = 0, b = 1) => Math.min(b, Math.max(a, v));
    const rgb = (hex) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255);
    const idle = () => new Promise((done) => (window.requestIdleCallback ? requestIdleCallback(done, { timeout: 600 }) : setTimeout(done, 60)));
    const calm = matchMedia('(prefers-reduced-motion: reduce)').matches;

    const canvas = $('#room'), names = $('#names'), facts = $('#facts'), colours = $('#colours'), turnButton = $('#turn'), factsButton = $('#facts-button'), email = $('#email'), said = $('#said'), still = $('#still');
    const [{ pieces }, cuts] = await Promise.all([
        ...['swag', 'cuts'].map((file) => fetch(`data/${file}.json?v=20270112`).then((r) => r.json())),
        document.fonts.load(`100px ${FONT}`).catch(() => {})
    ]);

    // ------------------------------------------------------------ what is worn

    // The panels of a garment, from the wall outwards.
    const PANELS = ['hem', 'sleeveL', 'sleeveR', 'cuffL', 'cuffR', 'body', 'top'];
    const looks = pieces.map(() => 0);          // the colour last chosen for each garment
    const now = { open: false };
    const worn = {}, wish = {};                 // for each panel, whose it is: { piece, colour, side }
    const view = { words: [], lift: 0 };

    const lookOf = ({ piece, colour }) => pieces[piece].colours[colour];
    const sideOf = (w) => lookOf(w)[w.side] || lookOf(w).front;
    const cutFor = (image) => cuts[image.split('/').pop().replace('.webp', '')];
    const cutOf = (w) => cutFor(sideOf(w).image);
    const has = (w, panel) => cutOf(w).panels.some((p) => p.role === panel);
    const same = (a, b) => a.piece === b.piece && a.colour === b.colour && a.side === b.side;
    const whole = (piece, colour = looks[piece], side = 'front') => Object.fromEntries(PANELS.map((p) => [p, { piece, colour, side }]));
    const settled = () => PANELS.every((p) => same(worn[p], wish[p]));
    Object.assign(worn, whole(0));
    Object.assign(wish, whole(0));

    // ------------------------------------------------------------ measuring and placing

    const pen = document.createElement('canvas').getContext('2d', { willReadFrequently: true });
    const widthOf = (text) => { pen.font = `100px ${FONT}`; return pen.measureText(text.toUpperCase()).width / 100; };
    /** Where the ink of a line starts and ends, in font sizes. */
    const inkOf = (text) => { pen.font = `100px ${FONT}`; const m = pen.measureText(text.toUpperCase()); return [-m.actualBoundingBoxLeft / 100, m.actualBoundingBoxRight / 100]; };

    // The names line up on their O.
    const spans = pieces.map((p) => { const before = widthOf(p.name.slice(0, p.ring)), o = widthOf(p.name[p.ring]); return { before: before + o / 2, all: widthOf(p.name) }; });
    const left = Math.max(...spans.map((s) => s.before)), right = Math.max(...spans.map((s) => s.all - s.before));

    names.append(...pieces.map((p, i) => {
        const button = make('button', { type: 'button', textContent: p.name });
        button.addEventListener('click', () => choose(i));
        button.addEventListener('pointerenter', (e) => { if (e.pointerType === 'mouse') stage.hint(i); });
        button.addEventListener('pointerleave', () => stage.hint(null));
        return button;
    }));

    const place = () => {
        const w = innerWidth, h = innerHeight, wide = w > h * 0.92, style = getComputedStyle(document.documentElement);
        const gutter = parseFloat(style.getPropertyValue('--gutter')) || parseFloat(getComputedStyle($('.site-header')).paddingLeft);
        const head = $('.site-header').offsetHeight, foot = $('#controls').offsetHeight;
        const tall = CAP * (1 + PITCH * (pieces.length - 1));
        const room = wide ? w * 0.5 - gutter * 0.5 : w - gutter * 2;
        const size = Math.min(room / (left + right), (wide ? (h - head - foot) * 0.94 : h * 0.345) / tall);
        const block = tall * size, line = CAP * PITCH * size;
        const top = wide ? head + (h - head - foot - block) / 2 : h - foot - block;
        const start = wide ? gutter : (w - (left + right) * size) / 2;
        const words = pieces.map((p, i) => {
            const x = start + (left - spans[i].before) * size, y = top + i * line;
            Object.assign(names.children[i].style, { left: `${x}px`, top: `${y}px`, fontSize: `${size}px` });
            return { ...view.words[i], x, y, size, width: spans[i].all * size };
        });
        const inner = wide ? start + (left + right) * size + gutter : gutter * 0.5;
        const box = wide ? { x: inner, y: head, w: w - inner - gutter, h: h - head - gutter * 0.75 } : { x: inner, y: head, w: w - inner * 2, h: top - head - 10 };
        Object.assign(view, { w, h, wide, gutter, head, foot, size, line, top, start, words, box });
        Object.assign(still.style, { left: `${box.x}px`, top: `${box.y}px`, width: `${box.w}px`, height: `${box.h}px` });
        write();
    };

    /** The chosen name moves to the top, and the facts stand under it, every line exactly as wide as the name.
        On a small screen the garment gives up some of its space for them. */
    const write = () => {
        const { piece } = wish.body, { name, facts: lines } = pieces[piece], word = view.words[piece], [from, to] = inkOf(name), gap = view.size * 0.11;
        const inks = lines.map(inkOf), full = (to - from) * view.size, under = view.h - view.foot - view.top - CAP * view.size - gap;
        const need = CAP * full * inks.reduce((sum, [l, r]) => sum + 1 / (r - l), 0) + gap * (lines.length - 1);
        view.lift = clamp(need - under, 0, view.wide ? view.top - view.head : view.box.h * 0.3);
        const wide = full * Math.min(1, (under + view.lift) / need);
        let y = view.top - view.lift + CAP * view.size + gap;
        facts.replaceChildren(...lines.map((text, i) => {
            const [l, r] = inks[i], size = wide / (r - l), el = make('span', { textContent: text });
            Object.assign(el.style, { left: `${word.x + from * view.size - l * size}px`, top: `${y}px`, fontSize: `${size}px`, transitionDelay: `${60 * (i + 1)}ms` });
            y += CAP * size + gap;
            return el;
        }));
    };

    // ------------------------------------------------------------ the words and buttons

    /** The menu and the buttons take the room's colours. The room always belongs to the garment whose body is worn. */
    const tint = () => {
        const look = lookOf(worn.body), root = document.documentElement;
        root.style.setProperty('--room', look.room);
        root.style.setProperty('--quiet', look.quiet);
        root.style.setProperty('--on-room', look.ink);
        $('meta[name="theme-color"]').content = look.room;
    };

    const dress = () => {
        const { piece, colour } = wish.body, p = pieces[piece];
        [...names.children].forEach((b, i) => { b.setAttribute('aria-pressed', i === piece); b.inert = now.open && i !== piece; b.style.transform = now.open && i === piece ? `translateY(${-i * view.line - view.lift}px)` : ''; });
        if (colours.dataset.piece !== p.id) {
            colours.dataset.piece = p.id;
            colours.replaceChildren(...p.colours.map((c, i) => {
                const input = make('input', { type: 'radio', name: 'colour', value: i });
                input.addEventListener('change', () => dye(i));
                const label = make('label', {}, input, make('span', { className: 'visually-hidden', textContent: c.name }));
                label.style.setProperty('--dot', c.swatch);
                label.addEventListener('pointerenter', (e) => { if (e.pointerType === 'mouse') stage.hint(wish.body.piece, i); });
                label.addEventListener('pointerleave', () => stage.hint(null));
                return label;
            }));
        }
        colours.querySelectorAll('input').forEach((input, i) => { input.checked = i === colour; });
        colours.hidden = p.colours.length < 2;
        turnButton.hidden = PANELS.some((r) => has(wish[r], r) && !lookOf(wish[r]).back);
        factsButton.textContent = now.open ? 'Close' : 'Details';
        factsButton.setAttribute('aria-expanded', now.open);
        email.hidden = !now.open;
        facts.classList.toggle('open', now.open);
        facts.inert = !now.open;
        const others = [...new Set(PANELS.filter((r) => has(wish[r], r)).map((r) => wish[r].piece))].filter((i) => i !== piece).map((i) => pieces[i].name);
        said.textContent = `${p.name}, ${p.colours[colour].name}${others.length ? `, with parts of ${others.join(' and ')}` : ''}`;
    };

    const open = (yes) => { if (yes === now.open) return; now.open = yes; if (yes) write(); dress(); stage.wake(); };

    const choose = (i) => {
        now.open = false;
        const to = whole(i);
        if (PANELS.every((p) => same(wish[p], to[p]))) { dress(); stage.nudge(); return; }
        Object.assign(wish, to);
        dress();
        stage.change();
    };
    const next = (by) => choose((wish.body.piece + by + pieces.length) % pieces.length);
    const dye = (colour) => {
        const { piece } = wish.body;
        looks[piece] = colour;
        for (const p of PANELS) if (wish[p].piece === piece) wish[p] = { ...wish[p], colour };
        dress();
        stage.change();
    };
    const turn = () => {
        const side = wish.body.side === 'back' ? 'front' : 'back';
        for (const p of PANELS) wish[p] = { ...wish[p], side };
        dress();
        stage.change();
    };
    /** One panel becomes that of the next garment that has one to lend. Cuffs go with their sleeve, and the hem with the body, while they belong together. */
    const swap = (panel) => {
        const from = wish[panel].piece, along = { sleeveL: 'cuffL', sleeveR: 'cuffR', body: 'hem' }[panel];
        const next = pieces.map((_, k) => (from + k + 1) % pieces.length).map((piece) => ({ piece, colour: looks[piece], side: 'front' })).find((w) => has(w, panel) && !pieces[w.piece].keeps?.includes(panel));
        for (const p of PANELS) if (p === panel || (p === along && wish[p].piece === from)) wish[p] = next;
        for (const p of PANELS) if (wish[p].side === 'back') wish[p] = { ...wish[p], side: 'front' };
        dress();
        stage.change();
    };

    email.href = `mailto:${EMAIL}?subject=Studio`;
    turnButton.addEventListener('click', turn);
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
        const show = () => {
            Object.assign(worn, wish);
            const side = sideOf(worn.body);
            tint();
            still.replaceChildren(make('img', { src: side.image, width: side.size[0], height: side.size[1], alt: said.textContent }));
        };
        return { change: show, start() { show(); window.roomIsReady?.(); }, nudge() {}, hint() {}, wake() {}, placed() {} };
    };

    // ------------------------------------------------------------ cutting and joining

    const cuttingStage = () => {
        const room = new Room(canvas), ready = new Map(), loading = new Map();
        const pointer = { x: 0, y: 0, here: false };
        const lean = [0, 0], light = [0, 0], sun = [0.1, 0.5];
        const raised = Object.fromEntries(PANELS.map((p) => [p, 0]));       // how far each one is lifted off
        const turns = {};                                                   // and since when, for those being replaced
        let ratio = Math.min(devicePixelRatio || 1, 2), apart = 0, speed = 0, wait = 0, hinted = null, over = null, pull = null, nudged = 0, held = 0;

        // Sizes in garment heights. Where a panel goes when it is lifted off, how far each hangs from the wall, and in which order they are replaced.
        const WAY = { top: [0, -0.044], body: [0, 0], hem: [0, 0.044], sleeveL: [-0.06, 0.009], sleeveR: [0.06, 0.009], cuffL: [-0.02, 0.042], cuffR: [0.02, 0.042] };
        const REST = 0.014, DEPTH = { hem: 0.010, sleeveL: 0.006, sleeveR: 0.006, cuffL: 0.009, cuffR: 0.009, body: 0.015, top: 0.021 };
        const ORDER = ['cuffL', 'sleeveL', 'top', 'body', 'hem', 'sleeveR', 'cuffR'];
        const TILT = 5;                                                         // degrees
        const GAP = 0.0021, THICK = 0.0030, HIGH = 0.055, WIDER = 1.3, SMALLER = 0.16;       // the last two, for when all of it is apart: how much further each goes, and how much smaller it gets
        const STEP = 0.1, UP = 0.13, HOLD = 0.05, DOWN = 0.12;                // seconds: from one panel to the next, and for each of them

        // ---- pictures

        const picture = (image) => {
            if (!loading.has(image)) loading.set(image, (async () => { const i = new Image(); i.src = image; await i.decode(); ready.set(image, room.garment(i, cutFor(image))); made = null; wake(); })());
            return loading.get(image);
        };
        /** A hood lies over the body. What it hides comes in a second picture, for when the body wears somebody else's collar. */
        const load = (w) => {
            const { image, bare } = sideOf(w), first = picture(image);
            if (bare) first.then(() => picture(bare)).catch(() => {});
            return first;
        };

        // ---- putting together

        const both = (a, b) => [Math.min(a[0], b[0]), Math.min(a[1], b[1]), Math.max(a[2], b[2]), Math.max(a[3], b[3])];
        /** Every panel joins the body where its own garment would. Sizes here are pixels of the body's picture. */
        const assemble = (set) => {
            const body = cutOf(set.body), at = { body: { k: 1, a: 0, x: 0, y: 0 } }, parts = [];
            const on = ({ k, a, x, y }, [px, py]) => [x + k * (px * Math.cos(a) - py * Math.sin(a)), y + k * (px * Math.sin(a) + py * Math.cos(a))];
            const join = (cut, spot, base, place, to, k, a) => {
                if (cut === base) return place;
                const turn = place.a + a, there = on(place, to), here = on({ k: k * place.k, a: turn, x: 0, y: 0 }, spot);
                return { k: k * place.k, a: turn, x: there[0] - here[0], y: there[1] - here[1] };
            };
            for (const p of PANELS) {
                const cut = cutOf(set[p]);
                if (!has(set[p], p)) continue;
                const lent = set[p].piece !== set.body.piece, sleeve = p.startsWith('sleeve');
                // On somebody else's body some sleeves have their own cut: up to the armhole instead of the collar, or without the corner their own body hid.
                const short = lent && sleeve && cut.panels.some((q) => q.role === p && q.short);
                if (p !== 'body') {
                    const cuff = p.startsWith('cuff') && p.replace('cuff', 'sleeve'), base = cuff ? cutOf(set[cuff]) : body, { unit } = base.join;
                    if (cuff && !has(set[cuff], cuff)) continue;
                    const spot = p === 'top' ? 'neck' : cuff ? p.replace('cuff', 'wrist') : p.replace('sleeve', 'arm');
                    const k = p === 'hem' ? base.join.wide / cut.join.wide : unit / cut.join.unit, side = p.endsWith('L') ? 1 : -1;
                    const under = base.join[p.replace('sleeve', 'in')];         // the armpit
                    let [x, y, tilt = 0] = base.join[spot];
                    if (cuff) tilt -= cut.join[spot][2];
                    else if (lent) {
                        // The body covers the end of a sleeve or a hem, and a collar goes down until it closes the neck.
                        if (p === 'hem') y -= base.join.arch;
                        else if (p === 'top') y += Math.max(0, cut.join.deep * k - base.join.open) * 0.7;
                        else if (base.join.raglan) { x = under[0] + side * unit * 0.05; y = under[1] - unit * 0.19; tilt = side * (cut.join.tall ? 4 : 9); }
                        else if (cut.join.raglan) tilt = side * TILT;
                        else if (cut.join.tall) x = base.join.tall ? x + side * unit * 0.012 : under[0];
                    }
                    at[p] = join(cut, cut.join[spot], base, at[cuff || 'body'], [x, y], k, tilt * Math.PI / 180);
                }
                const { image, bare } = sideOf(set[p]), from = p === 'body' && set.top.piece !== set.body.piece && ready.has(bare) ? bare : image;
                const mine = cutFor(from).panels.map((q, i) => [q, i]).filter(([q]) => q.role === p && !!q.short === short);
                mine.forEach(([q, index], i) => {
                    const { k, a, x, y } = at[p], xs = [], ys = [];
                    for (let j = 0; j < q.at.length; j += 2) { const [u, v] = on(at[p], [q.at[j] / 2, q.at[j + 1] / 2]); xs.push(u); ys.push(v); }
                    parts.push({ panel: p, index, image: from, half: mine.length > 1 ? i * 2 - 1 : 0, k, a, x, y, outline: q.at, box: [Math.min(...xs) + 12 * k, Math.min(...ys) + 12 * k, Math.max(...xs) - 12 * k, Math.max(...ys) - 12 * k] });
                });
            }
            return { parts, box: parts.map((q) => q.box).reduce(both) };
        };
        let made = null;

        // ---- one moment

        const scene = { parts: [], sun };
        const camera = { scale: 0, x: 0, y: 0 };

        const replace = (panel) => {
            if (panel === 'body') camera.scale = 0;
            worn[panel] = wish[panel];
            made = null;
            if (panel === 'body') tint();
        };

        const tick = (dt) => {
            const ease = (rate) => 1 - Math.exp(-dt * rate);
            let moving = false;
            const to = (v, target, rate, enough = 0.001) => { const d = target - v; if (Math.abs(d) < enough) return target; moving = true; return v + d * ease(rate); };

            // ---- one panel after another is lifted off, exchanged, and put back
            for (const p of ORDER) if (!same(worn[p], wish[p]) && !has(worn[p], p) && !has(wish[p], p)) replace(p);
            const waiting = ORDER.filter((p) => !same(worn[p], wish[p]));
            if (waiting.length || Object.keys(turns).length) moving = true;
            wait = Math.max(0, wait - dt);
            const ready_ = (p) => ready.has(sideOf(wish[p]).image);
            if (calm) { if (waiting.length && waiting.every(ready_)) waiting.forEach(replace); }
            else if (!wait) {
                const panel = waiting.find((p) => !(turns[p] >= 0 && turns[p] < UP));
                if (panel && ready_(panel) && !(turns[panel] >= 0 && turns[panel] < UP)) { turns[panel] = UP * (1 - Math.cbrt(1 - raised[panel])); wait = STEP; }
            }
            for (const p of Object.keys(turns)) {
                const before = turns[p], t = turns[p] += dt;
                if (before < UP && t >= UP) replace(p);
                raised[p] = t < UP ? 1 - (1 - t / UP) ** 3 : 1 - clamp((t - UP - HOLD) / DOWN) ** 2.2;
                if (t >= UP + HOLD + DOWN) { delete turns[p]; raised[p] = 0; }
            }
            for (const p of PANELS) if (!(p in turns)) raised[p] = calm ? 0 : to(raised[p], over === p && !pull ? 0.2 : 0, 20, 0.004);

            // ---- all of it opens quickly at first and slows down; it closes gathering speed and stops dead
            held = Math.max(0, held - dt);
            if (held) moving = true;
            // Pointing at a name stirs it, unless that is what already hangs there: then it stays whole.
            const other = hinted && PANELS.some((p) => worn[p].piece !== hinted.piece || worn[p].colour !== hinted.colour);
            const most = calm ? 0 : held ? 1 : pull ? pull.much : now.open ? 0.7 : waiting.length ? 0.07 : nudged > 0 ? 0.2 : other ? 0.05 : 0;
            nudged = Math.max(0, nudged - dt);
            if (nudged) moving = true;
            if (apart < most || pull) { apart = to(apart, most, pull ? 24 : 14, 0.002); speed = 0; }
            else if (apart > most) { speed += dt * 30; apart = Math.max(most, apart - speed * dt); moving = true; }

            // ---- where you look from, and where the light falls from
            const most_ = Math.max(view.w, view.h), mid = [view.box.x + view.box.w / 2, view.box.y + view.box.h / 2];
            const want = pointer.here && !calm ? [clamp((pointer.x - mid[0]) / view.w, -0.7, 0.7), clamp((pointer.y - mid[1]) / view.h, -0.7, 0.7)] : [0, 0];
            const shine = pointer.here && !calm ? [pointer.x, pointer.y] : [mid[0] - view.w * 0.2, mid[1] - view.h * 0.34];
            for (const i of [0, 1]) { lean[i] = to(lean[i], want[i], 7, 0.0008); light[i] = to(light[i], shine[i], 6, 0.4); }
            sun[0] = clamp((mid[0] - light[0]) / most_, -0.6, 0.6) * 1.1 + 0.02; sun[1] = clamp((mid[1] - light[1]) / most_, -0.35, 0.5) * 0.8 + 0.42;

            // ---- how large it is, and where its middle is
            // What is about to arrive counts as well as what is still there, so that both find the space they need.
            made ||= assemble(worn);
            const coming = Object.keys(turns).filter((p) => p !== 'body' && turns[p] < UP), { parts } = made, { box } = view;
            const [x0, y0, x1, y1] = coming.length ? both(made.box, assemble({ ...worn, ...Object.fromEntries(coming.map((p) => [p, wish[p]])) }).box) : made.box, tall = box.h - (view.wide || !now.open ? 0 : view.lift);
            const goal = { scale: Math.min(tall / (y1 - y0), box.w / (x1 - x0)) * 0.92, x: (x0 + x1) / 2, y: (y0 + y1) / 2 };
            if (!camera.scale) Object.assign(camera, goal);
            else { camera.scale = to(camera.scale, goal.scale, 26, 0.0004); camera.x = to(camera.x, goal.x, 26, 0.2); camera.y = to(camera.y, goal.y, 26, 0.2); }

            // ---- the panels
            const s = camera.scale / (1 + SMALLER * apart), H = (y1 - y0) * s, centre = [box.x + box.w / 2, box.y + tall / 2], all = apart + raised.body * 0.32;
            // What is lifted off goes no further than there is space: up to the menu, down to the names or the edge of the window.
            const space = [[4, view.w - 4], [view.head + 2, view.wide ? view.h - 6 : view.top - 4]];
            // Panels of one garment are one piece until something pulls at them: no gap, no edge, no shadow between them, and all at the same depth.
            const wide = (v) => { const t = clamp(v); return t * t * (3 - 2 * t); }, free = Object.fromEntries(PANELS.map((p) => [p, wide(Math.max(all / 0.045, raised[p] / 0.14))]));
            const opened = (p, q) => (same(worn[p], worn[q]) ? Math.max(free[p], free[q]) : 1), open_ = Object.fromEntries(PANELS.map((p) => [p, Float32Array.from([0, ...PANELS.map((q) => opened(p, q))])]));
            const depth = {};
            for (const p of ['body', 'top', 'hem', 'sleeveL', 'sleeveR', 'cuffL', 'cuffR']) {
                const to_ = p.startsWith('cuff') ? p.replace('cuff', 'sleeve') : 'body', still_ = p === 'body' ? REST : depth[to_];
                depth[p] = p === 'body' || same(worn[p], worn[to_]) ? still_ + (DEPTH[p] - still_) * free[p] : DEPTH[p];
            }
            scene.parts = parts.filter((p) => ready.has(p.image)).map((p) => {
                const { panel, half, k, a } = p, sleeve = panel.startsWith('cuff') && panel.replace('cuff', 'sleeve'), own = raised[panel];
                const way = [half * 0.034 * apart, 0];
                for (const i of [0, 1]) way[i] += WAY[panel][i] * (all * WIDER + own) + (sleeve ? WAY[sleeve][i] * (all * WIDER + raised[sleeve]) : 0);
                const rise = HIGH * (all * (panel === 'body' ? 0.3 : 0.45 + DEPTH[panel] * 18) + own * (panel === 'body' ? 1 : 0.75)), high = depth[panel] + rise, near = 1 + rise * 0.9;
                const q = k * s * near, c = Math.cos(a) * q, d = Math.sin(a) * q, look = ready.get(p.image);
                const move = [0, 1].map((i) => {
                    const rest = (v) => (v - [camera.x, camera.y][i]) * s, goes = (v) => (rest(v) + way[i] * H) * near - lean[i] * (depth[panel] - REST + rise * 1.6) * H * 0.4;
                    const side = Math.sign(way[i]), edge = p.box[side < 0 ? i : i + 2], past = side * (centre[i] + goes(edge) - space[i][side < 0 ? 0 : 1]);
                    return centre[i] + goes([p.x, p.y][i]) - side * clamp(past, 0, Math.max(0, side * (goes(edge) - rest(edge))));
                });
                return { part: p, role: PANELS.indexOf(panel) + 1, open: open_[panel], look, panel: look.panels[p.index], turn: [c, -d, d, c], move, scale: q, gap: GAP * H, thick: THICK * H, high: clamp((high - 0.012) / 0.05), strong: 0.92, bright: 1 + own * 0.08, fall: [sun[0] * high * H * 1.9, sun[1] * high * H * 1.9 + H * 0.004] };
            });

            // ---- the names
            const look = lookOf(worn.body), lit = new Set(PANELS.filter((p) => has(wish[p], p)).map((p) => wish[p].piece)), mix = (a, b, v) => a.map((x, i) => x + (b[i] - x) * v);
            const [quiet, ink] = [rgb(look.quiet), rgb(look.ink)];
            scene.words = view.words.flatMap((w, i) => {
                if (now.open && i !== wish.body.piece) return [];
                const y = now.open ? -i * view.line - view.lift : 0, [fx, fy, fw, fh] = w.frame;
                return [{ texture: w.texture, frame: [fx, fy + y, fw, fh], paint: lit.has(i) ? ink : hinted?.piece === i ? mix(quiet, ink, 0.45) : quiet }];
            });
            Object.assign(scene, { paint: rgb(look.room), far: rgb(look.far || look.shade), shade: rgb(look.shade), light });
            return moving;
        };

        // ---- hands

        const touching = (x, y) => {
            for (const q of [...scene.parts].reverse()) {
                const [a, b, c, d] = q.turn, det = a * d - b * c, u = x - q.move[0], v = y - q.move[1], px = (d * u - b * v) / det * 2, py = (a * v - c * u) / det * 2, o = q.part.outline;
                let inside = false;
                for (let i = 0, j = o.length - 2; i < o.length; j = i, i += 2) if ((o[i + 1] > py) !== (o[j + 1] > py) && px < (o[j] - o[i]) * (py - o[i + 1]) / (o[j + 1] - o[i + 1]) + o[i]) inside = !inside;
                if (inside) return q.part.panel;
            }
            return null;
        };
        const REACH = () => Math.min(view.w, view.h, 900) * 0.42;
        let press = null;
        addEventListener('pointermove', (e) => {
            Object.assign(pointer, { x: e.clientX, y: e.clientY, here: e.pointerType === 'mouse' });
            if (press && press.id === e.pointerId) {
                const dx = e.clientX - press.x, dy = e.clientY - press.y, along = Math.abs(dx) > Math.abs(dy) ? dx : dy;
                press.most = Math.max(press.most, Math.hypot(dx, dy));
                if (press.most > 8) { pull = { much: clamp(Math.abs(along) / REACH()), by: -Math.sign(along) }; over = null; }
            } else if (e.pointerType === 'mouse') {
                over = e.target === canvas && !now.open ? touching(e.clientX, e.clientY) : null;
                canvas.style.cursor = over ? 'pointer' : '';
            }
            wake();
        });
        // a swipe counts wherever it starts, also on a name or a button
        addEventListener('pointerdown', (e) => {
            if (e.button || !e.isPrimary || e.target.closest?.('.site-menu') || (e.target !== canvas && e.pointerType === 'mouse')) return;
            press = { id: e.pointerId, x: e.clientX, y: e.clientY, at: e.timeStamp, most: 0, on: e.target === canvas };
            if (!press.on) return;
            canvas.setPointerCapture(e.pointerId);
            if (now.open) return;
            // the panel that is lifted is the one that changes, even if it has just moved away from under the pointer
            if (e.pointerType !== 'mouse' || !over) over = touching(e.clientX, e.clientY);
            press.panel = over;
            wake();
        });
        const release = (e) => {
            if (!press || press.id !== e.pointerId) return;
            const was = press, by = pull;
            press = pull = null;
            if (e.type === 'pointerup') {
                const quick = e.timeStamp - was.at < 420 && was.most > 36;
                if (was.most <= 8) { if (was.on) { const panel = !now.open && settled() && was.panel; if (panel) swap(panel); else open(false); } }
                else if (by && (quick || by.much > 0.4)) next(by.by);
            }
            if (e.pointerType !== 'mouse') { pointer.here = false; over = null; }
            wake();
        };
        addEventListener('pointerup', release);
        addEventListener('pointercancel', release);
        document.documentElement.addEventListener('pointerleave', () => { pointer.here = false; over = null; wake(); });

        // ---- the names, drawn once at the size they are shown

        const paint = () => {
            for (const [i, w] of view.words.entries()) {
                const pad = Math.ceil(w.size * 0.2), frame = [w.x - pad, w.y - pad, w.width + pad * 2, CAP * w.size + pad * 2];
                const c = make('canvas', { width: Math.ceil(frame[2] * ratio), height: Math.ceil(frame[3] * ratio) }), g = c.getContext('2d', { willReadFrequently: true });
                frame[2] = c.width / ratio; frame[3] = c.height / ratio;
                g.scale(ratio, ratio);
                g.font = `${w.size}px ${FONT}`;
                g.fillText(pieces[i].name.toUpperCase(), pad, pad + CAP * w.size);
                const d = g.getImageData(0, 0, c.width, c.height).data;
                w.frame = frame;
                w.texture = room.word(w.texture, c.width, c.height, Uint8Array.from({ length: c.width * c.height }, (_, k) => d[k * 4 + 3]));
            }
        };
        const placed = () => { room.size(view.w, view.h, ratio); paint(); camera.scale = 0; wake(); };

        // ---- running: nothing is drawn while nothing moves

        // If drawing cannot keep up, draw fewer pixels; if that does not help, put them back.
        const pace = { sum: 0, n: 0, before: 0, tried: 0 };
        const watch = (ms) => {
            if (document.hidden || ms > 200 || pace.tried > 2) { pace.sum = pace.n = 0; return; }
            pace.sum += ms;
            if (++pace.n < 40) return;
            const mean = pace.sum / pace.n;
            pace.sum = pace.n = 0;
            if (pace.before && mean > pace.before * 0.88) { ratio = pace.ratio; pace.tried = 3; placed(); }
            else if (mean > 21 && ratio > 1) { Object.assign(pace, { before: mean, ratio }); pace.tried++; ratio = Math.max(1, ratio * 0.78); placed(); }
            else pace.before = 0;
        };
        let last = 0, running = false, begun = false;
        const frame = (t) => {
            if (!canvas.isConnected) return;
            const ms = last ? t - last : 16;
            last = t;
            watch(ms);
            const moving = tick(Math.min(ms / 1000, 0.034));
            room.draw(scene);
            if (moving || pull) requestAnimationFrame(frame); else { running = false; last = 0; }
        };
        const wake = () => { if (begun && !running) { running = true; requestAnimationFrame(frame); } };
        canvas.addEventListener('webglcontextlost', giveUp);

        const start = async () => {
            light[0] = view.box.x + view.box.w / 2 - view.w * 0.2; light[1] = view.box.y + view.box.h / 2 - view.h * 0.34;
            await load(worn.body);
            document.documentElement.classList.add('is-moving');
            if (!calm) apart = 1;
            held = 1;
            tick(0.001);
            room.draw(scene);
            window.roomIsReady?.();
            // It closes up while the way in is still opening.
            const opening = await window.roomOpens;
            held = calm ? 0 : opening ? opening * 0.00045 : 0.25;
            begun = true;
            wake();
            for (let c = 0; c < 4; c++) for (const [i, p] of pieces.entries()) if (p.colours[c]) for (const side of ['front', 'back']) if (p.colours[c][side]) { do await idle(); while (!settled()); await load({ piece: i, colour: c, side }); }
        };

        return {
            start, placed, wake,
            change() { for (const p of PANELS) if (!same(worn[p], wish[p])) load(wish[p]); made = null; wake(); },
            nudge() { nudged = 0.1; wake(); },
            hint(piece, colour = looks[piece]) { hinted = piece === null ? null : { piece, colour }; wake(); }
        };
    };

    // ------------------------------------------------------------ begin

    let stage = null;
    /** Carries on with still pictures. */
    const giveUp = () => { canvas.remove(); stage = stillStage(); stage.start(); };
    place();
    try { stage = cuttingStage(); } catch (error) { console.warn(error); stage = stillStage(); }
    stage.placed();
    dress();
    tint();
    let width = innerWidth, height = innerHeight;
    addEventListener('resize', () => { if (innerWidth === width && innerHeight === height) return; width = innerWidth; height = innerHeight; place(); stage.placed(); dress(); });
    try { await stage.start(); } catch (error) { console.warn(error); if (canvas.isConnected) giveUp(); }
})();
