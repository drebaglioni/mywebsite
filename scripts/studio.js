/* Studio: every garment is a bar of its own cloth, and its colours lie side by side in that bar. One bar slams open
   and the garment stands whole on a flat wall, with its other colours as strips of cloth beside it.
   Down is another garment. Across is another colour of the same one: a strip sweeps over it, and nothing else moves.
   Needs scripts/letters.js (the lettering) and data/swag.json (the garments, and the colour of each wall). */
(async () => {
    'use strict';

    const EMAIL = 'aristotlecheckmate@gmail.com';
    const SLAM = 360;                           // ms for one move
    const FALL = 'cubic-bezier(0.5, 0, 0.88, 0.5)';     // gathers speed, then stops dead
    const FACTS = 132;                          // width kept for the few words beside a garment

    const stage = document.getElementById('slabs'), menu = document.getElementById('menu');
    const menuButton = document.getElementById('menu-button'), links = document.getElementById('links');
    const said = document.getElementById('said');
    const calm = matchMedia('(prefers-reduced-motion: reduce)');
    const make = (tag, props = {}, ...children) => { const el = Object.assign(document.createElement(tag), props); el.append(...children.filter(Boolean)); return el; };
    const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
    const mod = (a, n) => ((a % n) + n) % n;
    const px = (el, styles) => { for (const [key, value] of Object.entries(styles)) el.style[key] = `${value}px`; };

    /** A word in block letters. It is drawn again for every size, so its strokes never stretch. */
    const lettering = (text) => {
        const NS = 'http://www.w3.org/2000/svg';
        const svg = document.createElementNS(NS, 'svg'), path = document.createElementNS(NS, 'path');
        svg.classList.add('word');
        svg.setAttribute('aria-hidden', 'true');
        svg.append(path);
        const fit = (left, top, width, height) => {
            svg.setAttribute('width', width);
            svg.setAttribute('height', height);
            px(svg, { left, top });
            path.setAttribute('d', window.blockWord(text, width, height));
        };
        return { svg, fit };
    };

    // ------------------------------------------------------------ the garments

    const { menu: night, pieces } = await fetch('data/swag.json?v=20270113').then((r) => r.json());
    const paint = (el, { wall, ink }) => { el.style.setProperty('--wall', wall); el.style.setProperty('--ink', ink); };
    paint(menu, night);
    document.documentElement.style.setProperty('--night', night.wall);

    /** How far right the garment reaches in its top share of the picture, as a share of its width. */
    const outline = (img) => {
        const w = 60, h = 60, pen = Object.assign(document.createElement('canvas'), { width: w, height: h }).getContext('2d', { willReadFrequently: true });
        pen.drawImage(img, 0, 0, w, h);
        const { data } = pen.getImageData(0, 0, w, h), reach = [];
        for (let y = 0, most = 0; y < h; y++) {
            for (let x = w - 1; x >= 0; x--) if (data[(y * w + x) * 4 + 3] > 40) { most = Math.max(most, (x + 1) / w); break; }
            reach.push(most);
        }
        return (share) => reach[clamp(Math.floor(share * h), 0, h - 1)];
    };

    const rows = pieces.map((piece) => {
        const slabs = piece.colours.map((colour) => {
            const title = `${piece.name}, ${colour.name.toLowerCase()}`;
            const alt = `${colour.name} ${piece.facts[0].toLowerCase()}`;
            const name = lettering(piece.name);
            const sides = [colour.front, colour.back].filter(Boolean).map((side, i) => ({
                ratio: side.size[0] / side.size[1],
                img: make('img', { src: side.image, alt: i ? `${alt}, back` : alt, draggable: false })
            }));
            const garment = make('div', { className: 'garment' }, sides[0].img, sides[1] && make('div', { className: 'cover' }, sides[1].img));
            const turn = sides[1] && make('button', { type: 'button', textContent: 'Back' });
            const facts = make('p', { className: 'facts' });
            const keys = make('div', { className: 'keys' }, turn, make('a', { href: `mailto:${EMAIL}?subject=${encodeURIComponent(title)}`, textContent: 'Email' }));
            const still = make('div', { className: 'still' }, name.svg, garment, facts, keys);
            const inside = make('div', { className: 'in' }, still);
            const opener = make('button', { type: 'button', className: 'opener' });
            opener.setAttribute('aria-label', title);
            const el = make('section', { className: 'garment-slab' }, inside, opener);
            el.setAttribute('aria-label', title);
            const strip = make('div', { className: 'strip' });
            paint(el, colour);
            for (const cloth of [el, strip]) {
                cloth.style.setProperty('--dye', colour.cloth.colour);
                cloth.style.setProperty('--cloth', `url("${new URL(colour.cloth.image, document.baseURI)}")`);
            }
            garment.classList.toggle('can-turn', !!turn);
            const face = (back) => {
                if (!turn) return;
                el.classList.toggle('is-turned', back);
                turn.textContent = back ? 'Front' : 'Back';
                sides.forEach(({ img }, i) => img.setAttribute('aria-hidden', String(!!i !== back)));
            };
            const flip = () => { pace(SLAM * 0.8); face(!el.classList.contains('is-turned')); };
            face(false);
            turn?.addEventListener('click', flip);
            garment.addEventListener('click', flip);
            return { title, name, sides, ratio: Math.max(...sides.map((side) => side.ratio)), cloth: colour.cloth.image, tall: colour.front.size[1], garment, facts, keys, still, inside, opener, el, strip, face };
        });
        const el = make('div', { className: 'row' }, ...slabs.map((slab) => slab.el), ...slabs.map((slab) => slab.strip));
        el.setAttribute('role', 'group');
        el.setAttribute('aria-label', piece.name);
        // at: the colour that shows. base and doors: which colour a sweep starts from, and how many strips it takes along.
        return { piece, slabs, el, at: 0, base: 0, doors: 0 };
    });
    stage.append(...rows.map((row) => row.el));
    const words = [...links.children].map((a) => { const word = lettering(a.textContent); a.setAttribute('aria-label', a.textContent); a.replaceChildren(word.svg); return { a, fit: word.fit }; });

    // ------------------------------------------------------------ measuring

    // bar: the menu's own. lid: a garment that is shut. slit: a colour that is shut. rest: what stays in view beside the open menu.
    let tall = false, bar = 0, lid = 0, slit = 0, rest = 0, across = 0, down = 0, room = 0;

    /** One garment on a wide screen: its name from top to bottom, the garment beside it, the words top right. */
    const layWide = ({ piece, slabs }, W, H) => {
        const pad = Math.round(clamp(H * 0.05, 14, 48)), inset = Math.round(clamp(W * 0.016, 10, 30)), lines = piece.facts.length;
        const factsLeft = W - pad - FACTS, factsEnd = pad + lines * 18.3 + 44, sides = slabs.flatMap((slab) => slab.sides);
        // The biggest garment that clears the words, with room for a name.
        let height = H - 2 * pad, wide, name, from, to;
        for (;; height *= 0.985) {
            wide = Math.max(...slabs.map((slab) => slab.ratio)) * height;
            const top = (H - height) / 2;
            // Measured from the middle of the garment, so every colour of it, front and back, clears the words.
            const reach = Math.max(...sides.map((side) => (side.reach((factsEnd - top) / height) - 0.5) * side.ratio * height));
            to = Math.min(W - pad * 0.7 - wide / 2, factsLeft - 14 - reach);
            name = Math.min(W * 0.36, to - wide / 2 - pad * 0.8 - inset);
            if (name >= W * 0.22 || height < H * 0.45) break;
        }
        from = inset + name + pad * 0.8 + wide / 2;
        const middle = Math.round(clamp((inset + name + W) / 2, from, Math.max(from, to)));
        for (const slab of slabs) {
            slab.facts.textContent = piece.facts.join('\n');
            px(slab.facts, { left: factsLeft, top: pad - 4 });
            px(slab.keys, { left: factsLeft, top: pad + lines * 18.3 + 4 });
            slab.name.fit(inset, 0, Math.round(name), H);
            hang(slab, middle, H / 2, height, Math.ceil(wide), 0, H);
        }
    };

    /** One garment on a tall screen: its name across the top, the words along the bottom. */
    const layTall = ({ piece, slabs }, W, H) => {
        const pad = 12, gap = 10, [first, ...more] = piece.facts, { facts, keys } = slabs[0];
        // The words stand beside the buttons on as few lines as that takes, or above them if they must.
        const ways = [[first, more.join(', ')], [first, more.slice(0, -1).join(', '), more.at(-1)], piece.facts];
        const text = ways.map((way) => way.filter(Boolean).join('\n')).find((way) => { facts.textContent = way; return facts.offsetWidth + keys.offsetWidth <= W - 2 * pad - 14; });
        const beside = text !== undefined;
        if (!beside) facts.textContent = ways[0].join('\n');
        const written = facts.textContent, high = facts.offsetHeight - 4, foot = pad + high + (beside ? 0 : keys.offsetHeight + 8);
        // As wide as the wall lets it be. The name takes whatever height is left over.
        const wide = W - 16, size = (slab) => wide / Math.max(...slabs.map((other) => other.ratio).filter((ratio) => Math.abs(ratio - slab.ratio) < 0.05));
        const name = Math.round(clamp(H - foot - gap - 28 - Math.max(...slabs.map(size)), Math.max(56, H * 0.2), H * 0.34));
        const top = gap + name + 14, end = H - foot - 10;
        for (const slab of slabs) {
            slab.facts.textContent = written;
            px(slab.facts, { left: pad, top: H - foot });
            px(slab.keys, { left: beside ? W - pad - keys.offsetWidth : pad, top: H - pad - keys.offsetHeight + 1 });
            slab.name.fit(gap, gap, W - 2 * gap, name);
            hang(slab, W / 2, (top + end) / 2, Math.min(end - top, size(slab)), W, top, end);
        }
    };

    /** Puts both sides of a garment around the same point. The back slides over between top and end, clear of the words. */
    const hang = (slab, x, y, height, wide, top, end) => {
        const left = Math.round(x - wide / 2);
        px(slab.garment, { left, top, width: wide, height: end - top });
        slab.garment.style.setProperty('--back', `${-wide}px`);
        for (const cloth of [slab.el, slab.strip]) cloth.style.setProperty('--weave', `${360 * height / slab.tall}px`);     // the cloth at the garment's own size
        for (const { img, ratio } of slab.sides) px(img, { left: x - left - ratio * height / 2, top: y - top - height / 2, width: ratio * height, height });
    };

    const measure = () => {
        const W = stage.clientWidth, H = stage.clientHeight;
        tall = H > W;
        stage.classList.toggle('is-tall', tall);
        bar = Math.round(tall ? 52 : clamp(W * 0.05, 58, 84));
        lid = Math.round(tall ? clamp(H * 0.05, 32, 44) : clamp(H * 0.054, 24, 50));
        slit = Math.round(tall ? clamp(W * 0.0615, 20, 40) : clamp(W * 0.031, 22, 60));
        rest = slit * 4;
        across = W - (tall ? 0 : bar);
        down = H - (tall ? bar : 0);
        room = down - lid * (rows.length - 1);
        for (const row of rows) {
            px(row.el, { width: across, height: down });
            for (const { strip } of row.slabs) px(strip, { width: slit, height: room });
            (tall ? layTall : layWide)(row, across - slit * (row.slabs.length - 1), room);
        }
        // The menu fills its slab with words, edge to edge.
        px(menuButton, tall ? { width: W, height: bar, paddingTop: 0 } : { width: bar, height: H, paddingTop: Math.round(clamp(H * 0.045, 16, 48)) - 4 });
        const [x, y, w, h] = tall ? [0, bar, W, down - lid * rows.length] : [bar, 0, across - rest, H], gap = Math.round(clamp(h * 0.016, 6, 16)), line = (h - gap * (words.length - 1)) / words.length;
        words.forEach(({ a, fit }, i) => {
            const top = i * (line + gap), before = i ? gap / 2 : 0, after = i < words.length - 1 ? gap / 2 : 0;
            px(a, { left: x, top: y + top - before, width: w, height: line + before + after });
            fit(tall ? 0 : gap, before, w - (tall ? 0 : gap * 2), line);
        });
    };

    // ------------------------------------------------------------ where everything stands

    const MENU = -1;
    const now = { open: null };                 // the row that is open, the menu, or nothing yet: then the cloth fills the screen
    let last = 0;                               // the garment that was open before the menu
    const shown = () => rows[now.open]?.slabs[rows[now.open].at];

    /** Where every bar stands with this row open. swept: its strips have gone across, and stand on the left. */
    const pose = (open, swept = false) => {
        // Beside the open menu the bars keep a narrow column, and the garment that was open keeps its height.
        const aside = open === MENU && !tall, width = aside ? rest : across, high = aside ? last : open;
        let y = tall ? bar + (open === MENU ? down - lid * rows.length : 0) : 0;
        return rows.map((row, i) => {
            const n = row.slabs.length, m = row.doors, at = y, drop = i === high ? 0 : lid;
            y += open === null ? down / rows.length : i === high ? room : lid;
            return {
                x: across - width, y: at, height: y - at,
                cells: row.slabs.map((_, c) => {
                    const j = mod(c - row.base, n), strip = width + (swept && j < m ? j - m : j) * slit;
                    if (i !== open) return { x: j * width / n, cloth: width / n, drop, strip };
                    if (!j) return { x: 0, cloth: 0, drop, strip };
                    return { x: !swept ? width - (n - j) * slit : j > m ? width - (n - j + m) * slit : (j - m - 1) * slit, cloth: slit, drop, strip };
                })
            };
        });
    };

    /** Every moving part and its place, t of the way from one pose to another. */
    const parts = (a, b = a, t = 0) => rows.flatMap((row, i) => {
        const mix = (u, v) => Math.round((u + (v - u) * t) * devicePixelRatio) / devicePixelRatio, left = mix(a[i].x, b[i].x);
        return [[row.el, left + (tall ? 0 : bar), mix(a[i].y, b[i].y)], ...row.slabs.flatMap((slab, c) => {
            const u = a[i].cells[c], v = b[i].cells[c], x = mix(u.x, v.x), cloth = mix(u.cloth, v.cloth);
            // What stands on a wall is held still while the wall is being uncovered.
            return [[slab.el, x, 0], [slab.inside, cloth, mix(u.drop, v.drop)], [slab.still, -left - x - cloth, 0], [slab.strip, mix(u.strip, v.strip), 0]];
        })];
    });
    const place = (x, y) => `translate3d(${x}px, ${y}px, 0)`;
    const draw = (list) => list.forEach(([el, x, y]) => { el.style.transform = place(x, y); });

    // ------------------------------------------------------------ moving

    /** How long a garment takes to turn. */
    const pace = (ms) => stage.style.setProperty('--time', calm.matches ? '0ms' : `${Math.round(ms)}ms`);

    /** Counts the colours of a row from the one on the left. The next one always lies on top of the last. */
    const order = (row, base, doors = 0) => {
        Object.assign(row, { base, doors });
        const n = row.slabs.length;
        row.slabs.forEach(({ el, strip }, c) => { const j = mod(c - base, n); el.style.zIndex = j; strip.style.zIndex = n + j; });
    };

    let running = [];
    /** Ends whatever is moving, exactly where it was going. */
    const settle = () => {
        running.forEach((move) => move.cancel());
        running = [];
        rows.forEach((row) => order(row, row.at));
        draw(parts(pose(now.open)));
        pace(0);
        rows.forEach((row) => row.slabs.forEach((slab) => {
            slab.still.style.visibility = '';
            if (slab !== shown()) slab.face(false);                             // a garment shuts on its front
        }));
    };

    /** Gets the bars ready for one move. way: 1 brings a colour in from the right, -1 lets the last one back in from the left. */
    const aim = (open, at, way = 1) => {
        settle();
        const row = rows[open], seen = shown();
        let ends = [pose(now.open), pose(open)];
        if (row && open === now.open) {
            order(row, way > 0 ? row.at : at, way > 0 ? mod(at - row.at, row.slabs.length) : 1);
            ends = way > 0 ? [pose(open), pose(open, true)] : [pose(open, true), pose(open)];
            row.slabs[at].face(seen.el.classList.contains('is-turned'));        // the same side of it, in the other colour
        } else if (row) {
            order(row, row.at, mod(at - row.at, row.slabs.length));
            ends = [pose(now.open), pose(open, true)];
        }
        // Never both ways at once: first everything goes down, then everything goes across.
        const [a, b] = ends, half = b.map((to, i) => ({ ...a[i], y: to.y, height: to.height, cells: to.cells.map(({ drop }, c) => ({ ...a[i].cells[c], drop })) }));
        if (half.some(({ y, height }, i) => y !== a[i].y || height !== a[i].height)) ends = [a, half, b];
        return { open, at, ends };
    };

    /** Runs through a list of places, each move taking its own time. */
    const run = (stops, times) => {
        const total = times.reduce((a, b) => a + b, 0), end = stops[stops.length - 1];
        draw(end);
        if (calm.matches) return settle();
        let so = 0;
        const offsets = [0, ...times.map((ms) => (so += ms) / total)];
        running = end.flatMap(([el], i) => {
            const path = stops.map((stop) => place(stop[i][1], stop[i][2]));
            return path.every((p) => p === path[0]) ? [] : [el.animate(path.map((transform, k) => ({ transform, offset: Math.min(1, offsets[k]), easing: FALL })), { duration: total })];
        });
        if (!running.length) return settle();
        running[0].finished.then(settle, () => {});
    };

    /** What can be reached: only what is open. */
    const attend = () => {
        const stands = pose(now.open);
        rows.forEach((row, i) => row.slabs.forEach((slab, c) => {
            const open = slab === shown(), { cloth } = stands[i].cells[c];
            slab.inside.inert = !open;
            slab.opener.hidden = open;
            if (!open) px(slab.opener, { width: cloth, height: stands[i].height });
        }));
        const open = now.open === MENU;
        stage.classList.toggle('is-begun', now.open !== null);
        if (open) stage.classList.add('menu-seen');
        links.inert = !open;
        menuButton.setAttribute('aria-expanded', String(open));
        menuButton.textContent = open ? 'Close' : 'Menu';
    };

    const carry = ({ open, at, ends }, ms = SLAM, t = 0) => {
        const [first, second, third] = ends;
        const before = document.activeElement, row = rows[open];
        now.open = open;
        if (row) { row.at = at; last = open; }
        run([parts(first, second, t), parts(second), ...(third ? [parts(third)] : [])], third ? [ms * 0.85, SLAM * 0.75] : [ms]);
        attend();
        said.textContent = shown()?.title || '';
        // Someone using the keyboard carries on inside what has just opened.
        if (before && before !== menuButton && stage.contains(before)) (row ? shown().keys.firstElementChild : words[0].a).focus({ preventScroll: true });
    };
    const show = (open, at = rows[open]?.at, way = 1, ms = SLAM) => { if (open !== now.open || (rows[open] && at !== rows[open].at)) carry(aim(open, at, way), ms); };

    /** The garment or the colour next door, if there is one. */
    const next = (sideways, way) => {
        const row = rows[now.open];
        if (!row) return null;
        if (!sideways) return rows[now.open + way] ? [now.open + way, rows[now.open + way].at, 1] : null;
        return row.slabs.length > 1 ? [now.open, mod(row.at + way, row.slabs.length), way] : null;
    };
    const step = (sideways, way) => { const to = next(sideways, way); if (to) show(...to); };

    // ------------------------------------------------------------ hands

    rows.forEach((row, i) => row.slabs.forEach((slab, c) => {
        // Pointing at cloth uncovers half of it.
        const look = (on) => {
            if (running.length || hold?.moving || now.open === null || slab === shown()) return;
            const { cloth, drop } = pose(now.open)[i].cells[c], ways = [place(cloth, 0), place(cloth / 2, 0)];
            slab.inside.style.transform = on ? ways[1] : place(cloth, drop);
            slab.still.style.visibility = 'hidden';
            if (!calm.matches) slab.inside.animate((on ? ways : ways.reverse()).map((transform) => ({ transform })), { duration: 90 });
        };
        slab.opener.addEventListener('click', () => show(i, c));
        slab.opener.addEventListener('pointerenter', (e) => { if (e.pointerType === 'mouse' && !e.buttons) look(true); });
        slab.opener.addEventListener('pointerleave', (e) => { if (e.pointerType === 'mouse') look(false); });
        slab.opener.addEventListener('focus', () => { if (slab.opener.matches(':focus-visible')) look(true); });
        slab.opener.addEventListener('blur', () => look(false));
    }));
    menuButton.addEventListener('click', () => show(now.open === MENU ? last : MENU));

    // Taking hold of the cloth: up and down for the garments, sideways for the colours.
    let hold = null, slid = false;
    stage.addEventListener('pointerdown', (e) => {
        slid = false;
        if (e.button || hold || !rows[now.open]) return;
        hold = { id: e.pointerId, x: e.clientX, y: e.clientY, moving: false, trail: [], way: 0, pull: 0, move: null };
    });
    stage.addEventListener('pointermove', (e) => {
        if (!hold || e.pointerId !== hold.id) return;
        const dx = e.clientX - hold.x, dy = e.clientY - hold.y;
        if (!hold.moving) {
            if (Math.hypot(dx, dy) < 9) return;
            Object.assign(hold, { moving: true, sideways: Math.abs(dx) > Math.abs(dy), x: e.clientX, y: e.clientY });
            slid = true;
            stage.setPointerCapture(e.pointerId);
            return;
        }
        const by = -(hold.sideways ? dx : dy), way = Math.sign(by);
        hold.trail = [...hold.trail.filter((p) => e.timeStamp - p.t < 90), { t: e.timeStamp, by }];
        if (way && way !== hold.way) {
            const to = next(hold.sideways, way);
            hold.way = way;
            hold.move = to && aim(...to);
            if (!to) settle();
        }
        if (!hold.move) return;
        hold.pull = clamp(Math.abs(by) / (hold.sideways ? across - slit * (rows[now.open].slabs.length - 2) : room - lid), 0, 1);
        draw(parts(hold.move.ends[0], hold.move.ends[1], hold.pull));
    });
    const letGo = (e) => {
        if (!hold || e.pointerId !== hold.id) return;
        const { moving, trail, way, pull, move } = hold;
        hold = null;
        if (!moving || !move) return;
        const first = trail[0], end = trail[trail.length - 1], speed = end.t > first.t ? (end.by - first.by) / (end.t - first.t) : 0;
        const go = e.type !== 'pointercancel' && (Math.abs(speed) > 0.22 ? Math.sign(speed) === way : Math.abs(end.by) > 40);
        if (go) carry(move, Math.max(110, SLAM * (1 - pull)), pull);
        else run([parts(move.ends[0], move.ends[1], pull), parts(move.ends[0])], [Math.max(110, SLAM * pull)]);
    };
    stage.addEventListener('pointerup', letGo);
    stage.addEventListener('pointercancel', letGo);
    stage.addEventListener('click', (e) => { if (slid) { e.preventDefault(); e.stopPropagation(); slid = false; } }, true);
    stage.addEventListener('dragstart', (e) => e.preventDefault());

    // One push of the wheel or the trackpad is one step, however long it goes on coasting. Its direction is the one it began in.
    const wheel = { x: 0, y: 0, at: 0, spent: 0, least: 0, sideways: false };
    stage.addEventListener('wheel', (e) => {
        if (e.ctrlKey) return;
        e.preventDefault();
        const unit = e.deltaMode ? 30 : 1, x = e.deltaX * unit, y = e.deltaY * unit, t = e.timeStamp;
        const along = Math.abs(wheel.sideways ? x : y), aslant = Math.abs(wheel.sideways ? y : x);
        const fresh = wheel.spent && ((t - wheel.spent > SLAM + 60 && along >= wheel.least) || along > wheel.least * 2 + 12 || (t - wheel.spent > 120 && aslant > 6 && aslant > along * 2));
        if (t - wheel.at > 170 || fresh) Object.assign(wheel, { x: 0, y: 0, spent: 0 });
        wheel.at = t;
        if (wheel.spent) { wheel.least = Math.min(wheel.least, along); return; }
        wheel.x += x;
        wheel.y += y;
        const sideways = Math.abs(wheel.x) > Math.abs(wheel.y), sum = sideways ? wheel.x : wheel.y;
        if (Math.abs(sum) < 40 || !rows[now.open] || hold) return;
        Object.assign(wheel, { spent: t, least: Math.abs(sideways ? x : y), sideways });
        step(sideways, Math.sign(sum));
    }, { passive: false });

    addEventListener('keydown', (e) => {
        if (e.altKey || e.ctrlKey || e.metaKey) return;
        const way = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }[e.key];
        if (way && rows[now.open]) { e.preventDefault(); step(/Left|Right/.test(e.key), way); }
        if (e.key === 'Escape' && now.open === MENU) { show(last); menuButton.focus({ preventScroll: true }); }
    });

    // ------------------------------------------------------------ begin

    // Without its outline a garment is simply kept clear of the words altogether.
    const ready = (side) => side.img.decode().then(() => outline(side.img)).catch(() => () => 1).then((reach) => { side.reach = reach; });
    const slabs = rows.flatMap((row) => row.slabs);
    await Promise.all([document.fonts.load('600 15px "Special Gothic"').catch(() => {}), ...slabs.flatMap((slab) => slab.sides.map(ready)), ...slabs.map((slab) => Object.assign(new Image(), { src: slab.cloth }).decode().catch(() => {}))]);
    measure();
    if (calm.matches) now.open = 0;
    settle();
    attend();
    stage.classList.add('is-set');
    let W = stage.clientWidth, H = stage.clientHeight;
    new ResizeObserver(() => {
        if (W === stage.clientWidth && H === stage.clientHeight) return;
        W = stage.clientWidth; H = stage.clientHeight;
        if (hold) hold = null;
        measure();
        settle();
        attend();
    }).observe(stage);

    window.roomIsReady?.();
    // The cloth fills the screen for a moment, then it slams apart.
    const opening = await window.roomOpens;
    if (now.open !== null) return;
    await new Promise((go) => setTimeout(go, opening ? opening * 0.66 : 420));
    if (now.open === null) show(0, 0, 1, SLAM * 1.15);
})();
