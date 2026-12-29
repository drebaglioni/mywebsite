/* Studio: hard slabs, side by side on a wide screen and stacked on a tall one. One is open and shows its
   garment whole. The others are shut to a slit onto theirs, always at full size. Opening one shuts the last.
   Needs scripts/letters.js (the lettering) and data/swag.json (the garments, and the colour of each slab). */
(async () => {
    'use strict';

    const EMAIL = 'aristotlecheckmate@gmail.com';
    const SLAM = 360;                           // ms for a slab to open
    const FALL = 'cubic-bezier(0.5, 0, 0.88, 0.5)';     // gathers speed, then stops dead
    const FACTS = 132;                          // width kept for the few words beside a garment

    const stage = document.getElementById('slabs'), menu = document.getElementById('menu');
    const menuButton = document.getElementById('menu-button'), links = document.getElementById('links');
    const said = document.getElementById('said');
    const calm = matchMedia('(prefers-reduced-motion: reduce)');
    const make = (tag, props = {}, ...children) => { const el = Object.assign(document.createElement(tag), props); el.append(...children.filter(Boolean)); return el; };
    const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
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

    // ------------------------------------------------------------ the slabs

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

    const slabs = pieces.flatMap((piece) => piece.colours.map((colour) => {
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
        const inside = make('div', { className: 'in' }, name.svg, garment, facts, keys);
        const opener = make('button', { type: 'button', className: 'opener' });
        opener.setAttribute('aria-label', title);
        const el = make('section', { className: 'slab garment-slab' }, inside, opener);
        el.setAttribute('aria-label', title);
        paint(el, colour);
        garment.classList.toggle('can-turn', !!turn);
        const flip = () => {
            if (!turn) return;
            pace(SLAM * 0.8);
            turn.textContent = el.classList.toggle('is-turned') ? 'Front' : 'Back';
            sides.forEach(({ img }, i) => img.setAttribute('aria-hidden', String(!!i !== el.classList.contains('is-turned'))));
        };
        sides[1]?.img.setAttribute('aria-hidden', 'true');
        turn?.addEventListener('click', flip);
        garment.addEventListener('click', flip);
        return { piece, title, name, sides, garment, facts, keys, inside, opener, el, middle: 0 };
    }));
    stage.append(...slabs.map((slab) => slab.el));
    const words = [...links.children].map((a) => { const word = lettering(a.textContent); a.setAttribute('aria-label', a.textContent); a.replaceChildren(word.svg); return { a, fit: word.fit }; });

    // ------------------------------------------------------------ measuring

    const MENU = -1;
    // level: before anything has opened, the slabs stand side by side. piled: they lie at the foot of the screen.
    const now = { open: 0, last: 0, level: true, piled: false, peek: null, pull: 0 };
    let tall = false, bar = 0, slit = 0, spare = 0, peek = 0;

    /** One garment on a wide screen: its name from top to bottom, the garment beside it, the words top right. */
    const layWide = (slab, W, H) => {
        const pad = Math.round(clamp(H * 0.045, 16, 48)), inset = Math.round(slit / 2), lines = slab.piece.facts.length;
        const factsLeft = W - pad - FACTS, factsEnd = pad + lines * 18.3 + 44;
        px(slab.facts, { left: factsLeft, top: pad - 4 });
        slab.keys.style.right = '';
        px(slab.keys, { left: factsLeft, top: pad + lines * 18.3 + 4 });
        slab.facts.textContent = slab.piece.facts.join('\n');
        // The biggest garment that clears the words, with room for a name.
        let height = H - 2 * pad, wide, name, from, to;
        for (;; height *= 0.985) {
            wide = Math.max(...slab.sides.map((side) => side.ratio)) * height;
            const top = (H - height) / 2;
            // Measured from the middle of the garment, so the front and the back both clear the words.
            const reach = Math.max(...slab.sides.map((side) => (side.reach((factsEnd - top) / height) - 0.5) * side.ratio * height));
            to = Math.min(W - Math.max(pad * 0.7, peek) - wide / 2, factsLeft - 14 - reach);
            name = Math.min(W * 0.36, to - wide / 2 - pad * 0.8 - inset);
            if (name >= W * 0.22 || height < H * 0.45) break;
        }
        from = inset + name + pad * 0.8 + wide / 2;
        slab.middle = Math.round(clamp((inset + name + W) / 2, from, Math.max(from, to)));
        slab.name.fit(inset, 0, Math.round(name), H);
        hang(slab, slab.middle, H / 2, height, Math.ceil(wide));
    };

    /** One garment on a tall screen: its name across the top, the words along the bottom. */
    const layTall = (slab, W, H) => {
        const pad = 16, name = Math.round(clamp(H * 0.2, 58, 190)), [first, ...rest] = slab.piece.facts;
        slab.keys.style.left = '';
        slab.facts.textContent = `${first}\n${rest.join(', ')}`;
        // The words go onto a third line rather than under the buttons.
        if (slab.facts.offsetWidth + slab.keys.offsetWidth > W - 2 * pad - 14 && rest.length > 1) slab.facts.textContent = `${first}\n${rest.slice(0, -1).join(', ')}\n${rest[rest.length - 1]}`;
        const words = slab.facts.offsetHeight - 4;
        px(slab.facts, { left: pad, top: H - pad - words });
        px(slab.keys, { right: pad, top: H - pad - slab.keys.offsetHeight + 1 });
        slab.name.fit(0, 10, W, name);
        const top = name + 24, room = H - pad - words - 10 - top, ratio = Math.max(...slab.sides.map((side) => side.ratio));
        const height = Math.min(room, (W - 2 * pad) / ratio);
        slab.middle = Math.round(top + room / 2);
        hang(slab, W / 2, slab.middle, height, W);
    };

    /** Puts both sides of a garment around the same point. */
    const hang = (slab, x, y, height, wide) => {
        const left = Math.round(x - wide / 2);
        px(slab.garment, { left, width: wide });
        slab.garment.style.setProperty('--back', `${-wide}px`);
        for (const { img, ratio } of slab.sides) px(img, { left: x - left - ratio * height / 2, top: y - height / 2, width: ratio * height, height });
    };

    const measure = () => {
        const W = stage.clientWidth, H = stage.clientHeight, long = Math.max(W, H);
        tall = H > W;
        stage.classList.toggle('is-tall', tall);
        bar = Math.round(tall ? 52 : clamp(W * 0.05, 58, 84));
        slit = Math.round(tall ? clamp(H * 0.035, 22, 36) : clamp(W * 0.031, 26, 60));
        peek = tall ? 0 : Math.round(slit / 2);           // as much as every slab keeps clear at its edges
        spare = long - bar - slit * slabs.length;
        for (const slab of slabs) {
            (tall ? layTall : layWide)(slab, tall ? W : slit + spare, tall ? slit + spare : H);
            px(slab.opener, tall ? { width: W, height: slit } : { width: slit + peek, height: H });
        }
        // The menu fills its slab with words, edge to edge.
        px(menuButton, tall ? { width: W, height: bar, paddingTop: 0 } : { width: bar, height: H, paddingTop: Math.round(clamp(H * 0.045, 16, 48)) - 4 });
        const [x, y, w, h] = tall ? [0, bar, W, spare] : [bar, 0, spare, H], gap = Math.round(clamp(h * 0.016, 6, 16)), row = (h - gap * (words.length - 1)) / words.length;
        words.forEach(({ a, fit }, i) => {
            const top = i * (row + gap), before = i ? gap / 2 : 0, after = i < words.length - 1 ? gap / 2 : 0;
            px(a, { left: x, top: y + top - before, width: w, height: row + before + after });
            fit(tall ? 0 : gap, before, w - (tall ? 0 : gap * 2), row);
        });
    };

    // ------------------------------------------------------------ moving

    /** How long the next move takes, and how it falls. */
    const pace = (ms, fall = FALL) => {
        stage.style.setProperty('--time', calm.matches ? '0ms' : `${Math.round(ms)}ms`);
        stage.style.setProperty('--fall', fall);
    };
    const slide = (el, by) => { const d = Math.round(by * devicePixelRatio) / devicePixelRatio; el.style.transform = tall ? `translate3d(0, ${d}px, 0)` : `translate3d(${d}px, 0, 0)`; };

    /** Stands every slab where it belongs. pull runs from -1 to 1, towards the slab before or after. */
    const stand = () => {
        const { pull, piled } = now, level = now.level && !piled, open = piled ? MENU : now.open, other = open + Math.sign(pull);
        const share = slabs.map((_, i) => (level ? 1 / slabs.length : i === open ? 1 - Math.abs(pull) : i === other && pull ? Math.abs(pull) : 0));
        const peeking = now.peek !== null && now.peek !== open && !pull && !level ? now.peek : null;
        let edge = bar + (open === MENU ? spare : 0) - (open === MENU && peeking !== null ? peek : 0);
        slabs.forEach((slab, i) => {
            const length = slit + share[i] * spare + (i === peeking ? peek : 0) - (i === open && peeking !== null ? peek : 0);
            slide(slab.el, edge);
            // Shut, a slab looks onto the middle of its garment. Open, everything is where it was laid.
            const shut = (level ? length : slit + (i === peeking ? peek : 0)) / 2 - slab.middle;
            slide(slab.inside, level ? shut : i === open && peeking !== null && peeking < open ? -peek : (1 - share[i]) * shut);
            edge += length;
        });
    };

    /** What can be reached: only what is open. */
    const attend = () => {
        slabs.forEach((slab, i) => {
            const open = i === now.open && !now.level;
            slab.inside.inert = !open;
            slab.opener.hidden = open;
        });
        const open = now.open === MENU;
        stage.classList.toggle('is-begun', !now.level);
        if (open) stage.classList.add('menu-seen');
        links.inert = !open;
        menuButton.setAttribute('aria-expanded', String(open));
        menuButton.textContent = open ? 'Close' : 'Menu';
    };

    const show = (i, ms = SLAM) => {
        const before = document.activeElement, from = now.open;
        if (i !== MENU) now.last = i;
        Object.assign(now, { open: i, level: false, piled: false, pull: 0, peek: null });
        pace(ms);
        stand();
        attend();
        if (i === from) return;
        said.textContent = i === MENU ? '' : slabs[i].title;
        // Someone using the keyboard carries on inside what has just opened.
        if (before && before !== menuButton && stage.contains(before)) (i === MENU ? words[0].a : slabs[i].keys.firstElementChild).focus({ preventScroll: true });
    };
    const step = (by) => { const to = (now.open === MENU ? now.last : now.open + by); if (slabs[to] && to !== now.open) show(to); };

    // ------------------------------------------------------------ hands

    slabs.forEach((slab, i) => {
        const look = (on) => { if (now.level || now.pull) return; now.peek = on ? i : now.peek === i ? null : now.peek; pace(90, 'linear'); stand(); };
        slab.opener.addEventListener('click', () => show(i));
        slab.opener.addEventListener('pointerenter', (e) => { if (e.pointerType === 'mouse' && !e.buttons) look(true); });
        slab.opener.addEventListener('pointerleave', (e) => { if (e.pointerType === 'mouse') look(false); });
        slab.opener.addEventListener('focus', () => { if (slab.opener.matches(':focus-visible')) look(true); });
        slab.opener.addEventListener('blur', () => look(false));
    });
    menuButton.addEventListener('click', () => show(now.open === MENU ? now.last : MENU));

    // Taking hold of the slabs and sliding them.
    let hold = null, slid = false;
    stage.addEventListener('pointerdown', (e) => {
        slid = false;
        if (e.button || hold || now.level || now.open === MENU) return;
        hold = { id: e.pointerId, x: e.clientX, y: e.clientY, moving: false, trail: [] };
    });
    stage.addEventListener('pointermove', (e) => {
        if (!hold || e.pointerId !== hold.id) return;
        const dx = e.clientX - hold.x, dy = e.clientY - hold.y;
        if (!hold.moving) {
            if (Math.hypot(dx, dy) < 9) return;
            // On a tall screen a sideways swipe works too.
            Object.assign(hold, { moving: true, side: Math.abs(dx) > Math.abs(dy), x: e.clientX, y: e.clientY });
            slid = true;
            now.peek = null;
            stage.setPointerCapture(e.pointerId);
            stage.classList.add('is-held');
            return;
        }
        const by = -(hold.side ? e.clientX - hold.x : e.clientY - hold.y);
        hold.trail = [...hold.trail.filter((p) => e.timeStamp - p.t < 90), { t: e.timeStamp, by }];
        const reach = hold.side === !tall ? spare : Math.min(spare, stage.clientWidth * 1.1);
        now.pull = slabs[now.open + Math.sign(by)] ? clamp(by / reach, -1, 1) : 0;
        stand();
    });
    const letGo = (e) => {
        if (!hold || e.pointerId !== hold.id) return;
        const { moving, trail } = hold;
        hold = null;
        if (!moving) return;
        stage.classList.remove('is-held');
        const first = trail[0], last = trail[trail.length - 1], speed = first && last.t > first.t ? (last.by - first.by) / (last.t - first.t) : 0;
        const { pull } = now, way = Math.sign(pull), thrown = Math.abs(speed) > 0.22;
        const go = way && e.type !== 'pointercancel' && (thrown ? Math.sign(speed) === way : Math.abs(last.by) > 40);
        show(now.open + (go ? way : 0), Math.max(110, SLAM * (go ? 1 - Math.abs(pull) : Math.abs(pull))));
    };
    stage.addEventListener('pointerup', letGo);
    stage.addEventListener('pointercancel', letGo);
    stage.addEventListener('click', (e) => { if (slid) { e.preventDefault(); e.stopPropagation(); slid = false; } }, true);
    stage.addEventListener('dragstart', (e) => e.preventDefault());

    // One push of the wheel or the trackpad is one garment, however long it goes on coasting.
    const wheel = { sum: 0, at: 0, spent: 0, least: 0 };
    stage.addEventListener('wheel', (e) => {
        if (e.ctrlKey) return;
        e.preventDefault();
        const d = (Math.abs(e.deltaX) > Math.abs(e.deltaY) ? e.deltaX : e.deltaY) * (e.deltaMode ? 30 : 1), size = Math.abs(d), t = e.timeStamp;
        if (t - wheel.at > 170 || (wheel.spent && ((t - wheel.spent > SLAM + 60 && size >= wheel.least) || size > wheel.least * 2 + 12))) Object.assign(wheel, { sum: 0, spent: 0 });
        wheel.at = t;
        if (wheel.spent) { wheel.least = Math.min(wheel.least, size); return; }
        wheel.sum += d;
        if (Math.abs(wheel.sum) < 40 || now.level || now.open === MENU || hold) return;
        Object.assign(wheel, { spent: t, least: size });
        step(Math.sign(wheel.sum));
    }, { passive: false });

    addEventListener('keydown', (e) => {
        if (e.altKey || e.ctrlKey || e.metaKey) return;
        const by = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }[e.key];
        if (by && now.open !== MENU) { e.preventDefault(); step(by); }
        if (e.key === 'Escape' && now.open === MENU) { show(now.last); menuButton.focus({ preventScroll: true }); }
    });

    // ------------------------------------------------------------ begin

    // Without its outline a garment is simply kept clear of the words altogether.
    const ready = (side) => side.img.decode().then(() => outline(side.img)).catch(() => () => 1).then((reach) => { side.reach = reach; });
    await Promise.all([document.fonts.load('600 15px "Special Gothic"').catch(() => {}), ...slabs.flatMap((slab) => slab.sides.map(ready))]);
    // Nobody is coming in through the cut canvas if this is already known, or never will be.
    const direct = !window.roomOpens || await Promise.race([window.roomOpens.then((ms) => !ms), new Promise((go) => setTimeout(go, 0, false))]);
    measure();
    now.level = !calm.matches;
    now.piled = now.level && tall && direct;
    stand();
    attend();
    stage.classList.add('is-set');
    let W = stage.clientWidth, H = stage.clientHeight;
    new ResizeObserver(() => {
        if (W === stage.clientWidth && H === stage.clientHeight) return;
        W = stage.clientWidth; H = stage.clientHeight;
        stage.classList.add('is-held');
        measure();
        stand();
        stage.offsetWidth;                      // the new places are taken before anything may move again
        if (!hold?.moving) stage.classList.remove('is-held');
    }).observe(stage);

    window.roomIsReady?.();
    // All seven stand side by side for a moment, then the first slams open.
    const opening = await window.roomOpens;
    if (!now.level) return;
    await new Promise((go) => setTimeout(go, opening ? opening * (tall ? 0.56 : 0.66) : 420));
    if (now.level) show(0, SLAM * 1.15);
})();
