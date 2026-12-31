/* Page transitions: the page you leave is turned into the material of the page
   you enter. Each entry in ROOMS is one destination. Needs assets/transitions.css.
   Load as a plain script in <head>: it must be listening before the first paint. */
(() => {
    if (!('onpagereveal' in window)) return;

    const OLD = '::view-transition-old(root)';
    const root = document.documentElement;
    const clamp = (v, a = 0, b = 1) => Math.min(b, Math.max(a, v));
    const span = (t, a, b) => clamp((t - a) / (b - a));
    const lerp = (a, b, k) => a + (b - a) * k;
    const easeOut = (k) => 1 - Math.pow(1 - k, 3);
    const easeInOut = (k) => (k < 0.5 ? 4 * k * k * k : 1 - Math.pow(-2 * k + 2, 3) / 2);
    const noise = (n) => { const s = Math.sin(n * 127.1) * 43758.5453; return s - Math.floor(s); };
    const roomOf = (url) => new URL(url).pathname.split('/').pop().replace(/\.html$/, '') || 'index';
    const store = {
        get(key) { try { return JSON.parse(sessionStorage.getItem(key)); } catch { return null; } },
        set(key, value) { try { sessionStorage.setItem(key, JSON.stringify(value)); } catch { /* private mode */ } }
    };
    const stretchName = (percent) => [[50, 'ultra-condensed'], [62.5, 'extra-condensed'], [75, 'condensed'], [87.5, 'semi-condensed'],
        [100, 'normal'], [112.5, 'semi-expanded'], [125, 'expanded'], [150, 'extra-expanded'], [200, 'ultra-expanded']]
        .reduce((best, next) => (Math.abs(next[0] - percent) < Math.abs(best[0] - percent) ? next : best))[1];

    /* A page with a lot to set up can make window.roomReady, a promise. The page being left then stays
       on screen until it is kept, for HOLD ms at most. window.roomOpens is kept when the way in starts
       to open, and says how many ms that takes: 0 if there is none. */
    const HOLD = 1500;
    let opens;
    window.roomOpens = new Promise((go) => { opens = go; });

    const rectOf = (el) => {
        const r = el.getBoundingClientRect();
        return { x: r.x, y: r.y, w: r.width, h: r.height };
    };

    /* Where a selector names two things, the first is the earlier version of that page,
       so either version can be live and the transition still finds its mark. */

    /* ---- Destinations ----
       Each returns { ms, draw(ctx, t) }, with t running 0..1. It can also have prepare(ctx), for what has to be made first,
       and strain: how many ms at the start may go by slowly while the next page is still getting ready.
       With steps, the page being left moves in that many steps, and is always put in the very one that is drawn.
       s.animate(pseudo, keyframes) runs for the whole transition. Keyframes can be a function: it is given how far
       this canvas is from the corner of the page's picture, which is not 0 under a phone's address bar. */
    const ROOMS = {
        // Home: the page breaks into dots, and the dots become the name.
        index(s) {
            root.classList.add('vt-home');
            s.cue('.type-anchor, .name', [{ opacity: 0 }, { opacity: 0, offset: 0.84 }, { opacity: 1 }]);
            s.animate(OLD, [
                { '--vt-dot': '14px' }, { '--vt-dot': '0px', offset: 0.6, easing: 'steps(1)' }, { '--vt-dot': '0px' }
            ]);
            let dots = [];
            const build = () => {
                const pad = document.createElement('canvas');
                pad.width = s.w; pad.height = s.h;
                const p = pad.getContext('2d', { willReadFrequently: true });
                document.querySelectorAll('.display-text, .name span').forEach((el) => {
                    const style = getComputedStyle(el);
                    const r = el.getBoundingClientRect();
                    p.font = `${style.fontWeight} ${style.fontSize} ${style.fontFamily}`;
                    if ('letterSpacing' in p) p.letterSpacing = style.letterSpacing;
                    p.textBaseline = 'alphabetic';
                    if ('fontStretch' in p) p.fontStretch = stretchName(parseFloat(style.fontStretch));
                    const text = style.textTransform === 'uppercase' ? el.textContent.toUpperCase() : el.textContent;
                    const m = p.measureText(text);
                    const up = m.fontBoundingBoxAscent, down = m.fontBoundingBoxDescent;
                    // A canvas only knows a few letter widths, so nudge the word to its real width.
                    const line = document.createRange();
                    line.selectNodeContents(el);
                    const wide = line.getBoundingClientRect().width / m.width;
                    p.save();
                    p.translate(r.x, r.y + (r.height - up - down) / 2 + up);
                    p.scale(wide, 1);
                    p.fillText(text, 0, 0);
                    p.restore();
                });
                const step = s.w < 700 ? 5 : 8;
                const px = p.getImageData(0, 0, s.w, s.h).data;
                for (let y = step / 2; y < s.h; y += step) {
                    for (let x = step / 2; x < s.w; x += step) {
                        if (px[((y | 0) * s.w + (x | 0)) * 4 + 3] < 128) continue;
                        const n = dots.length;
                        dots.push({
                            x, y, size: step * 0.62, late: noise(n + 9) * 0.2,
                            fx: Math.floor(noise(n) * s.w / 18) * 18 + 9,
                            fy: Math.floor(noise(n + 5000) * s.h / 18) * 18 + 9
                        });
                    }
                }
            };
            return {
                ms: 1150,
                draw(c, t) {
                    if (!dots.length) build();
                    c.globalAlpha = 1 - span(t, 0.88, 1);
                    c.fillStyle = '#FF4F00';
                    c.beginPath();
                    for (const d of dots) {
                        const born = span(t, 0.08 + d.late, 0.24 + d.late);
                        if (!born) continue;
                        const k = easeInOut(span(t, 0.2 + d.late, 0.68 + d.late));
                        const swirl = Math.sin(k * Math.PI) * 46;
                        const x = lerp(d.fx, d.x, k) + swirl * (d.late * 10 - 1);
                        const y = lerp(d.fy, d.y, k) - swirl;
                        const size = lerp(4, d.size, k) * born;
                        c.moveTo(x + size, y);
                        c.arc(x, y, size, 0, 7);
                    }
                    c.fill();
                }
            };
        },

        // About: a cursor backspaces the page, and stops where the typing starts.
        about(s) {
            const rows = Math.max(9, Math.round(s.h / 64));
            const rh = s.h / rows;
            const cols = 16;
            const frames = [];
            const at = (t) => {
                const n = Math.min(rows * cols, Math.floor(span(t, 0.05, 0.86) * rows * cols));
                return { row: rows - 1 - Math.floor(n / cols), x: s.w * (1 - (n % cols) / cols), done: n >= rows * cols };
            };
            for (let i = 0; i <= 140; i++) {
                const p = at(i / 140);
                const top = Math.max(0, p.row * rh), bottom = p.done ? 0 : top + rh, x = p.done ? 0 : p.x;
                frames.push({
                    clipPath: `polygon(0 0, 100% 0, 100% ${top}px, ${x}px ${top}px, ${x}px ${bottom}px, 0 ${bottom}px)`,
                    easing: 'steps(1)'
                });
            }
            s.animate(OLD, frames);
            const text = document.getElementById('t') || document.getElementById('bio');
            return {
                ms: 1000,
                draw(c, t) {
                    const p = at(t);
                    let home = { x: 24, y: 120, w: 9, h: 16 };
                    const caret = document.querySelector('.caret');
                    if (caret) {
                        home = rectOf(caret);
                    } else if (text) {
                        // Land on the last typed letter: the typing has already begun underneath.
                        const typed = document.createRange();
                        typed.selectNodeContents(text);
                        const last = [...typed.getClientRects()].pop();
                        home = { ...home, ...(last && last.width ? { x: last.right, y: last.top } : { x: rectOf(text).x, y: rectOf(text).y }) };
                    }
                    c.fillStyle = '#000';
                    if (!p.done) { c.fillRect(p.x, p.row * rh, Math.max(14, rh * 0.5), rh); return; }
                    const k = easeOut(span(t, 0.86, 0.97));
                    c.fillRect(lerp(0, home.x, k), lerp(0, home.y, k), lerp(rh * 0.5, home.w, k), lerp(rh, home.h, k));
                }
            };
        },

        // Projects: the page is traced as a drawing, and the drawing is rearranged.
        projects(s) {
            const from = (s.left.boxes || []).slice(0, 40);
            if (!from.length) from.push({ x: s.w * 0.1, y: s.h * 0.1, w: s.w * 0.8, h: s.h * 0.8 });
            const to = [...document.querySelectorAll('.project-node')].map(rectOf).filter((r) => r.w && r.y < s.h);
            const count = Math.max(from.length, to.length);
            s.animate(OLD, [{ opacity: 1 }, { opacity: 1, offset: 0.36, easing: 'steps(1)' }, { opacity: 0, offset: 0.37 }, { opacity: 0 }]);
            return {
                ms: 1150,
                draw(c, t) {
                    c.globalAlpha = span(t, 0.12, 0.35) * (1 - span(t, 0.74, 0.96));
                    c.fillStyle = '#F7F6F1';
                    c.fillRect(0, 0, s.w, s.h);
                    c.strokeStyle = 'rgba(0, 71, 255, 0.10)';
                    c.lineWidth = 1;
                    c.beginPath();
                    for (let x = 0.5; x < s.w; x += 32) { c.moveTo(x, 0); c.lineTo(x, s.h); }
                    for (let y = 0.5; y < s.h; y += 32) { c.moveTo(0, y); c.lineTo(s.w, y); }
                    c.stroke();
                    c.globalAlpha = 1 - span(t, 0.84, 1);
                    c.strokeStyle = c.fillStyle = '#0047FF';
                    c.font = '9px "Courier New", monospace';
                    for (let i = 0; i < count; i++) {
                        const a = from[i % from.length], b = to.length ? to[i % to.length] : a;
                        const late = (i / count) * 0.1;
                        const k = easeInOut(span(t, 0.36 + late, 0.7 + late));
                        const r = { x: lerp(a.x, b.x, k), y: lerp(a.y, b.y, k), w: lerp(a.w, b.w, k), h: lerp(a.h, b.h, k) };
                        const length = 2 * (r.w + r.h);
                        const drawn = easeOut(span(t, late, 0.26 + late));
                        c.lineWidth = 1.5;
                        c.setLineDash([length * drawn, length]);
                        c.strokeRect(r.x, r.y, r.w, r.h);
                        c.setLineDash([]);
                        if (drawn < 1) continue;
                        for (const [x, y] of [[r.x, r.y], [r.x + r.w, r.y], [r.x, r.y + r.h], [r.x + r.w, r.y + r.h]]) c.fillRect(x - 2.5, y - 2.5, 5, 5);
                        if (i < 12) c.fillText(`${Math.round(r.x)}, ${Math.round(r.y)}`, r.x + 6, r.y - 6);
                    }
                }
            };
        },

        // Library: the page becomes a book and is put on the shelf.
        other(s) {
            root.classList.add('vt-other');
            const lift = { w: Math.min(s.w * 0.44, s.h * 0.52) };
            lift.h = Math.min(lift.w * 1.45, s.h * 0.78);
            const pages = '1px 1px 0 #cfc8b8, 2px 2px 0 #fffaf0, 3px 3px 0 #cfc8b8, 4px 4px 0 #fffaf0, 5px 5px 0 #cfc8b8, 6px 6px 0 #fffaf0, 7px 7px 0 #b9b19f';
            const pose = (r, turn) => ({
                width: `${r.w}px`, height: `${r.h}px`,
                transform: `translate(${r.x}px, ${r.y}px) perspective(1400px) rotateY(${turn}deg)`
            });
            const path = (slot) => [
                { ...pose({ x: 0, y: 0, w: s.w, h: s.h }, 0), boxShadow: '0 0 0 transparent', borderRadius: '0px', easing: 'cubic-bezier(.3,0,.1,1)' },
                { ...pose({ x: (s.w - lift.w) / 2, y: (s.h - lift.h) / 2, ...lift }, -24), boxShadow: `${pages}, 30px 44px 60px rgba(0,0,0,.5)`, borderRadius: '3px', offset: 0.46, easing: 'cubic-bezier(.6,0,.2,1)' },
                { ...pose(slot, 0), boxShadow: `${pages}, 4px 6px 10px rgba(0,0,0,.4)`, borderRadius: '2px', opacity: 1, offset: 0.86 },
                { ...pose(slot, 0), boxShadow: '0 0 0 transparent', borderRadius: '2px', opacity: 0 }
            ];
            const findSlot = () => {
                const card = [...document.querySelectorAll('.cover-card, .shelf .cover')].map(rectOf)
                    .find((r) => r.w && r.y > 0);
                // On a phone the shelf can be below the screen: drop the book down towards it.
                return card && { ...card, y: Math.min(card.y, s.h + 20) };
            };
            const guess = { x: s.w * 0.45, y: s.h * 0.4, w: 150, h: 220 };
            let slot = findSlot();
            const book = s.animate(OLD, path(slot || guess));
            return {
                ms: 1100,
                draw(c, t) {
                    // The shelf fills in after the page loads, so aim once the books are there.
                    if (!slot && t < 0.5 && (slot = findSlot())) book.animation.effect.setKeyframes(path(slot));
                }
            };
        },

        // Cinema: the page is what was on the TV. Then the TV is switched off.
        cinema(s) {
            root.classList.add('vt-cinema');
            const IMG = { w: 1672, h: 941, x: 497, y: 98, sw: 743, sh: 552 };
            const fit = Math.max(s.w / IMG.w, s.h / IMG.h) * 1.018;
            const screen = document.getElementById('screen');
            const tv = screen ? rectOf(screen) : {
                x: s.w / 2 + (IMG.x - IMG.w / 2) * fit, y: s.h / 2 + (IMG.y - IMG.h / 2) * fit,
                w: IMG.sw * fit, h: IMG.sh * fit
            };
            const cx = tv.x + tv.w / 2, cy = tv.y + tv.h / 2;
            const box = { width: `${tv.w}px`, height: `${tv.h}px`, borderRadius: '4% / 6%' };
            const on = `translate(${tv.x}px, ${tv.y}px)`;
            s.cue('main h1', [{ opacity: 0 }, { opacity: 0, offset: 0.8 }, { opacity: 1 }]);
            s.cue('.collection, .tapes', [{ opacity: 0 }, { opacity: 0, offset: 0.8 }, { opacity: 1 }]);
            s.animate(OLD, [
                { width: `${s.w}px`, height: `${s.h}px`, transform: 'translate(0, 0)', borderRadius: '0', filter: 'none', easing: 'cubic-bezier(.5,0,.1,1)' },
                { ...box, transform: on, filter: 'saturate(1.5) contrast(1.15) brightness(.9)', offset: 0.44 },
                { ...box, transform: on, filter: 'saturate(1.5) contrast(1.15) brightness(1)', offset: 0.6, easing: 'cubic-bezier(.7,0,.9,.4)' },
                { ...box, transform: `${on} scale(1.02, .006)`, filter: 'saturate(0) brightness(6)', offset: 0.7, easing: 'cubic-bezier(.4,0,.2,1)' },
                { ...box, transform: `${on} scale(.004, .006)`, filter: 'saturate(0) brightness(8)', offset: 0.8, easing: 'steps(1)' },
                { ...box, transform: `${on} scale(0)`, filter: 'none' }
            ], { transformOrigin: 'center' });
            return {
                ms: 1450,
                draw(c, t) {
                    if (t > 0.3 && t < 0.62) {
                        const k = span(t, 0.36, 0.44);
                        c.save();
                        c.beginPath();
                        c.roundRect(tv.x, tv.y, tv.w, tv.h, tv.w * 0.04);
                        c.clip();
                        c.globalAlpha = 0.3 * k;
                        c.fillStyle = '#000';
                        for (let y = tv.y; y < tv.y + tv.h; y += 4) c.fillRect(tv.x, y, tv.w, 2);
                        const burst = span(t, 0.5, 0.6);
                        const seed = Math.floor(t * 90);
                        c.globalAlpha = 0.2 * k + 0.7 * burst;
                        for (let i = 0; i < 900; i++) {
                            const shade = noise(i + seed * 31) * 255 | 0;
                            c.fillStyle = `rgb(${shade},${shade},${shade})`;
                            c.fillRect(tv.x + noise(i * 3 + seed) * tv.w, tv.y + noise(i * 7 + seed) * tv.h, 26 * noise(i + 2) + 4, 3);
                        }
                        c.restore();
                    }
                    const glow = span(t, 0.62, 0.7) * (1 - span(t, 0.8, 1));
                    if (glow) {
                        const reach = lerp(tv.w * 0.55, 34, span(t, 0.7, 0.8));
                        c.globalAlpha = glow;
                        c.globalCompositeOperation = 'lighter';
                        c.translate(cx, cy);
                        c.scale(1, Math.min(1, 34 / reach));
                        const g = c.createRadialGradient(0, 0, 0, 0, 0, reach);
                        g.addColorStop(0, 'rgba(235,245,255,1)');
                        g.addColorStop(0.18, 'rgba(170,205,255,.6)');
                        g.addColorStop(1, 'rgba(90,130,255,0)');
                        c.fillStyle = g;
                        c.fillRect(-reach, -reach, reach * 2, reach * 2);
                    }
                }
            };
        },

        // Studio: the page turns out to be cloth. It is grabbed by one end and torn off in three strips,
        // and the raw cloth of the room is behind it. No two tears are the same.
        swag(s) {
            const MS = 1000, POSES = 120, FRAY = 46, W = s.full.width, H = s.full.height;
            const tall = H > W, ratio = Math.min(window.devicePixelRatio || 1, 2), seed = 1 + Math.floor(Math.random() * 500);
            // Everything is measured along the tear (u) and across it (v): sideways on a wide screen, up and down on a tall one.
            const L = tall ? H : W, B = tall ? W : H;
            // The first strip is grabbed at the end nearest to what was pressed, and level with it.
            const [near, level] = s.left.press ? (tall ? [...s.left.press].reverse() : s.left.press) : [1, 0.5];
            const fu = near < 0.5 ? -1 : 1, fv = Math.random() < 0.5 ? -1 : 1, middle = clamp(fv < 0 ? 1 - level : level, 0.28, 0.72);
            const screen = (u, v) => { const a = fu < 0 ? L - u : u, b = fv < 0 ? B - v : v; return tall ? [b, a] : [a, b]; };
            /** Something as far to the right and down as this on the screen, in u and v. */
            const offset = (x, y) => (tall ? [y * fu, x * fv] : [x * fu, y * fv]);

            /** One tear, from end to end: straight, as cloth tears, with the odd jump of a few threads. */
            const tear = (from, to, salt) => {
                const R = (n) => noise((seed + salt) * 997 + n), line = [];
                for (let n = 0, u = -120, jump = 0; u < L + 140; n++, u += 5 + R(n + 1300) * 15) {
                    if (R(n) < 0.07) jump += (R(n + 500) - 0.5) * 26;
                    jump *= 0.975;
                    line.push([u, lerp(from, to, u / L) * B + jump + (R(n + 900) - 0.5) * 2.6 + Math.sin(u * 0.011 + seed + salt) * 2.5]);
                }
                return line;
            };
            const at = (line, u) => {
                let i = 1;
                while (i < line.length - 1 && line[i][0] < u) i++;
                const [a, b] = [line[i - 1], line[i]];
                return lerp(a[1], b[1], clamp((u - a[0]) / (b[0] - a[0])));
            };
            const edge = (v) => [[-120, v], [L + 140, v]];
            const thin = tall ? 0.125 : 0.095, high = tear(0.23, middle - thin, 3), low = tear(0.79, middle + thin, 8);

            // When each strip is grabbed, goes, and is gone, in ms. way: the end it is pulled to. lean: how far off straight.
            const strips = [
                { sides: [high, low], grab: 0, go: 80, end: 280, way: -1, lean: 0.1 },
                { sides: [edge(-120), high], grab: 350, go: 400, end: 570, way: 1, lean: 0.13 },
                { sides: [low, edge(B + 120)], grab: 455, go: 505, end: 690, way: 1, lean: -0.11 }
            ].map((strip) => ({ ...strip, shape: [...strip.sides[0], ...[...strip.sides[1]].reverse()] }));

            /** Where a strip is folded back at a moment: a line through (p, q). What has come away is on the side of (nu, nv). */
            const fold = ({ sides, grab, go, end, way, lean }, ms) => {
                if (ms < grab) return null;
                const k = span(ms, go, end), held = Math.min(L, 900) * lerp(0.05, 0.075, span(ms, grab, go));
                const gone = held + Math.pow(k, 1.7) * (L * 1.12 + 60 - held), p = way < 0 ? L - gone : gone, turn = lean * lerp(0.4, 1, k);
                return { p, q: (at(sides[0], p) + at(sides[1], p)) / 2, nu: Math.cos(turn) * -way, nv: Math.sin(turn), done: k === 1 };
            };
            /** Every yank drags the whole page with it, and leaves it hanging crooked. */
            const hang = (ms) => {
                const pull = strips.reduce((sum, { grab, go, way }) => sum + (ms < grab ? 0 : way * 18 * (1 - span(ms, go + 25, go + 60))), 0);
                const torn = strips.filter(({ go }) => ms > go).length;
                return { du: pull + [0, -8, 10, 10][torn], dv: torn ? 5 : 0, turn: [0, -0.006, 0.011, 0.011][torn] };
            };
            const pose = (n) => { const ms = n / POSES * MS; return { folds: strips.map((strip) => fold(strip, ms)), hung: hang(ms) }; };

            /** The part of a shape on one side of a fold. */
            const part = (shape, { p, q, nu, nv }, side) => {
                const deep = ([u, v]) => ((u - p) * nu + (v - q) * nv) * side;
                return shape.flatMap((a, i) => {
                    const b = shape[(i + 1) % shape.length], da = deep(a), db = deep(b), k = da / (da - db);
                    const kept = da >= 0 ? [a] : [];
                    return (da >= 0) === (db >= 0) ? kept : [...kept, [lerp(a[0], b[0], k), lerp(a[1], b[1], k)]];
                });
            };

            // What is left of the page at every moment. Its picture can start a little way off from where this canvas does.
            s.animate(OLD, (x, y) => {
                const round = (v) => Math.round(v * 10) / 10, turned = (tall ? -1 : 1) * fu * fv;
                const path = (shape) => (shape.length < 3 ? '' : `M${shape.map(([u, v]) => { const [a, b] = screen(u, v); return `${round(a + x)} ${round(b + y)}`; }).join('L')}Z`);
                const whole = strips.map(({ shape }) => path(shape));
                return Array.from({ length: POSES + 1 }, (_, n) => {
                    const { folds, hung: { du, dv, turn } } = pose(n), [a, b] = tall ? [dv * fv, du * fu] : [du * fu, dv * fv];
                    const left = strips.map(({ shape }, i) => (!folds[i] ? whole[i] : folds[i].done ? '' : path(part(shape, folds[i], -1)))).join('');
                    return { clipPath: `path("${left || 'M0 0h0v0z'}")`, transform: `translate(${round(a)}px, ${round(b)}px) rotate(${turn * turned}rad)`, transformOrigin: `${x + W / 2}px ${y + H / 2}px`, easing: 'steps(1)' };
                });
            });

            /* The raw back of the page, and its loose threads. */
            const pad = (w, h) => {
                const el = Object.assign(document.createElement('canvas'), { width: Math.ceil(w * ratio), height: Math.ceil(h * ratio) });
                const pen = el.getContext('2d');
                pen.scale(ratio, ratio);
                return [el, pen];
            };
            /** Black cloth, close up: tight threads going over and under each other, every one a little different. */
            const weave = () => {
                const N = 96, STEP = 3, size = N * STEP, el = Object.assign(document.createElement('canvas'), { width: size, height: size });
                const pen = el.getContext('2d'), image = pen.createImageData(size, size), pixels = new Uint32Array(image.data.buffer);
                const grain = Float32Array.from({ length: 4096 }, (_, n) => noise(n) - 0.5);
                const threads = Array.from({ length: N * 2 }, (_, n) => ({ tone: (noise(n * 7 + 1) - 0.5) * 0.24, thick: noise(n * 13 + 1) < 0.12 ? noise(n * 17 + 1) * N : -99 }));
                for (let y = 0; y < size; y++) for (let x = 0; x < size; x++) {
                    const i = (x / STEP) | 0, j = (y / STEP) | 0, up = (i + j) & 1, { tone, thick } = threads[up ? i : N + j];
                    const light = clamp((up ? 0.78 : 0.6) - Math.abs((up ? x : y) % STEP - 1) * 0.28 + tone + grain[(x * 57 + y * 1319) & 4095] * 0.2 + Math.max(0, 1 - Math.abs((up ? j : i) - thick) / 7) * 0.2);
                    pixels[y * size + x] = 0xff000000 | ((4 + 58 * light * light) | 0) * 0x010101;
                }
                pen.putImageData(image, 0, 0);
                return el;
            };
            /** The threads along one side of a tear: short straight ends, and a few long ones pulled out along it.
                side: 1 when they point to where v grows, -1 when they point back. */
            const fringe = (line, side, way, salt) => {
                const vs = line.map((q) => q[1]), from = Math.min(...vs) - FRAY, tallest = Math.max(...vs) + FRAY - from, long = L + 120;
                const R = (n) => noise((seed + salt) * 331 + n * 1.7), wave = (u) => Math.sin(u * 0.031 + salt) * 0.5 + Math.sin(u * 0.083 + salt * 3) * 0.3 + Math.sin(u * 0.19 + salt * 5) * 0.2;
                const kinds = [['#fff', 0.6], ['#e9e9e7', 0.75], ['#c9c9c6', 0.55], ['#f6f6f4', 0.9]].map(([colour, wide]) => ({ colour, wide, path: new Path2D() }));
                const pick = (n) => kinds[(R(n + 600) * 4) | 0].path;
                for (let n = 0, u = -50; u < L + 50; n++, u += 0.8 + R(n) * 1.1) {
                    const v = at(line, u), reach = (3 + R(n + 90) ** 2 * 9) * (1 + wave(u) * 0.7), lean = wave(u * 1.7) * 0.5 + (R(n + 200) - 0.5) * 0.35, path = pick(n);
                    path.moveTo(u, v - side * 2.5);
                    path.lineTo(u + lean * reach, v + side * reach);
                }
                for (let n = 0, u = -40; u < L + 40; n++, u += 3 + R(n + 5) ** 3 * 90) {
                    const v = at(line, u), reach = 5 + R(n + 31) ** 2 * 26, lean = (R(n + 47) - 0.5) * 4, bend = (R(n + 53) - 0.5) * 1.4, path = pick(n + 11);
                    path.moveTo(u, v - side * 2);
                    path.quadraticCurveTo(u + (lean * 0.4 + bend) * reach * 0.5, v + side * reach * 0.75, u + lean * reach * 0.6, v + side * reach);
                }
                for (let n = 0, u = 20; u < L; n++, u += 50 + R(n + 61) * 150) {
                    const v = at(line, u), run = way * (50 + R(n + 67) * 150), off = side * (8 + R(n + 73) * (FRAY - 14)), end = at(line, u + run), path = pick(n + 23);
                    path.moveTo(u, v);
                    path.bezierCurveTo(u + run * 0.3, v + off * 1.1, u + run * 0.6, end + off * 0.2, u + run, end + off);
                }
                const [bare, pen] = pad(long, tallest), [el, ink] = pad(long, tallest);
                pen.translate(60, -from);
                kinds.forEach(({ colour, wide, path }) => { pen.lineWidth = wide; pen.strokeStyle = colour; pen.stroke(path); });
                // They throw one hard shadow on whatever is under them.
                ink.drawImage(bare, ...offset(1, 2.5), long, tallest);
                ink.globalCompositeOperation = 'source-in';
                ink.fillStyle = 'rgba(0, 0, 0, .7)';
                ink.fillRect(0, 0, long, tallest);
                ink.globalCompositeOperation = 'source-over';
                ink.drawImage(bare, 0, 0, long, tallest);
                return (c) => c.drawImage(el, -60, from, long, tallest);
            };

            const trace = (c, shape) => { c.beginPath(); shape.forEach(([u, v]) => c.lineTo(u, v)); c.closePath(); };
            /** Everything on one side of a fold. */
            const half = ({ p, q, nu, nv }, side) => [[-1, 0], [1, 0], [1, side], [-1, side]].map(([a, b]) => [p + (b * nu - a * nv) * 4000, q + (b * nv + a * nu) * 4000]);
            /** Folds whatever is drawn next flat over the line. */
            const flip = (c, { p, q, nu, nv }) => { const k = 2 * (p * nu + q * nv); c.transform(1 - 2 * nu * nu, -2 * nu * nv, -2 * nu * nv, 1 - 2 * nv * nv, k * nu, k * nv); };
            /** The threads that still hold, stretched from the strip to the page just behind the fold. */
            const taut = (c, line, { p, q, nu, nv }, way, salt) => {
                const R = (n) => noise((seed + salt) * 77 + n * 2.3), first = Math.round(p / 5);
                c.beginPath();
                for (let m = -8; m < 60; m++) {
                    const n = first - way * m, u = (n + R(n)) * 5, v = at(line, u), deep = (u - p) * nu + (v - q) * nv;
                    if (deep < 1 || deep > (R(n + 900) < 0.1 ? 60 + R(n + 40) * 130 : 6 + R(n + 300) * 34)) continue;
                    c.moveTo(u, v);
                    c.lineTo(u - 2 * deep * nu, v - 2 * deep * nv);
                }
                c.stroke();
            };

            let cloth, threads;
            return {
                ms: MS,
                strain: strips[0].go,
                steps: POSES,
                prepare(c) {
                    cloth = c.createPattern(weave(), 'repeat');
                    cloth.setTransform(new DOMMatrix().scale(ratio > 1 ? 1 / ratio : 0.75));
                    const [first, above, below] = strips;
                    threads = [[fringe(high, -1, first.way, 1), fringe(low, 1, first.way, 2)], [null, fringe(high, 1, above.way, 3)], [fringe(low, -1, below.way, 4), null]];
                },
                draw(c, t) {
                    const { folds, hung: { du, dv, turn } } = pose(Math.floor(t * POSES));
                    c.scale(s.w / W, s.h / H);
                    if (tall) c.transform(0, 1, 1, 0, 0, 0);
                    c.transform(fu, 0, 0, fv, fu < 0 ? L : 0, fv < 0 ? B : 0);
                    c.translate(L / 2 + du, B / 2 + dv);
                    c.rotate(turn);
                    c.translate(-L / 2, -B / 2);
                    // The torn edges of what still hangs, as far as the first strip has gone.
                    [[1, 1], [2, 0]].forEach(([i, side]) => {
                        if (folds[i]?.done) return;
                        c.save();
                        if (!folds[0].done) { trace(c, half(folds[0], 1)); c.clip(); }
                        if (folds[i]) { trace(c, half(folds[i], -1)); c.clip(); }
                        threads[i][side](c);
                        c.restore();
                    });
                    // What is coming away, folded flat over itself.
                    strips.forEach(({ shape, way }, i) => {
                        const f = folds[i], off = f && !f.done ? part(shape, f, 1) : [];
                        if (off.length < 3) return;
                        c.save();
                        c.translate(...offset(9, 15));
                        flip(c, f);
                        trace(c, off);
                        c.fillStyle = 'rgba(0, 0, 0, .34)';
                        c.fill();
                        c.restore();
                        c.save();
                        flip(c, f);
                        c.save();
                        trace(c, half(f, 1));
                        c.clip();
                        threads[i].forEach((lay) => lay?.(c));
                        c.restore();
                        trace(c, off);
                        c.fillStyle = cloth;
                        c.fill();
                        c.restore();
                        if (i) return;                                          // only the first strip is torn out of whole cloth
                        c.lineWidth = 0.8;
                        [[offset(1, 2.5), 'rgba(0, 0, 0, .6)'], [[0, 0], '#fff']].forEach(([shift, colour]) => {
                            c.save();
                            c.translate(...shift);
                            c.strokeStyle = colour;
                            taut(c, high, f, way, 5);
                            taut(c, low, f, way, 6);
                            c.restore();
                        });
                    });
                }
            };
        },

        // Fly's Gambit: a fly walks a1 to f7, and the board turns over behind it.
        'fly-gambit'(s) {
            const sw = s.w / 8, sh = s.h / 8;
            const route = [[-0.6, 8.4], [0.5, 7.5], [2.2, 6.2], [2.6, 4.4], [4.4, 3.8], [5.5, 1.5]];
            const at = (k) => {
                const p = clamp(k) * (route.length - 1), i = Math.min(route.length - 2, Math.floor(p)), f = p - i;
                const q = [route[Math.max(0, i - 1)], route[i], route[i + 1], route[Math.min(route.length - 1, i + 2)]];
                return [0, 1].map((a) => 0.5 * (2 * q[1][a] + (q[2][a] - q[0][a]) * f
                    + (2 * q[0][a] - 5 * q[1][a] + 4 * q[2][a] - q[3][a]) * f * f
                    + (3 * q[1][a] - q[0][a] - 3 * q[2][a] + q[3][a]) * f * f * f));
            };
            const WALK = 0.74;
            const squares = [];
            for (let y = 0; y < 8; y++) for (let x = 0; x < 8; x++) {
                let near = 99, when = 0;
                for (let i = 0; i <= 60; i++) {
                    const [fx, fy] = at(i / 60), d = Math.hypot(fx - x - 0.5, fy - y - 0.5);
                    if (d < near) { near = d; when = i / 60; }
                }
                squares.push({ x, y, start: Math.min(0.82, when * WALK * 0.82 + near * 0.075) });
            }
            const FLIP = 0.16;
            const frames = [];
            for (let i = 0; i <= 90; i++) {
                const t = i / 90;
                const d = squares.filter((q) => q.start > t)
                    .map((q) => `M${q.x * sw} ${q.y * sh}h${sw + 0.5}v${sh + 0.5}h${-sw - 0.5}z`).join('');
                frames.push({ clipPath: `path("${d || 'M0 0h0v0z'}")`, easing: 'steps(1)' });
            }
            s.animate(OLD, frames);
            return {
                ms: 1350,
                draw(c, t) {
                    for (const q of squares) {
                        const k = span(t, q.start - 0.012, q.start + FLIP);
                        if (!k || k === 1) continue;
                        const wide = Math.abs(Math.cos(k * Math.PI / 2)) * sw;
                        c.fillStyle = (q.x + q.y) % 2 ? '#1F4E9E' : '#F4F8FF';
                        c.fillRect(q.x * sw + (sw - wide) / 2, q.y * sh, wide, sh + 0.5);
                    }
                    const k = span(t, 0, WALK);
                    const [x, y] = at(k), [nx, ny] = at(k + 0.01), [ox, oy] = at(k - 0.01);
                    const size = Math.min(sw, sh) * 0.34, step = Math.sin(t * 95);
                    c.globalAlpha = 1 - span(t, 0.88, 1);
                    c.translate(x * sw, y * sh);
                    c.rotate(Math.atan2((ny - oy) * sh, (nx - ox) * sw) + Math.PI / 2);
                    c.scale(size / 20, size / 20);
                    c.strokeStyle = '#14110f'; c.lineWidth = 2; c.lineCap = 'round';
                    c.beginPath();
                    [-7, 0, 8].forEach((ly, i) => [-1, 1].forEach((side) => {
                        const swing = step * 5 * (i % 2 ? side : -side);
                        c.moveTo(side * 5, ly);
                        c.lineTo(side * 16, ly - 5 + i * 5 + swing);
                        c.lineTo(side * 22, ly - 2 + i * 9 + swing);
                    }));
                    c.stroke();
                    c.fillStyle = '#C98A3A';
                    c.beginPath(); c.ellipse(0, 12, 7.5, 13, 0, 0, 7); c.fill();
                    c.fillStyle = '#5b3413';
                    for (let i = 0; i < 3; i++) c.fillRect(-6.5, 9 + i * 5, 13, 2);
                    c.fillStyle = '#A8672A';
                    c.beginPath(); c.ellipse(0, -5, 7.5, 9, 0, 0, 7); c.fill();
                    c.fillStyle = '#D93A1E';
                    c.beginPath(); c.arc(-5, -15, 4.5, 0, 7); c.arc(5, -15, 4.5, 0, 7); c.fill();
                    c.fillStyle = 'rgba(210, 240, 255, .72)';
                    c.beginPath(); c.ellipse(-7, 12, 5.5, 18, 0.28, 0, 7); c.fill();
                    c.beginPath(); c.ellipse(7, 12, 5.5, 18, -0.28, 0, 7); c.fill();
                }
            };
        }
    };

    /* ---- Leaving: remember where things were for Projects to trace, and what was pressed for Studio to grab ---- */
    let press = null;
    window.addEventListener('pointerdown', (event) => { press = [event.clientX / innerWidth, event.clientY / innerHeight]; }, { capture: true, passive: true });
    window.addEventListener('pageswap', (event) => {
        const to = event.viewTransition && event.activation && roomOf(event.activation.entry.url);
        if (to === 'swag') store.set('vt-left', { press });
        if (to !== 'projects') return;
        const boxes = [];
        for (const el of document.querySelectorAll('h1, h2, h3, p, img, button, input, nav a, .display-text, .cover-card, .tape, main a')) {
            const r = rectOf(el);
            if (r.w < 12 || r.h < 8 || r.y + r.h < 0 || r.y > innerHeight || r.x > innerWidth || r.x + r.w < 0) continue;
            boxes.push(r);
            if (boxes.length === 40) break;
        }
        store.set('vt-left', { boxes });
    });

    /* ---- Arriving ---- */
    window.addEventListener('pagereveal', (event) => {
        const vt = event.viewTransition;
        if (!vt) { opens(0); return; }
        const room = ROOMS[roomOf(location.href)];
        const cameFrom = window.navigation?.activation?.from?.url;
        if (!room || (cameFrom && roomOf(cameFrom) === roomOf(location.href))) { opens(0); vt.skipTransition(); return; }

        const stage = document.createElement('canvas');
        stage.id = 'vt-stage';
        stage.setAttribute('aria-hidden', 'true');
        const scale = Math.min(window.devicePixelRatio || 1, 2);
        const w = innerWidth, h = innerHeight;
        stage.width = w * scale; stage.height = h * scale;
        root.append(stage);

        const queue = [], cues = [];
        const s = {
            w, h, left: store.get('vt-left') || {},
            full: stage.getBoundingClientRect(),                // on a phone the canvas reaches under the browser's own bars
            // Queued: there is nothing to animate until the browser has its picture of both pages.
            animate(pseudo, keyframes, fixed = {}) {
                const job = { pseudo, keyframes: (...from) => (typeof keyframes === 'function' ? keyframes(...from) : keyframes).map((k) => ({ ...fixed, ...k })), animation: null };
                queue.push(job);
                return job;
            },
            cue(selector, keyframes) {
                const el = document.querySelector(selector);
                if (!el) return;
                const name = `vt-cue-${cues.length + 1}`;
                el.style.viewTransitionName = name;
                cues.push(el);
                s.animate(`::view-transition-new(${name})`, keyframes);
            }
        };
        const clean = () => {
            stage.remove();
            root.classList.remove('vt-cinema');
            cues.forEach((el) => { el.style.viewTransitionName = ''; });
        };

        let play;
        try { play = room(s); } catch (error) { console.error(error); clean(); opens(0); vt.skipTransition(); return; }

        // Full length the first time into a room, quicker after that.
        const seen = store.get('vt-seen') || {}, key = roomOf(location.href);
        const ms = play.ms * (seen[key] ? 0.65 : 1);
        store.set('vt-seen', { ...seen, [key]: true });

        const ctx = stage.getContext('2d');
        const paint = (t) => {
            ctx.setTransform(scale, 0, 0, scale, 0, 0);
            ctx.globalAlpha = 1;
            ctx.globalCompositeOperation = 'source-over';
            ctx.clearRect(0, 0, w, h);
            play.draw(ctx, t);
        };
        vt.ready.then(async () => {
            const { e: x, f: y } = new DOMMatrix(getComputedStyle(root, '::view-transition-group(vt-stage)').transform);
            play.prepare?.(ctx);
            for (const job of queue) {
                job.animation = root.animate(job.keyframes(x, y), { pseudoElement: job.pseudo, duration: ms, fill: 'both' });
            }
            const page = queue.find((job) => job.pseudo === OLD).animation, moving = queue.map((job) => job.animation);
            let clock = page;
            // Left to itself the page could be a whole step away from the drawing, whenever a picture falls just between two.
            if (play.steps) {
                page.pause();
                clock = moving[moving.indexOf(page)] = root.animate([], ms);
            }
            const pace = (rate) => { for (const animation of moving) animation.playbackRate = rate; };
            if (window.roomReady) pace((play.strain || 0) * ms / play.ms / HOLD);
            const frame = () => {
                if (!stage.isConnected) return;
                const t = clock.playState === 'finished' ? 1 : clamp((clock.currentTime || 0) / ms);
                try {
                    if (play.steps && t < 1) page.currentTime = (Math.floor(t * play.steps) + 0.5) / play.steps * ms;
                    else if (play.steps) page.finish();
                    paint(t);
                } catch (error) { console.error(error); vt.skipTransition(); return; }
                requestAnimationFrame(frame);
            };
            frame();
            // Until the room is ready the page stands still, or strains: its first moments are spread over the whole wait.
            if (window.roomReady) {
                await Promise.race([window.roomReady, new Promise((go) => setTimeout(go, HOLD))]);
                pace(1);
            }
            opens(ms);
        }).catch(() => { opens(0); vt.skipTransition(); });     // skipped, or something went wrong: the page is simply shown
        vt.finished.then(clean, clean);
    });
})();
