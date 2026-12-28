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
       Each returns { ms, draw(ctx, t) }, with t running 0..1.
       s.animate(pseudo, keyframes) runs for the whole transition. */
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

        // Studio: the page becomes one blank orange canvas. A blade cuts it three times,
        // the cuts fall open, and the room behind pulls the canvas apart.
        swag(s) {
            const tall = s.h > s.w;
            // x and y are the middle of each cut; long is its length, lean its tilt, bow its curve.
            const CUTS = (tall
                ? [{ x: 0.5, y: 0.46, long: 0.74, lean: 0.05 }, { x: 0.24, y: 0.55, long: 0.56, lean: 0.03 }, { x: 0.77, y: 0.6, long: 0.5, lean: 0.07 }]
                : [{ x: 0.47, y: 0.49, long: 0.8, lean: 0.07 }, { x: 0.3, y: 0.56, long: 0.6, lean: 0.045 }, { x: 0.655, y: 0.45, long: 0.66, lean: 0.09 }]
            ).map((cut, i) => ({ ...cut, bow: [0.012, -0.01, 0.016][i], start: 0.2 + i * 0.075 }));
            const STEPS = 44;
            s.animate(OLD, [{ opacity: 1 }, { opacity: 1 }]);
            let covered = false;

            // The outline of a cut: pointed at both ends, fullest just below the middle.
            const outline = (cut, t) => {
                const blade = easeInOut(span(t, cut.start, cut.start + 0.11));
                if (!blade) return null;
                const relax = easeOut(span(t, cut.start + 0.06, cut.start + 0.34));
                // First the cut rips past the top and bottom of the screen, then it is drawn wide.
                const rip = Math.pow(span(t, 0.54, 0.8), 2);
                const pull = Math.pow(span(t, 0.62, 0.97), 3);
                const length = cut.long * s.h * (1 + rip * 5 + pull * 8);
                const half = 1.1 + relax * Math.min(s.w * (tall ? 0.036 : 0.019), 30) + pull * s.w * 0.95;
                const top = cut.y * s.h - length / 2;
                const left = [], right = [], shade = [], shine = [], cast = [];
                const lip = half * 1.5 * relax;
                for (let n = 0; n <= STEPS; n++) {
                    const u = (n / STEPS) * blade;
                    const middle = cut.x * s.w - ((u - 0.5) * cut.lean * s.h + Math.sin(u * Math.PI) * -cut.bow * s.w) * (1 + rip * 3);
                    const full = Math.pow(Math.sin(Math.PI * Math.pow(n / STEPS, 0.88)), 1.25);
                    const wide = half * full, y = top + u * length;
                    left.push([middle - wide * 0.92, y]);
                    right.push([middle + wide * 1.08, y]);
                    // Everything narrows to nothing at the points, like the cut itself.
                    shade.push([middle - wide * 0.92 - lip * full * 1.7, y]);
                    shine.push([middle + wide * 1.08 + lip * full, y]);
                    cast.push([middle - wide * 0.92 + wide * 1.1, y]);
                }
                return { left, right, shade, shine, cast, relax, pull };
            };
            const line = (c, points) => points.forEach(([x, y], n) => (n ? c.lineTo(x, y) : c.moveTo(x, y)));
            const shape = (c, cut) => {
                c.beginPath();
                line(c, cut.left);
                [...cut.right].reverse().forEach(([x, y]) => c.lineTo(x, y));
                c.closePath();
            };
            // Shading from one line towards another, built from thin layers that pile up at the first.
            const between = (c, from, to, colour, strength) => {
                c.fillStyle = colour;
                c.globalAlpha = strength / 16;
                for (let n = 1; n <= 16; n++) {
                    const k = Math.pow(n / 16, 1.6);
                    c.beginPath();
                    line(c, from);
                    for (let m = to.length - 1; m >= 0; m--) c.lineTo(lerp(from[m][0], to[m][0], k), to[m][1]);
                    c.closePath();
                    c.fill();
                }
                c.globalAlpha = 1;
            };
            return {
                ms: 1600,
                draw(c, t) {
                    c.globalAlpha = easeOut(span(t, 0, 0.17));
                    c.fillStyle = '#FF4F00';
                    c.fillRect(0, 0, s.w, s.h);
                    c.globalAlpha = 1;
                    // The old page goes only once the canvas hides it completely.
                    if (t >= 0.17 && !covered) covered = root.animate([{ opacity: 0 }, { opacity: 0 }], { pseudoElement: OLD, duration: 1, fill: 'forwards' });
                    const cuts = CUTS.map((cut) => outline(cut, t)).filter(Boolean);
                    if (!cuts.length) return;
                    // The canvas curls inward at each cut: one lip in shade, the other catching light.
                    for (const cut of cuts) {
                        between(c, cut.left, cut.shade, '#6E1500', 1.3 * cut.relax);
                        between(c, cut.right, cut.shine, '#FFB07A', 0.8 * cut.relax);
                    }
                    c.globalCompositeOperation = 'destination-out';
                    c.fillStyle = '#000';
                    for (const cut of cuts) { shape(c, cut); c.fill(); }
                    // Drawn behind what is left of the canvas, so its shadow falls only inside the cuts.
                    c.globalCompositeOperation = 'destination-over';
                    for (const cut of cuts) between(c, cut.left, cut.cast, '#000', 1.6 * (1 - clamp(cut.pull * 12)));
                    c.globalCompositeOperation = 'source-over';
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

    /* ---- Leaving: remember where things were, for Projects to trace ---- */
    window.addEventListener('pageswap', (event) => {
        if (!event.viewTransition || !event.activation || roomOf(event.activation.entry.url) !== 'projects') return;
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
            // Queued: there is nothing to animate until the browser has its picture of both pages.
            animate(pseudo, keyframes, fixed = {}) {
                const job = { pseudo, keyframes: keyframes.map((k) => ({ ...fixed, ...k })), animation: null };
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
        vt.ready.then(async () => {
            for (const job of queue) {
                job.animation = root.animate(job.keyframes, { pseudoElement: job.pseudo, duration: ms, fill: 'both' });
                if (window.roomReady) job.animation.pause();
            }
            if (window.roomReady) {
                await Promise.race([window.roomReady, new Promise((go) => setTimeout(go, HOLD))]);
                for (const job of queue) job.animation.play();
            }
            opens(ms);
            const clock = queue.find((job) => job.pseudo === OLD).animation;
            const frame = () => {
                if (!stage.isConnected) return;
                ctx.setTransform(scale, 0, 0, scale, 0, 0);
                ctx.globalAlpha = 1;
                ctx.globalCompositeOperation = 'source-over';
                ctx.clearRect(0, 0, w, h);
                try { play.draw(ctx, clamp((clock.currentTime || 0) / ms)); } catch (error) { console.error(error); vt.skipTransition(); return; }
                requestAnimationFrame(frame);
            };
            frame();
        }).catch(() => opens(0));       // skipped by the browser: the page is simply shown
        vt.finished.then(clean, clean);
    });
})();
