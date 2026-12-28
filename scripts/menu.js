// Home's menu is a small pawn, made of the same dots as the giant things adrift. Point at it, tap it or tab into it and
// its dots leave to spell the pages; move away and they come back. Underneath, the words are ordinary links.
(() => {
    const header = document.querySelector('.site-header');
    const nav = header.querySelector('.site-links');
    const links = [...nav.querySelectorAll('a')];
    const pawn = header.querySelector('.pawn');
    const greeting = pawn.querySelector('span'); // on phones, the word that folds into the pawn on arrival
    const canvas = header.querySelector('canvas');
    const pen = canvas.getContext('2d');
    const sketch = document.createElement('canvas').getContext('2d', { willReadFrequently: true });
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
    const phone = matchMedia('(max-width: 760px)');

    const [ROWS, LINES] = [72, 36];
    const COUNT = ROWS * LINES;
    const INKS = ['#312c28', '#221e1b', '#12100e', '#030302'];
    const WORDS = '#ff4f00'; // the dots take the colour of the name as they spell the pages
    const body = turnPawn(ROWS, LINES);
    const dots = Array.from({ length: COUNT }, (_, i) => ({
        at: body.subarray(i * 6, i * 6 + 3),
        facing: body.subarray(i * 6 + 3, i * 6 + 6),
        stays: (i % LINES + Math.floor(i / LINES)) % 3 === 0, // enough of the pawn is left behind to go back to
        drifts: Math.random() < 0.05,
        a: Math.random(),
        b: Math.random(),
        x: 0,
        y: 0,
        late: 0
    }));

    let open = true;
    let pinned = false;    // held open by a tap or a click
    let away = 1;          // 0 = every dot in the pawn, 1 = every dot in the words
    let settled = 1;       // 0 = dots, 1 = the real letters
    let arriving = true;
    let home = { x: 0, y: 0, size: 1 };
    let view = { width: 0, height: 0 };
    let timer = 0;
    let frame = 0;
    let last = 0;
    let wiped = false;

    // The pawn, turned as if on a lathe. Each dot gets its place and the way it faces.
    function turnPawn(rows, lines) {
        const outline = [[0, 0], [0.293, 0], [0.315, 0.02], [0.315, 0.055], [0.279, 0.075], [0.27, 0.095], [0.282, 0.11], [0.276, 0.1325],
            [0.2205, 0.17], [0.19, 0.215], [0.152, 0.29], [0.123, 0.38], [0.107, 0.47], [0.1, 0.55], [0.103, 0.6], [0.172, 0.632],
            [0.18, 0.648], [0.165, 0.665], [0.11, 0.682]]; // how far from the middle, how high
        for (let angle = -56; angle < 91; angle += 146 / 11) { // and its head
            const turn = (angle * Math.PI) / 180;
            outline.push([0.165 * Math.cos(turn), 0.835 + 0.165 * Math.sin(turn)]);
        }
        const mix = ([a, b], [c, d], k) => [a + (c - a) * k, b + (d - b) * k];
        const line = [outline[0], ...outline.slice(1).flatMap((to, i) => [mix(outline[i], to, 0.25), mix(outline[i], to, 0.75)]), outline.at(-1)];
        const far = [0];
        line.slice(1).forEach((to, i) => far.push(far[i] + Math.hypot(to[0] - line[i][0], to[1] - line[i][1])));
        const path = Array.from({ length: rows }, (_, j) => {
            const want = (far.at(-1) * (j + 0.5)) / rows;
            const at = far.findIndex((length) => length >= want) - 1;
            return mix(line[at], line[at + 1], (want - far[at]) / (far[at + 1] - far[at]));
        });
        return new Float32Array(path.flatMap(([r, y], j) => {
            const [below, above] = [path[Math.max(0, j - 1)], path[Math.min(rows - 1, j + 1)]];
            const [out, up] = [above[1] - below[1], below[0] - above[0]];
            const steep = Math.hypot(out, up);
            return Array.from({ length: lines }, (_, i) => {
                const turn = (i / lines) * Math.PI * 2 + 2.2 * y; // the lines wind a little on their way up
                const [c, s] = [Math.cos(turn), Math.sin(turn)];
                return [c * r, y - 0.5, s * r, (c * out) / steep, up / steep, (s * out) / steep];
            }).flat();
        }));
    }

    const ease = (k) => k * k * k * (k * (k * 6 - 15) + 10);
    const between = (value, low, high) => Math.min(high, Math.max(low, value));

    // Finds where every travelling dot should stand, by drawing the words out of sight and reading back the ink.
    function aim(elements) {
        const spots = [];
        for (const element of elements) {
            const range = document.createRange();
            range.selectNodeContents(element);
            const box = range.getBoundingClientRect();
            if (!box.width) continue;
            const style = getComputedStyle(element);
            const stretch = parseFloat(style.fontStretch) > 100 ? 'extra-expanded' : 'extra-condensed';
            const word = element.textContent.toUpperCase();
            const font = `900 ${stretch} ${parseFloat(style.fontSize) * 2}px ${style.fontFamily}`;
            sketch.font = font;
            const drawn = sketch.measureText(word);
            const [width, height] = [Math.ceil(box.width * 2), Math.ceil(box.height * 2)];
            Object.assign(sketch.canvas, { width, height });
            sketch.font = font;
            sketch.setTransform(width / drawn.width, 0, 0, 1, 0, 0);
            sketch.fillText(word, 0, height / 2 + (drawn.fontBoundingBoxAscent - drawn.fontBoundingBoxDescent) / 2);
            const { data } = sketch.getImageData(0, 0, width, height);
            for (let i = 3; i < data.length; i += 4) {
                if (data[i] < 140) continue;
                const pixel = (i - 3) / 4;
                spots.push(box.left + (pixel % width) / 2, box.top + Math.floor(pixel / width) / 2);
            }
        }
        if (!spots.length) return;
        const reach = Math.hypot(view.width, phone.matches ? view.height : 0);
        dots.forEach((dot, i) => {
            const spot = Math.floor(((i * 0.6180339887) % 1) * spots.length / 2) * 2;
            [dot.x, dot.y] = [spots[spot], spots[spot + 1]];
            dot.late = between(Math.hypot(dot.x - home.x, dot.y - home.y) / reach * 1.3, 0, 1) * 0.65 + dot.a * 0.35;
        });
    }

    function draw(time) {
        const ratio = canvas.width / view.width;
        pen.setTransform(ratio, 0, 0, ratio, 0, 0);
        // At rest only the pawn's own corner needs wiping.
        if (away || !wiped) pen.clearRect(0, 0, view.width, view.height);
        else pen.clearRect(home.x - home.size * 2, 0, home.size * 4, home.y + home.size);
        wiped = !away;

        const [c, s] = [Math.cos(time * 0.4), Math.sin(time * 0.4)];
        const nod = 0.24 + Math.sin(time * 0.7) * 0.05;
        const lean = 0.1 + Math.sin(time * 0.5) * 0.07;
        const [cn, sn, cl, sl] = [Math.cos(nod), Math.sin(nod), Math.cos(lean), Math.sin(lean)];
        const [homeX, homeY] = [home.x, home.y + Math.sin(time * 0.9) * home.size * 0.025];
        const turn = ([x, y, z]) => {
            const [rx, rz] = [c * x + s * z, c * z - s * x];
            const [ry, depth] = [cn * y - sn * rz, sn * y + cn * rz];
            return [cl * rx - sl * ry, sl * rx + cl * ry, depth];
        };
        const grain = home.size / 92 * (phone.matches ? 1.15 : 1.1);
        const coarse = !phone.matches ? 1.35 : arriving ? 0.75 : 2.3;

        for (const dot of dots) {
            const k = dot.stays && !arriving ? 0 : ease(between(away * 1.7 - dot.late * 0.7, 0, 1));
            if (k === 1 && settled === 1) continue;
            const [fx, fy, fz] = turn(dot.facing);
            const front = between((fz + 0.12) / 0.4, 0, 1);
            if (!k && front < 0.05) continue;
            const [px, py] = turn(dot.at);
            let x = homeX + px * home.size;
            let y = homeY - py * home.size;
            let faint = 1;
            if (dot.drifts && !reducedMotion.matches) { // a few dots never quite hold
                const life = (time * 0.11 + dot.b) % 1;
                x -= Math.pow(life, 1.3) * home.size * (0.35 + dot.a * 0.7);
                y -= Math.sin(life * 5 + dot.b * 9) * home.size * 0.07 * life + life * home.size * 0.16;
                faint = 1 - life;
            }
            if (k) {
                const lift = Math.sin(k * Math.PI);
                const [dx, dy] = [dot.x - x, dot.y - y];
                x += dx * k + lift * ((dot.a - 0.5) * 46 - dy * (dot.b - 0.5) * 0.5);
                y += dy * k + lift * ((dot.b - 0.35) * 54 + dx * (dot.a - 0.5) * 0.12);
            }
            const shade = 1 - between((fx * -0.451 + fy * 0.621 + fz * 0.641 + 0.35) / 1.3, 0, 1);
            const size = (grain * (0.75 + shade * 0.95) * (0.35 + front * 0.65)) * (1 - k) + coarse * k;
            pen.globalAlpha = Math.max(front, k) * faint * (k ? 1 - settled * k : 1);
            pen.fillStyle = k > 0.5 ? WORDS : INKS[Math.min(3, Math.floor(shade * 3 + dot.b * 1.2))];
            pen.fillRect(x - size / 2, y - size / 2, size, size);
        }
        pen.globalAlpha = 1;
    }

    function animate(now) {
        const seconds = Math.min(0.05, (now - last) / 1000);
        last = now;
        if (open) {
            away = Math.min(1, away + seconds / 0.85);
            if (away === 1) settled = Math.min(1, settled + seconds / 0.2);
        } else {
            settled = Math.max(0, settled - seconds / 0.1);
            if (!settled) away = Math.max(0, away - seconds / 0.95);
        }
        header.classList.toggle('is-spelled', open && away === 1);
        if (arriving && !open && !away) {
            arriving = false;
            header.classList.remove('is-arriving');
            header.dispatchEvent(new Event('menuchange'));
        }
        draw(now / 1000);
        frame = requestAnimationFrame(animate);
    }

    function setOpen(next) {
        clearTimeout(timer);
        if (open === next) return;
        open = next;
        if (open) {
            arriving = false;
            header.classList.remove('is-arriving');
            aim(links);
        }
        header.classList.toggle('is-open', open);
        pawn.setAttribute('aria-expanded', String(open));
        header.dispatchEvent(new Event('menuchange'));
        if (reducedMotion.matches) {
            arriving = false;
            away = settled = Number(open);
            header.classList.remove('is-arriving');
            header.classList.toggle('is-spelled', open);
            draw(0);
        }
    }

    const closeSoon = (delay = 420) => {
        clearTimeout(timer);
        timer = setTimeout(() => {
            if (!pinned && !nav.contains(document.activeElement)) setOpen(false);
        }, delay);
    };

    function resize() {
        view = { width: innerWidth, height: phone.matches ? innerHeight : Math.ceil(pawn.getBoundingClientRect().bottom + 60) };
        const ratio = Math.min(devicePixelRatio || 1, 2);
        Object.assign(canvas, { width: Math.round(view.width * ratio), height: Math.round(view.height * ratio) });
        Object.assign(canvas.style, { width: `${view.width}px`, height: `${view.height}px` });
        const box = pawn.getBoundingClientRect();
        home = { x: box.left + box.width / 2, y: box.top + box.height / 2, size: box.height * 0.8 };
        wiped = false;
        aim(arriving && phone.matches ? [greeting] : links);
        header.dispatchEvent(new Event('menuchange'));
        if (reducedMotion.matches) draw(0);
    }

    function updateMotion() {
        cancelAnimationFrame(frame);
        if (reducedMotion.matches) return draw(0);
        if (document.hidden) return;
        last = performance.now();
        frame = requestAnimationFrame(animate);
    }

    for (const area of [pawn, nav]) {
        area.addEventListener('pointerenter', (event) => { if (event.pointerType === 'mouse') setOpen(true); });
        area.addEventListener('pointerleave', (event) => { if (event.pointerType === 'mouse') closeSoon(); });
    }
    pawn.addEventListener('click', () => {
        pinned = !(pinned && open);
        setOpen(pinned);
    });
    nav.addEventListener('focusin', (event) => { if (event.target.matches(':focus-visible')) setOpen(true); });
    nav.addEventListener('focusout', () => closeSoon(120));
    document.addEventListener('pointerdown', (event) => {
        if (!open || event.target.closest('.site-links a, .pawn')) return;
        pinned = false;
        setOpen(false);
    });
    document.addEventListener('keydown', (event) => {
        if (event.key !== 'Escape' || !open) return;
        if (nav.contains(document.activeElement)) pawn.focus();
        pinned = false;
        setOpen(false);
    });

    addEventListener('resize', resize, { passive: true });
    addEventListener('pageshow', (event) => { if (event.persisted) { pinned = false; setOpen(false); } });
    document.addEventListener('visibilitychange', updateMotion);
    reducedMotion.addEventListener('change', updateMotion);

    // On arrival the words are simply there. A moment later they fold into the pawn, which is how it explains itself.
    header.classList.add('is-arriving', 'is-spelled');
    document.fonts.ready.then(() => {
        resize();
        updateMotion();
        closeSoon(2400);
    });
})();
