// About: the typed page, its tape controls, and the 1995 desktop around it.
(() => {
    const LENGTH = 20;     // seconds from the first letter to the last
    const FAST = 9;        // how much quicker rewind and fast-forward run
    const byId = (id) => document.getElementById(id);
    const root = document.documentElement;
    const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
    const desktop = byId('desktop'), page = byId('page'), box = byId('box'), task = byId('task');
    const start = byId('start'), menu = byId('menu');

    /* ---- One pixel of 1995, always a whole number of the screen's own pixels ---- */
    const upright = matchMedia('(max-width: 640px) and (orientation: portrait)');
    function measure() {
        const own = window.devicePixelRatio || 1, wide = root.clientWidth, high = innerHeight;
        const want = upright.matches ? Math.min(2, wide / 240, high / 400)
            : Math.max(1.25, Math.min(wide >= 2300 && high >= 1200 ? 3 : 2, wide / 560, high / 300));
        const whole = Math.round(want * own) / own;
        root.style.setProperty('--u', `${Math.abs(whole - want) > want / 5 ? want : whole}px`);
    }
    measure();

    /* ---- The typing ---- */
    const text = byId('t'), sheet = document.querySelector('.sheet');
    const [before, link, after, caret] = text.children;
    const forward = byId('forward'), rewind = byId('rewind'), place = byId('place');
    const pick = (list) => list[Math.floor(Math.random() * list.length)];
    // Plain text, { p: pause }, { x: typed, then deleted }, { a: typed as the link }
    const script = [
        "I'm Andrea. ",
        { p: 500 },
        pick(["I grew up in Artegna, ", "I'm from Artegna, "]),
        { x: "a village" }, "a small town in Friuli, in the northeast of Italy. ",
        { p: 700 },
        "I went to school in Wales, in Merthyr Tydfil, ",
        { x: "and then" }, "then to Princeton, where I studied politics",
        pick([" and wrote a thesis on Italy and the euro. ", ". "]),
        { p: 800 },
        "I worked at Square, then Algolia, ",
        { x: "then spent" }, "then five years at the Solana Foundation running its capital team. ",
        { p: 600 },
        "Now I lead AI at Footwork, a venture firm. I live in Berkeley. ",
        { p: 900 },
        pick(["I'm learning Korean. ", "I'm slowly learning Korean. "]),
        "I play chess. I support Inter. ",
        { p: 400 },
        "In July I ran the San Francisco half marathon in 1:27:49. ",
        { p: 700 },
        "I'm also ", { x: "building" }, { a: "teaching a simulated fruit fly to walk a chessboard" }, ".",
        { p: 300 }
    ];

    // Every keystroke is worked out first, so the tape can run either way.
    const tape = [];
    let length = 0;
    const words = ['', '', ''];
    const strike = (ms) => { tape.push([length, ...words]); length += ms; };
    function keyDelay(letter) {
        let ms = 70 + Math.random() * 90;
        if (letter === ' ') ms += 30;
        if (letter === ',') ms += 140;
        if (letter === '.') ms += 320;
        if (Math.random() < 0.04) ms += 250;
        return ms;
    }
    strike(250);
    for (const part of script) {
        if (part.p) { length += part.p; continue; }
        const slot = part.a ? 1 : words[1] ? 2 : 0;
        for (const letter of part.a || part.x || part) { words[slot] += letter; strike(keyDelay(letter)); }
        if (!part.x) continue;
        length += 380;
        for (let i = 0; i < part.x.length; i++) { words[slot] = words[slot].slice(0, -1); strike(38 + Math.random() * 30); }
        length += 220;
    }
    const pace = length / (LENGTH * 1000);

    let at = still ? length : 0, speed = still ? 0 : 1, shown = -1, held = false, last = 0, quiet = 0;
    let greeted = false;

    function show() {
        let low = 0, high = tape.length - 1;
        while (low < high) { const middle = (low + high + 1) >> 1; if (tape[middle][0] <= at) low = middle; else high = middle - 1; }
        if (low !== shown) {
            shown = low;
            [, before.textContent, link.textContent, after.textContent] = tape[low];
            quiet = 0;
            // Where a small screen cannot hold it all, stay with the cursor.
            const past = caret.getBoundingClientRect().bottom + 12 - sheet.getBoundingClientRect().bottom;
            if (sheet.scrollHeight > sheet.clientHeight + 1 && (past > 0 || speed < 0)) sheet.scrollTop += past;
        }
        if (!held) place.value = Math.round(at / length * 1000);
        place.setAttribute('aria-valuetext', `${Math.round(at / length * 100)}%`);
    }
    function run(next) {
        speed = next;
        forward.setAttribute('aria-pressed', String(speed > 1));
        rewind.setAttribute('aria-pressed', String(speed < 0));
        forward.disabled = at >= length;
        rewind.disabled = at <= 0;
    }
    function tick(now) {
        const passed = Math.min(now - last, 100);
        last = now;
        quiet += passed;
        if (speed && !held && !page.hidden) {
            at = Math.max(0, Math.min(length, at + passed * pace * speed));
            if (at >= length) { run(0); setTimeout(greet, 600); }
            else if (at <= 0 && speed < 0) run(1);
            else if (rewind.disabled) run(speed);
        }
        show();
        text.classList.toggle('resting', quiet > 300);
        requestAnimationFrame(tick);
    }
    forward.addEventListener('click', () => run(speed > 1 ? 1 : FAST));
    rewind.addEventListener('click', () => run(speed < 0 ? 1 : -FAST));
    place.addEventListener('input', () => { held = true; at = place.value / 1000 * length; show(); });
    place.addEventListener('change', () => { held = false; run(at >= length ? 0 : 1); if (!speed) greet(); });
    // A tap on the words, or the space bar, hurries them along too.
    sheet.addEventListener('click', () => { if (speed === 1 && !String(getSelection())) run(FAST); });
    addEventListener('keydown', (event) => {
        if (event.key === 'Escape') return toggleMenu(false);
        if (speed === 1 && document.activeElement === document.body && (event.key === ' ' || event.key === 'ArrowRight')) { event.preventDefault(); run(FAST); }
    });

    // The window is as tall as the finished text, so it never grows while typing.
    function fit() {
        [, before.textContent, link.textContent, after.textContent] = tape[tape.length - 1];
        text.style.minHeight = '';
        // A small screen takes slightly smaller letters before it takes a scrollbar.
        const u = parseFloat(root.style.getPropertyValue('--u'));
        for (let size = upright.matches ? 11.5 : 13; ; size -= 0.25) {
            text.style.setProperty('--type', size);
            if (sheet.scrollHeight <= sheet.clientHeight || (size - 0.25) * u < 15.5) break;
        }
        text.style.minHeight = `${text.offsetHeight}px`;
        shown = -1;
        show();
    }

    /* ---- Windows ---- */
    let top = 1;
    const windows = [page, box];
    function activate(chosen) {
        windows.forEach((one) => one.classList.toggle('active', one === chosen));
        if (chosen) chosen.style.zIndex = ++top;
        task.setAttribute('aria-pressed', String(chosen === page));
    }
    // A window's title bar flies to and from the taskbar, as they did.
    function fly(from, to, then) {
        if (still) return then();
        const bar = document.createElement('div');
        bar.id = 'flying';
        document.body.append(bar);
        const frame = (r) => ({ left: `${r.left}px`, top: `${r.top}px`, width: `${r.width}px`, easing: 'steps(7)' });
        bar.animate([frame(from), frame(to)], { duration: 210 }).finished.finally(() => { bar.remove(); then(); });
    }
    function open(one, from) {
        if (!one.hidden) return activate(one);
        const reveal = () => { one.hidden = false; activate(one); };
        if (!from) return reveal();
        one.hidden = false;
        const place = one.getBoundingClientRect();
        one.hidden = true;
        fly(from.getBoundingClientRect(), place, reveal);
    }
    function close(one) {
        one.hidden = true;
        activate(windows.find((other) => !other.hidden));
    }
    function greet() { if (!greeted && !page.hidden) { greeted = true; open(box); } }

    page.querySelector('.shrink').addEventListener('click', () => {
        const place = page.getBoundingClientRect();
        close(page);
        fly(place, task.getBoundingClientRect(), () => {});
    });
    page.querySelector('.grow').addEventListener('click', (event) => {
        const whole = page.classList.toggle('whole');
        event.currentTarget.setAttribute('aria-label', whole ? 'Restore' : 'Maximize');
        fit();
    });
    page.querySelector('.shut').addEventListener('click', () => { close(page); task.hidden = true; });
    box.querySelector('.shut').addEventListener('click', () => close(box));
    box.querySelector('.ok').addEventListener('click', () => close(box));
    task.addEventListener('click', () => {
        if (page.hidden) open(page, task);
        else if (page.classList.contains('active')) page.querySelector('.shrink').click();
        else activate(page);
    });
    byId('reopen').addEventListener('click', (event) => {
        if (task.hidden) {                      // it was closed: start the page again
            task.hidden = false;
            greeted = false;
            at = still ? length : 0;
            run(still ? 0 : 1);
            open(page, event.currentTarget);
            if (still) greet();
        } else if (page.hidden) open(page, task);
        else if (at >= length && box.hidden) open(box);
        else activate(page);
    });

    // Dragging moves an outline; the window follows when it is let go.
    windows.forEach((one) => {
        one.addEventListener('pointerdown', () => activate(one), true);
        const bar = one.querySelector('.caption');
        bar.addEventListener('dblclick', (event) => { if (one === page && !event.target.closest('button')) page.querySelector('.grow').click(); });
        bar.addEventListener('pointerdown', (event) => {
            if (event.button || event.target.closest('button') || one.classList.contains('whole')) return;
            const from = one.getBoundingClientRect(), room = desktop.getBoundingClientRect();
            const ghost = Object.assign(document.createElement('div'), { id: 'ghost' });
            let left = from.left, high = from.top, moved = false;
            const move = (next) => {
                const x = next.clientX - event.clientX, y = next.clientY - event.clientY;
                if (!moved && Math.hypot(x, y) < 4) return;
                if (!moved) { moved = true; Object.assign(ghost.style, { width: `${from.width}px`, height: `${from.height}px` }); document.body.append(ghost); }
                left = Math.max(60 - from.width, Math.min(room.width - 60, from.left + x));
                high = Math.max(0, Math.min(room.height - bar.offsetHeight, from.top + y));
                Object.assign(ghost.style, { left: `${left}px`, top: `${high}px` });
            };
            const drop = () => {
                removeEventListener('pointermove', move);
                removeEventListener('pointerup', drop);
                removeEventListener('pointercancel', drop);
                ghost.remove();
                if (moved) Object.assign(one.style, { left: `${left}px`, top: `${high}px`, right: 'auto', bottom: 'auto', width: `${from.width}px` });
            };
            addEventListener('pointermove', move);
            addEventListener('pointerup', drop);
            addEventListener('pointercancel', drop);
        });
    });

    /* ---- The Start menu and the clock ---- */
    function toggleMenu(wanted) {
        menu.hidden = !wanted;
        start.setAttribute('aria-expanded', String(wanted));
    }
    start.addEventListener('click', () => toggleMenu(menu.hidden));
    addEventListener('pointerdown', (event) => { if (!menu.hidden && !menu.contains(event.target) && !start.contains(event.target)) toggleMenu(false); });
    addEventListener('pagehide', () => toggleMenu(false));

    const clock = byId('clock');
    const tell = () => { clock.textContent = new Date().toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' }).replace(/\s/g, ' '); };
    tell();
    setInterval(tell, 5000);

    /* ---- Go ---- */
    addEventListener('resize', () => {
        measure();
        windows.forEach((one) => { one.style.left = one.style.top = one.style.right = one.style.bottom = one.style.width = ''; });
        fit();
    });
    fit();
    run(speed);
    if (still) greet();
    requestAnimationFrame((now) => { last = now; tick(now); });
})();
