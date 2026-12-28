// About: the words type themselves while the page travels through the places they name.
(() => {
    const TYPING = 18;     // seconds from the first letter to the last
    const DAYS = 7;        // seconds of days and nights going by after that
    const FAST = 9;        // how much quicker rewind and fast-forward run
    const byId = (id) => document.getElementById(id);
    const root = document.documentElement, still = matchMedia('(prefers-reduced-motion: reduce)').matches;
    const text = byId('t'), [written, caret] = text.children;
    const forward = byId('forward'), rewind = byId('rewind'), place = byId('place');
    const clamp = (v, low = 0, high = 1) => Math.min(high, Math.max(low, v));
    const land = Land(byId('land'));

    /* ---- The typing ---- */
    // Plain text, { p: pause }, { x: typed, then deleted }, { go: where the journey turns to }
    const script = [
        "I'm Andrea. ",
        { p: 500 },
        "I grew up in Artegna, ", { x: "a village" }, "a small town in the northeast ", { go: 'wales' }, "of Italy. ",
        { p: 500 },
        "I left for school in Merthyr Tydfil, in Wales, ",
        { p: 6500 }, { go: 'princeton' },
        "then for Princeton, where I wrote my thesis about Italy. ",
        { p: 6500 }, { go: 'bay' },
        "Since then I've worked at Square, Algolia, the Solana Foundation and now Footwork. ",
        { p: 300 },
        "I live in ", { x: "San Francisco" }, "Berkeley. ",
        { p: 500 }, { go: 'evening' },
        "I make clothes, play chess and support Inter. ",
        { p: 600 }, { go: 'days' },
        "My Duolingo streak is over ", { x: "1,000" }, "2,000 days.",
        { p: 300 }
    ];

    // Every keystroke is worked out first, so the tape can run either way.
    const tape = [], cue = {};
    let length = 0, words = '';
    const strike = (ms) => { tape.push([length, words]); length += ms; };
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
        if (part.go) { cue[part.go] = length; continue; }
        for (const letter of part.x || part) { words += letter; strike(keyDelay(letter)); }
        if (!part.x) continue;
        length += 380;
        for (let i = 0; i < part.x.length; i++) { words = words.slice(0, -1); strike(38 + Math.random() * 30); }
        length += 220;
    }
    const typed = length, pace = typed / (TYPING * 1000);
    length += DAYS * 1000 * pace;

    let at = still ? length : 0, speed = still ? 0 : 1, shown = -1, held = false, quiet = 0;

    function show() {
        let low = 0, high = tape.length - 1;
        while (low < high) { const middle = (low + high + 1) >> 1; if (tape[middle][0] <= at) low = middle; else high = middle - 1; }
        if (low !== shown) {
            shown = low;
            written.textContent = tape[low][1];
            quiet = 0;
            // Where a small screen cannot hold it all, stay with the cursor.
            const past = caret.getBoundingClientRect().bottom + 24 - innerHeight;
            if (past > 0) scrollBy(0, past);
        }
        root.classList.toggle('typed', at >= typed);
        root.classList.toggle('waiting', at < typed);
        if (!held) place.value = Math.round(at / length * 1000);
    }
    function run(next) {
        speed = next;
        forward.setAttribute('aria-pressed', String(speed > 1));
        rewind.setAttribute('aria-pressed', String(speed < 0));
        forward.disabled = at >= typed;
        rewind.disabled = at <= 0;
    }
    function wind(passed) {
        if (!speed || held) return;
        at = clamp(at + passed * pace * speed, 0, speed > 1 ? typed : length);
        // Fast-forward hands over to normal speed for the days, so that they never flash by.
        if (speed > 1 && at >= typed) run(1);
        else if (at >= length) run(0);
        else if (at <= 0 && speed < 0) run(1);
        else if (rewind.disabled || forward.disabled !== at >= typed) run(speed);
    }
    forward.addEventListener('click', () => run(speed > 1 ? 1 : FAST));
    rewind.addEventListener('click', () => run(speed < 0 ? 1 : -FAST));
    place.addEventListener('input', () => { held = true; at = place.value / 1000 * length; show(); });
    place.addEventListener('change', () => { held = false; run(at >= length || still ? 0 : 1); });
    // A tap on the words, or the space bar, hurries them along too.
    text.addEventListener('click', () => { if (speed === 1 && at < typed && !String(getSelection())) run(FAST); });
    addEventListener('keydown', (event) => {
        if (speed === 1 && at < typed && document.activeElement === document.body && (event.key === ' ' || event.key === 'ArrowRight')) { event.preventDefault(); run(FAST); }
    });

    /* ---- The journey ---- */
    const TURN = 1200 * pace;
    const starts = [0, cue.wales, cue.princeton, cue.bay];
    const ends = [cue.wales + TURN, cue.princeton + TURN, cue.bay + TURN, cue.days + 1500 * pace];
    // One day over the bay, from sunset to sunset.
    const day = [[0, 'sunset'], [0.1, 'dusk'], [0.22, 'night'], [0.5, 'night'], [0.6, 'dawn'], [0.72, 'day'], [0.86, 'gold'], [1, 'sunset']];
    function dayAt(clock) {
        const t = clock - Math.floor(clock);
        let i = 0;
        while (day[i + 1][0] < t) i++;
        const k = (t - day[i][0]) / (day[i + 1][0] - day[i][0]);
        const sun = t < 0.1 ? 0.03 - t * 2.6 : t > 0.86 ? 0.42 - (t - 0.86) / 0.14 * 0.39 : t > 0.72 ? 1.3 - (t - 0.72) / 0.14 * 0.88 : 9;
        return { hours: [day[i][1], day[i + 1][1], k], sun };
    }
    // The clock: late afternoon until Berkeley, sunset by the last line, then days on end, slower and slower.
    const evening = (cue.days - cue.evening);
    const clockAt = () => at < cue.evening ? 0.86 : at < cue.days ? 0.86 + 0.14 * (at - cue.evening) / evening : 1 + 3 * (1 - (1 - (at - cue.days) / (length - cue.days)) ** 2);

    const first = ['morning', 'rain', 'autumn'], risen = [1, 0, 0, 1];
    let clock = clockAt(), after = 0, look = 0, lookTo = 0, clear = 0, dark = false, top = '';
    function view(time) {
        let k = 0;
        while (k < 3 && at > starts[k + 1]) k++;
        const turn = k ? clamp((at - starts[k]) / TURN) : 1, turning = turn < 1;
        const along = (i) => { const u = clamp((at - starts[i]) / (ends[i] - starts[i])); return i < 3 ? u : 1 - (1 - u) * (1 - u); };
        const now = dayAt(clock), hours = (i) => i < 3 ? [first[i], first[i], 0] : now.hours, here = (i) => k === i ? turn : k === i + 1 && turning ? 1 - turn : 0;
        return {
            a: turning ? k - 1 : k, b: k, turn: turning ? turn : 0, alongA: along(turning ? k - 1 : k), alongB: along(k), hoursA: hours(turning ? k - 1 : k), hoursB: hours(k),
            risen, sun: k < 3 ? 9 : now.sun, rain: here(1), leaves: here(2),
            look, drift: at / pace / 1000 * 1.1 + after * 0.12 + (k === 3 ? clock * 5 : 4.3), time, clear: 0.1 + 0.9 * clear * clear
        };
    }

    let last = 0, wake = true, tinted = 0;
    function frame(now) {
        requestAnimationFrame(frame);
        const passed = now - last, resting = !speed && !held && Math.abs(lookTo - look) < 0.03 && clear >= 1;
        if (passed < (resting ? 95 : 31) || document.hidden) return;
        last = now;
        if (still && resting && !wake) return;
        wake = false;
        const step = Math.min(passed, 100);
        quiet += step;
        wind(step);
        show();
        text.classList.toggle('resting', quiet > 300);
        if (land.PLACES[0].ready) clear = Math.min(1, clear + (still ? 1 : step / 1500));
        // A building that arrives late comes up out of its lawn instead of popping in.
        for (const i of [1, 2]) if (land.PLACES[i].ready) risen[i] = still ? 1 : Math.min(1, risen[i] + step / 900);
        look += (lookTo - look) * (1 - Math.exp(-step / 260));
        // Days never pass quickly enough to flash, however fast the tape runs.
        if (!speed && !held && !still) after += step / 1000;
        const target = clockAt() + (at >= length ? after / 160 : 0), most = step / 1400;
        clock = at < starts[3] || still ? target : clock + clamp(target - clock, -most, most);
        const { ink, warm, top: sky } = land.draw(view(still ? 3 : now / 1000));
        if (dark ? ink > 126 : ink < 116) { dark = !dark; root.classList.toggle('dark', dark); }
        root.classList.toggle('warm', !dark && warm > 24);
        if (now - tinted > 300) {
            tinted = now;
            const tint = `rgb(${sky.map(Math.round).join(',')})`;
            if (tint !== top) document.querySelector('meta[name="theme-color"]').content = top = tint;
        }
        profile();
    }

    // Look around: with the mouse, or by dragging a finger sideways.
    let finger = null;
    addEventListener('pointermove', (event) => {
        if (event.pointerType === 'mouse' && !event.movementX && !event.movementY) return;
        if (event.pointerType === 'mouse') lookTo = still ? 0 : (event.clientX / innerWidth - 0.5) * 10;
        else if (finger !== null) lookTo = clamp((finger - event.clientX) / innerWidth * 26, -10, 10);
    });
    document.documentElement.addEventListener('pointerleave', () => { lookTo = 0; });
    addEventListener('pointerdown', (event) => { if (event.pointerType !== 'mouse' && !event.target.closest('#player')) finger = event.clientX; });
    for (const name of ['pointerup', 'pointercancel']) addEventListener(name, () => { finger = null; if (matchMedia('(hover: none)').matches) lookTo = 0; });

    /* ---- The slider is the outline of the places on the way ---- */
    const outline = ['222221222223322124555679bbcbceedcb9988ac', '56555555555567766688888777cddcccb8a89b82', '5555555555555555555adb565666667666678878', '4455465866a785b76455443332110023622236320455665444'];
    const slide = byId('route').firstElementChild, pen = slide.getContext('2d');
    let ridge = null, drawn = -1;
    function profile() {
        const w = slide.width, h = slide.height;
        if (!ridge) {
            ridge = Array.from({ length: w }, (_, x) => {
                const when = (x + 0.5) / w * length;
                let k = 0;
                while (k < 3 && when > starts[k + 1]) k++;
                const row = outline[k], long = (k < 3 ? starts[k + 1] : length) - starts[k], from = (when - starts[k]) / long * row.length, wide = length / w / long * row.length;
                let sum = 0, n = 0;
                for (let i = Math.max(0, from - wide / 2); i < Math.min(row.length, from + wide / 2 + 0.5); i++) { sum += parseInt(row[i | 0], 16); n++; }
                return Math.round(sum / Math.max(1, n));
            });
        }
        const x = Math.round(at / length * (w - 1));
        if (x === drawn) return;
        drawn = x;
        pen.clearRect(0, 0, w, h);
        for (let i = 0; i < w; i++) {
            pen.fillStyle = i <= x ? '#fff' : 'rgba(255,255,255,0.42)';
            pen.fillRect(i, h - 2 - ridge[i], 1, ridge[i] + 1);
        }
        // The aeroplane
        const y = Math.max(0, h - 9 - Math.max(...ridge.slice(Math.max(0, x - 3), x + 4)));
        pen.fillStyle = '#ffe08a';
        [[0, 1, 1, 2], [0, 2, 7, 1], [2, 0, 1, 5], [3, 1, 1, 3]].forEach(([a, b, c, d]) => pen.fillRect(clamp(x - 3, 0, w - 7) + a, y + b, c, d));
    }

    /* ---- Sizes: whole pixels, and the largest letters that leave the ground in view ---- */
    function fit() {
        const own = window.devicePixelRatio || 1, wide = root.clientWidth, high = innerHeight, phone = wide <= 640;
        const want = phone ? clamp(wide / 195, 1.5, 3) : clamp(Math.min(wide / 720, high / 370), high < 480 ? 1.5 : 2, 8);
        const p = Math.max(1, phone ? Math.floor(want * own + 0.01) : Math.round(want * own)) / own;
        root.style.setProperty('--p', `${p}px`);
        written.textContent = tape[tape.length - 1][1];
        let bottom = 0;
        for (const [face, em, row] of [[18, 25, 29], [14, 20, 23], [12, 17, 20], [10, 14, 16], [8, 11, 13]]) {
            if (phone && face > 10) continue;
            text.style.setProperty('--face', `"Pixel Serif ${face}"`);
            text.style.setProperty('--em', em);
            text.style.setProperty('--row', row);
            bottom = text.getBoundingClientRect().bottom + scrollY;
            if (bottom <= high * (phone ? 0.6 : 0.56)) break;
        }
        root.classList.toggle('small', text.style.getPropertyValue('--em') === '11');
        const w = Math.ceil(wide / p), h = Math.ceil(high / p), canvas = byId('land');
        canvas.style.width = `${w * p}px`;
        canvas.style.height = `${h * p}px`;
        // How far down the words reach by the time each place is left
        const reach = [cue.wales, cue.princeton, cue.bay].map((when) => {
            written.textContent = tape[Math.max(0, tape.findIndex(([time]) => time > when + TURN * 0.6) - 1)][1];
            return (text.getBoundingClientRect().bottom + scrollY) / p;
        });
        land.size(w, h, clamp((bottom + 12 * p) / high, 0.6, 0.78), Math.max(w * 0.87, h * 0.9), reach);
        slide.width = Math.round(slide.clientWidth / p);
        slide.height = Math.round(slide.clientHeight / p);
        ridge = null;
        drawn = shown = -1;
        wake = true;
        show();
    }

    byId('player').hidden = false;
    fit();
    run(speed);
    Promise.all([8, 10, 12, 14, 18].map((face) => document.fonts.load(`20px "Pixel Serif ${face}"`))).then(fit, fit);
    let sizing = 0;
    addEventListener('resize', () => { cancelAnimationFrame(sizing); sizing = requestAnimationFrame(fit); });
    requestAnimationFrame((now) => { last = now - 40; frame(now); });
    // The first place first; the others while it is being flown over.
    (async () => { for (const i of still ? [3, 0, 1, 2] : [0, 1, 2, 3]) { await land.load(i).catch(() => {}); wake = true; } })();
})();
