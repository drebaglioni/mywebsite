/* Studio: every garment is a bar of its own cloth, and its colours lie side by side in that bar. One bar slams open
   and the garment stands whole on a flat wall, with its other colours as strips of cloth beside it.
   Down is another garment. Across is another colour of the same one: a strip sweeps over it, and nothing else moves.
   Shut cloth says what it is: the garment's name along a bar, the colour's down a strip. All of it can be pressed.
   Left alone, the pile riffles, to show that there is more in it.
   Labels are sewn into seams, so one sticks out of the edge of every wall. Pressing it asks which label somebody wants.
   The one that is picked goes into the seam of every garment, and onto the waitlist.
   Needs scripts/letters.js (the lettering) and data/swag.json (the garments, and the colour of each wall). */
(async () => {
    'use strict';

    const EMAIL = 'aristotlecheckmate@gmail.com';          // only for somebody whose place on the waitlist could not be saved
    const SLAM = 360;                           // ms for one move
    const FALL = 'cubic-bezier(0.5, 0, 0.88, 0.5)';     // gathers speed, then stops dead
    const LIFT = 14;                            // px that cloth opens by when it is pointed at
    const SEAM = { wide: 210, tall: 124 };     // the most room a label in the seam may take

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
        return { svg, fit, text };
    };

    // ------------------------------------------------------------ the garments

    const { menu: night, waitlist, pieces, labels } = await fetch('data/swag.json?v=20270211').then((r) => r.json());
    const paint = (el, { wall, ink }) => { el.style.setProperty('--wall', wall); el.style.setProperty('--ink', ink); };
    paint(menu, night);
    document.documentElement.style.setProperty('--night', night.wall);

    /** Black or white, whichever is easier to read on a cloth. */
    const thread = (colour) => {
        const [r, g, b] = [1, 3, 5].map((i) => { const v = parseInt(colour.slice(i, i + 2), 16) / 255; return v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; });
        return 0.2126 * r + 0.7152 * g + 0.0722 * b > 0.18 ? '#000' : '#fff';
    };

    /** Gives el the cloth of a garment. */
    const dress = (el, colour) => {
        el.style.setProperty('--thread', thread(colour.cloth.colour));
        el.style.setProperty('--dye', colour.cloth.colour);
        el.style.setProperty('--cloth', `url("${new URL(colour.cloth.image, document.baseURI)}")`);
    };

    /** How far right the garment reaches in its top share of the picture, as a share of its width. Its mid is where its weight
        is, and how wide the cloth runs there. */
    const outline = (img) => {
        const w = 60, h = 60, pen = Object.assign(document.createElement('canvas'), { width: w, height: h }).getContext('2d', { willReadFrequently: true });
        pen.drawImage(img, 0, 0, w, h);
        const { data } = pen.getImageData(0, 0, w, h), reach = [], solid = (x, y) => data[(y * w + x) * 4 + 3] > 40;
        let n = 0, sx = 0, sy = 0;
        for (let y = 0, most = 0; y < h; y++) {
            for (let x = w - 1; x >= 0; x--) if (solid(x, y)) { most = Math.max(most, (x + 1) / w); n++; sx += x + 0.5; sy += y + 0.5; }
            reach.push(most);
        }
        const x = sx / n, runs = (y) => {
            let half = w;
            for (let row = Math.round(y - h * 0.19); row < y + h * 0.19; row++) for (const way of [-1, 1]) {
                let far = 0;
                while (far < w && solid(Math.floor(x) + way * far, row)) far++;
                half = Math.min(half, far);
            }
            return half;
        };
        // Higher up if there is a hole in it, as in the back of a cap.
        let y = sy / n, half = runs(y);
        for (let up = y - 1; half < w * 0.3 && up > y - h * 0.25; up--) if (runs(up) > half) { half = runs(up); y = up; }
        return Object.assign((share) => reach[clamp(Math.floor(share * h), 0, h - 1)], { mid: { x: x / w, y: y / h, wide: 2 * half / w } });
    };

    /** The waitlist: a slab on top of everything, in the colours of what it is for, with room for one address. */
    const sheet = (() => {
        const big = ['Waitlist', 'On the list'].map(lettering), join = lettering('Join'), title = make('h2', { id: 'wait-title' }), note = make('p', { id: 'wait-note' });
        const input = make('input', { type: 'email', name: 'email', required: true, maxLength: 254, autocomplete: 'email', placeholder: 'you@example.com' });
        input.setAttribute('aria-label', 'Your email');
        input.setAttribute('aria-describedby', 'wait-note');
        const send = make('button', { className: 'cell' }, join.svg, make('span', { className: 'visually-hidden', textContent: 'Join' })), shut = make('button', { type: 'button', className: 'shut', textContent: 'Close' });
        note.setAttribute('role', 'status');
        const form = make('form', { id: 'wait-form' }, input), el = make('dialog', { id: 'wait' }, title, shut, make('div', { className: 'big' }, ...big.map(({ svg }) => svg)), form, note, send);
        send.setAttribute('form', 'wait-form');
        el.setAttribute('aria-labelledby', 'wait-title');
        document.body.append(el);
        let what = null, back = null;
        /** Draws the words again for the width there is. on: whether this address is on the list now. */
        const draw = (on) => {
            const width = Math.min(420, innerWidth - 24) - 2 * 22;
            big.forEach(({ svg, fit }, i) => { fit(0, 0, width, 60); svg.style.display = i === +on ? '' : 'none'; });
            join.fit(22, 17, Math.round(window.blockWidth('Join', 26)), 26);
            form.hidden = send.hidden = on;
        };
        const ask = (name, colour, from) => {
            back = from;
            what = { piece: name, colour: colour.name, ...(picked && { label: picked.name }) };
            paint(el, colour);
            dress(el, colour);
            title.textContent = `${name}, ${colour.name.toLowerCase()}${picked ? `, with the ${picked.name} label` : ''}`;
            note.textContent = 'One email when you can buy it. Nothing else.';
            draw(false);
            send.disabled = false;
            el.showModal();
            input.focus();
        };
        form.addEventListener('submit', async (e) => {
            e.preventDefault();
            if (send.disabled) return;
            const mine = what, email = input.value.trim();
            send.disabled = true;
            note.textContent = 'Saving…';
            const saved = await fetch(waitlist.url, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', apikey: waitlist.key },
                body: JSON.stringify({ email, ...mine }),
                signal: AbortSignal.timeout?.(12000)
            }).then((answer) => answer.ok, () => false);
            if (what !== mine) return;                                          // shut, or opened for something else, in the meantime
            send.disabled = false;
            if (saved) {
                draw(true);
                note.textContent = `One email to ${email} when you can buy it. Nothing else.`;
                shut.focus();
            } else {
                const letter = make('a', { textContent: 'email me', href: `mailto:${EMAIL}?subject=${encodeURIComponent(`Waitlist: ${title.textContent}`)}` });
                note.replaceChildren('That didn’t save. Try again, or ', letter, '.');
            }
        });
        shut.addEventListener('click', () => el.close());
        el.addEventListener('click', (e) => { if (e.target === el) el.close(); });      // the dark around it
        el.addEventListener('close', () => { what = null; if (!back) document.activeElement?.blur(); listen(); });
        return { el, ask };
    })();

    const rows = pieces.map((piece) => {
        const { order } = piece;
        piece.stands = (order?.open ? order.price : order?.shut) ?? '';
        const slabs = piece.colours.map((colour) => {
            const title = `${piece.name}, ${colour.name.toLowerCase()}`;
            const alt = `${colour.name} ${piece.what}${piece.says ? ` that says “${piece.says}”` : ''}`;
            const name = lettering(piece.name);
            const sides = [colour.front, colour.back].filter(Boolean).map((side, i) => ({
                ratio: side.size[0] / side.size[1],
                img: make('img', { src: side.image, alt: i ? `${alt}, back` : alt, draggable: false })
            }));
            const seam = make('button', { type: 'button', className: 'seam' });
            const garment = make('div', { className: 'garment' }, sides[0].img, sides[1] && make('div', { className: 'cover' }, sides[1].img));
            const turn = sides[1] && make('button', { type: 'button', className: 'turn', textContent: 'Back' });
            const facts = make('p', { className: 'facts' });
            // Orders are taken only when the garment is open for them and this colour has somewhere to pay. See README-studio-orders.md.
            const pay = order?.open && /^https:\/\//.test(colour.order ?? '') && colour.order;
            // Pointed at, a garment is covered by its own cloth, and that says what can be done about it. A finger has to tap it
            // for that, and once more to go on, so there it is written under the facts as well.
            const waits = !pay && order?.waitlist !== false && waitlist?.url, does = pay ? 'Order' : waits && 'Waitlist';
            const mark = lettering((!pay && order?.shut) || does || ''), join = waits && order.shut && make('span', { className: 'join', textContent: 'Join the waitlist' });
            const says = (pay ? [order.price, does] : [order?.shut, join ? join.textContent : does]).filter(Boolean);
            const act = (el, keyed) => { if (waits) { buy.show(false); sheet.ask(piece.name, colour, keyed && el); } };
            const buy = order && make(pay ? 'a' : waits ? 'button' : 'div', { className: 'buy', draggable: false }, make('span', { className: 'visually-hidden', textContent: says.join(', ') }), make('span', { className: 'sheet', ariaHidden: 'true' }, mark.svg, join));
            if (buy) {
                if (pay) buy.href = pay; else if (waits) buy.type = 'button';
                let from = null;
                buy.show = (on) => { buy.classList.toggle('is-shown', on); from = null; };
                // Not because the garment opened under a mouse that lay there, and not for one that only brushes past.
                buy.addEventListener('pointermove', (e) => {
                    if (e.pointerType !== 'mouse' || e.buttons || running.length) return;
                    from ??= [e.clientX, e.clientY];
                    if (Math.hypot(e.clientX - from[0], e.clientY - from[1]) > 24) buy.classList.add('is-shown');
                });
                buy.addEventListener('pointerleave', (e) => { if (e.pointerType === 'mouse') buy.show(false); });
                buy.addEventListener('focus', () => open(false));
                buy.addEventListener('click', (e) => {
                    const keyed = e.isTrusted && !e.detail;
                    if (keyed || buy.classList.contains('is-shown')) { act(buy, keyed); return; }
                    e.preventDefault();
                    buy.classList.add('is-shown');
                });
            }
            const link = does && make(pay ? 'a' : 'button', { className: 'turn does', textContent: does });
            if (pay) link.href = pay;
            else if (link) { link.type = 'button'; link.addEventListener('click', (e) => act(link, e.isTrusted && !e.detail)); }
            // The plain details are tucked away. They come up on the same cloth when they are asked for.
            const more = piece.facts.length > 0 && make('button', { type: 'button', className: 'turn more', textContent: 'Details' });
            const told = more && make('p', { className: 'told' }), tell = more && make('div', { className: 'tell' }, make('div', { className: 'sheet' }, told));
            const open = (on) => {
                if (!more) return;
                if (on) buy?.show(false);                                       // never both at once
                tell.classList.toggle('is-shown', on);
                more.setAttribute('aria-expanded', String(on));
            };
            if (more) {
                told.append(...piece.facts.map((fact) => make('span', { textContent: fact })));
                more.addEventListener('click', () => open(!tell.classList.contains('is-shown')));
                tell.addEventListener('click', () => open(false));
                open(false);
            }
            const links = make('div', { className: 'links' }, more, link, turn);
            const line = make('p', { className: 'line', textContent: piece.line ?? '' });
            const still = make('div', { className: 'still' }, name.svg, garment, buy, tell, line, facts, links, seam);
            const inside = make('div', { className: 'in' }, still);
            const opener = make('button', { type: 'button', className: 'opener' });
            opener.setAttribute('aria-label', title);
            // What the cloth says. A garment that comes in one colour has no strips to name.
            const tag = lettering(piece.name), hues = piece.colours.length > 1 ? [lettering(colour.name), lettering(colour.name)] : [];
            tag.svg.classList.add('tag');
            for (const { svg } of hues) svg.classList.add('hue');
            const el = make('section', { className: 'garment-slab' }, tag.svg, hues[0]?.svg, inside, opener);
            el.setAttribute('aria-label', title);
            el.tabIndex = -1;
            const strip = make('div', { className: 'strip' }, hues[1]?.svg);
            paint(el, colour);
            dress(el, colour);
            dress(strip, colour);
            garment.classList.toggle('can-turn', !!turn && !buy);
            /** Lays the cloth over the side that shows. */
            const wear = () => {
                const side = sides[+el.classList.contains('is-turned')], { box, reach } = side;
                if (!box) return;
                const { x, y, wide } = reach.mid ?? { x: 0.5, y: 0.55, wide: 0.6 }, width = Math.round(box.width * Math.min(0.56, wide * 0.84));
                const high = Math.round(width / window.blockWidth('Sold out', 1) * 1.5), size = Math.max(14, Math.round(high * 0.36)), gap = Math.round(size * 1.1);
                const left = Math.round(box.width * x - width / 2), top = Math.round(box.height * y - (high + (join ? gap + size : 0)) / 2);
                for (const over of [buy, tell]) if (over) {
                    px(over, box);
                    over.style.setProperty('--shape', `url("${new URL(side.img.src, document.baseURI)}")`);
                }
                if (more) {
                    told.style.fontSize = `${Math.max(14, Math.round(high * 0.44))}px`;
                    px(told, { left: box.width * x - told.offsetWidth / 2, top: box.height * y - told.offsetHeight / 2 });
                }
                if (!buy) return;
                mark.fit(left, top, width, high);
                if (join) { px(join, { left, top: top + high + gap }); join.style.fontSize = `${size}px`; }
            };
            const face = (back) => {
                if (!turn) return;
                el.classList.toggle('is-turned', back);
                wear();
                turn.textContent = back ? 'Front' : 'Back';
                sides.forEach(({ img }, i) => img.setAttribute('aria-hidden', String(!!i !== back)));
            };
            const flip = () => { pace(SLAM * 0.8); face(!el.classList.contains('is-turned')); };
            face(false);
            turn?.addEventListener('click', flip);
            if (!buy) garment.addEventListener('click', flip);
            return { title, colour: colour.name, name, tag, hues, sides, seam, ratio: Math.max(...sides.map((side) => side.ratio)), cloth: colour.cloth.image, tall: colour.front.size[1], garment, line, facts, buy, wear, open, links, still, inside, opener, el, strip, face };
        });
        const el = make('div', { className: 'row' }, ...slabs.map((slab) => slab.el), ...slabs.map((slab) => slab.strip));
        el.setAttribute('role', 'group');
        el.setAttribute('aria-label', piece.name);
        // at: the colour that shows. base and doors: which colour a sweep starts from, and how many strips it takes along.
        return { piece, slabs, el, at: 0, base: 0, doors: 0 };
    });
    stage.append(...rows.map((row) => row.el));
    const words = [...links.children].map((a) => { const word = lettering(a.textContent); a.setAttribute('aria-label', a.textContent); a.replaceChildren(word.svg); return { a, fit: word.fit }; });

    // ------------------------------------------------------------ the labels

    const garments = rows.flatMap((row) => row.slabs), picture = (name, more) => make('img', { ...more, src: `assets/images/studio/labels/${name}.webp`, alt: '', draggable: false });
    const asks = make('p'), [none, back, shut] = ['No label', 'Back', 'Close'].map((textContent) => make('button', { type: 'button', textContent }));
    const choice = (one, pic) => {
        const el = make('button', { type: 'button', className: 'choice' }, pic);
        el.setAttribute('aria-label', one.name);
        return { one, el, pic };
    };
    // The chess pieces share one place among the labels, and open into a set of their own, where there is cloth for their long stitches.
    const chess = labels.find((one) => one.pieces);
    const choices = labels.map((one) => choice(one, one === chess ? make('span', { className: 'set' }, ...chess.pieces.map(({ id }) => picture(id)))
        : one.asleep ? make('span', { className: 'dozes' }, picture(one.id), picture(one.asleep), picture('buttons')) : picture(one.id)));
    const set = choices.find(({ one }) => one === chess).el;
    const men = chess.pieces.map((one) => {
        const img = picture(`${one.id}-stitched`, { loading: 'lazy' });
        img.style.width = `${one.wide * 100}%`;
        return choice(one, img);
    });
    const views = make('div', { className: 'views' }, make('div', { className: 'choices' }, ...choices.map(({ el }) => el)), make('div', { className: 'choices men' }, ...men.map(({ el }) => el)));
    const picker = make('dialog', { id: 'picker' }, make('header', {}, asks, none, back, shut), views);
    picker.setAttribute('aria-label', 'Pick a label');
    picker.style.setProperty('--cloth', `url("${new URL('assets/images/studio/labels/felt.webp', document.baseURI)}")`);
    document.body.append(picker);

    let picked = null;                          // the label somebody wants
    let among = false;                          // whether the chess pieces are what is being shown
    let big = null, soon = 0;                   // the label that has grown, to be seen properly
    /** Lets one label grow where it is, as far as the popup has room for it. held: by a finger, which then has to press again. */
    const grow = (to, held = false) => {
        clearTimeout(soon);
        asks.textContent = held ? 'Tap again to pick it' : 'Pick a label';
        views.classList.toggle('is-held', held);
        if (to === big) return;
        big?.el.classList.remove('is-big');
        big = to;
        views.classList.toggle('has-big', !!to);
        if (!to) return;
        const { el, pic } = to, room = picker.getBoundingClientRect(), roof = views.getBoundingClientRect().top - 14, cell = el.getBoundingClientRect(), man = men.includes(to);
        // What shows of the picture, and how far under it the label drops that falls asleep.
        const shape = pic.naturalWidth ? pic.naturalWidth / pic.naturalHeight : pic.offsetWidth / pic.offsetHeight;
        const box = Math.min(pic.offsetWidth, pic.offsetHeight * shape), w = box, h = box / shape, drop = to.one.asleep ? h * 1.06 : 0;
        const size = Math.min(man ? 2.4 : 3, (man ? Math.min(380, room.width * 0.85, (room.bottom - roof) * 0.9) : Math.min(300, room.width * 0.8, (room.bottom - roof) * 0.7)) / Math.max(w, h + drop * 0.5));
        const x = cell.left + pic.offsetLeft + pic.offsetWidth / 2, y = cell.top + pic.offsetTop + pic.offsetHeight / 2, rim = 14;
        const keep = (at, half, more, from, until) => clamp(at, from + rim + half, Math.max(from + rim + half, until - rim - half - more));
        pic.style.setProperty('--x', `${keep(x, w * size / 2, 0, room.left, room.right) - x}px`);
        pic.style.setProperty('--y', `${keep(y, h * size / 2, drop * size, roof, room.bottom) - y}px`);
        pic.style.setProperty('--size', size);
        el.classList.add('is-big');
    };
    const later = (to, ms) => { clearTimeout(soon); soon = setTimeout(() => grow(to), ms); };
    /** The small pictures do for the first look. The large ones take their place as soon as they are there. */
    const sharpen = () => {
        for (const { one, pic } of choices) if (one !== chess) for (const img of pic.matches('img') ? [pic] : pic.children) {
            const large = make('img', { src: img.src.replace(/(-large)?\.webp$/, '-large.webp') });
            if (img.src !== large.src) large.decode().then(() => { img.src = large.src; }, () => {});
        }
    };
    const pick = (one) => {
        picked = one;
        for (const choice of [...choices, ...men]) choice.el.setAttribute('aria-pressed', String(choice.one === one));
        set.setAttribute('aria-pressed', String(chess.pieces.includes(one)));
        for (const { seam } of garments) {
            seam.setAttribute('aria-label', one ? `Label: ${one.name}. Change it` : 'Pick a label');
            seam.replaceChildren(one ? picture(`${one.id}-large`) : picture('pick'));
        }
        try { if (one) sessionStorage.setItem('label', one.id); else sessionStorage.removeItem('label'); } catch { /* it is only forgotten */ }
    };
    let kept = null;
    try { kept = sessionStorage.getItem('label'); } catch { /* nothing kept */ }
    pick([...labels.filter((one) => one !== chess), ...chess.pieces].find(({ id }) => id === kept) || null);
    /** Shows all the labels, or only the chess pieces. */
    const look = (at) => {
        among = at;
        picker.classList.toggle('is-chess', among);
        none.hidden = among || !picked;
        back.hidden = !among;
        grow(null);
    };

    // ------------------------------------------------------------ measuring

    // bar: the menu's own. lid: a shut garment next to the open one. sill: one that is further off, just an edge of its cloth.
    // slit: a colour that is shut. rest: what stays in view beside the open menu.
    // edge: how far in from the left every name stands.
    let tall = false, bar = 0, lid = 0, sill = 0, slit = 0, rest = 0, across = 0, down = 0, edge = 0;
    /** How high each bar stands while this row is open. What they leave is the open row's own. */
    const bars = (open) => rows.map((_, i) => (i === open ? 0 : Math.abs(i - open) === 1 ? lid : sill));

    /** The label in the seam, where the wall ends: how far down, or how far up, and the box it has to fit. */
    const sew = ({ seam }, W, at, [width, height]) => { px(seam, { ...at, right: across - W }); seam.style.setProperty('--wide', `${width}px`); seam.style.setProperty('--high', `${height}px`); };

    /** One garment on a wide screen: its name from top to bottom, the garment beside it, the words top right. */
    const layWide = ({ piece, slabs }, W, H) => {
        const linked = slabs[0].links.offsetWidth, column = Math.max(150, linked), factsLeft = W - edge - column;      // a column for the words
        for (const { line, facts } of slabs) { px(line, { width: column }); facts.textContent = piece.stands; }
        const pad = Math.round(clamp(H * 0.05, 14, 48)), above = piece.line ? slabs[0].line.offsetHeight + 9 : 0, under = edge - 4 + above + slabs[0].facts.offsetHeight + 12;
        const factsEnd = under + (linked ? 34 : 4), sides = slabs.flatMap((slab) => slab.sides);
        // The label is sewn in at the foot of the wall, well away from the words.
        const low = Math.round(clamp(H * 0.045, 10, 30)), seamHigh = Math.round(Math.min(SEAM.wide * 0.9, H - low - factsEnd - 24)), seamWide = Math.round(Math.min(W * 0.16, SEAM.wide, seamHigh * 1.39));
        // The biggest garment that clears the words, with room for a name.
        let height = H - 2 * pad, wide, name, from, to;
        for (;; height *= 0.985) {
            wide = Math.max(...slabs.map((slab) => slab.ratio)) * height;
            const top = (H - height) / 2;
            // Measured from the middle of the garment, so every colour of it, front and back, clears the words.
            const reach = Math.max(...sides.map((side) => (side.reach((factsEnd - top) / height) - 0.5) * side.ratio * height));
            const whole = Math.max(...sides.map((side) => (side.reach((H - low - top) / height) - 0.5) * side.ratio * height));
            to = Math.min(W - pad * 0.7 - wide / 2, factsLeft - 22 - reach, W - seamWide - 24 - whole);
            name = Math.min(W * 0.36, to - wide / 2 - pad * 0.8 - edge);
            if (name >= W * 0.22 || height < H * 0.45) break;
        }
        from = edge + name + pad * 0.8 + wide / 2;
        const middle = Math.round(clamp((edge + name + W) / 2, from, Math.max(from, to)));
        for (const slab of slabs) {
            px(slab.line, { left: factsLeft, top: edge - 4 });
            px(slab.facts, { left: factsLeft, top: edge - 4 + above });
            px(slab.links, { left: factsLeft, top: under });
            sew(slab, W, { bottom: down - H + low }, [seamWide, seamHigh]);
            slab.name.fit(edge, 0, Math.round(name), H);
            hang(slab, middle, H / 2, height, Math.ceil(wide), 0, H);
        }
    };

    /** One garment on a tall screen: its name across the top, the words along the bottom. */
    const layTall = ({ piece, slabs }, W, H) => {
        const pad = edge, gap = edge, { facts } = slabs[0];
        for (const { line } of slabs) px(line, { width: W - 2 * pad });
        facts.textContent = piece.stands;
        const written = facts.textContent, below = pad + facts.offsetHeight - 4, foot = below + (piece.line ? slabs[0].line.offsetHeight + 5 : 0);
        // As wide as the wall lets it be. The name takes whatever height is left over.
        const wide = W - 16, size = (slab) => wide / Math.max(...slabs.map((other) => other.ratio).filter((ratio) => Math.abs(ratio - slab.ratio) < 0.05));
        const name = Math.round(clamp(H - foot - gap - 28 - Math.max(...slabs.map(size)), Math.max(56, H * 0.2), H * 0.34));
        const top = gap + name + 14, end = H - foot - 10, seamWide = Math.round(Math.min(W * 0.31, SEAM.tall)), seamHigh = Math.round(seamWide * 0.8);
        for (const slab of slabs) {
            slab.facts.textContent = written;
            px(slab.line, { left: pad, top: H - foot });
            px(slab.facts, { left: pad, top: H - below });
            px(slab.links, { left: W - pad - slab.links.offsetWidth, top: H - pad - 15 });
            slab.name.fit(gap, gap, W - 2 * gap, name);
            sew(slab, W, { top }, [seamWide, seamHigh]);
            // It hangs in the middle if it clears the label there. If not it hangs lower, and then it gets smaller.
            const clears = (y, height) => slab.sides.every((side) => W / 2 + (side.reach((top + seamHigh + 4 - y + height / 2) / height) - 0.5) * side.ratio * height < W - seamWide - 4);
            let height = Math.min(end - top, size(slab)), y = (top + end) / 2;
            while (!clears(y, height) && height > (end - top) * 0.6) { if (y + height / 2 < end) y += 2; else { height *= 0.985; y = end - height / 2; } }
            hang(slab, W / 2, y, height, W, top, end);
        }
    };

    /** Puts both sides of a garment around the same point. The back slides over between top and end, clear of the words. */
    const hang = (slab, x, y, height, wide, top, end) => {
        const left = Math.round(x - wide / 2);
        px(slab.garment, { left, top, width: wide, height: end - top });
        slab.garment.style.setProperty('--back', `${-wide}px`);
        for (const cloth of [slab.el, slab.strip]) cloth.style.setProperty('--weave', `${360 * height / slab.tall}px`);     // the cloth at the garment's own size
        for (const side of slab.sides) {
            side.box = { left: x - side.ratio * height / 2, top: y - height / 2, width: side.ratio * height, height };
            px(side.img, { ...side.box, left: side.box.left - left, top: side.box.top - top });
        }
        slab.wear();
    };

    const measure = () => {
        const W = stage.clientWidth, H = stage.clientHeight;
        tall = H > W;
        stage.classList.toggle('is-tall', tall);
        bar = Math.round(tall ? 52 : clamp(W * 0.05, 58, 84));
        lid = Math.round(tall ? clamp(H * 0.066, 36, 52) : clamp(H * 0.066, 30, 62));
        slit = Math.round(tall ? clamp(W * 0.082, 26, 48) : clamp(W * 0.038, 30, 68));
        rest = slit * 4;
        across = W - (tall ? 0 : bar);
        down = H - (tall ? bar : 0);
        edge = tall ? 10 : Math.round(clamp(across * 0.016, 10, 30));
        // How tall the letters are. A name on a bar has to fit the first colour, however narrow.
        const onBar = Math.floor(Math.min(lid * 0.5, ...rows.map((row) => (across / row.slabs.length - edge * 2) / window.blockWidth(row.piece.name, 1))));
        // So thin that no letters show in it, even while the cloth beside it is being pointed at.
        sill = clamp(Math.round((lid - onBar) / 2) - 3, 6, tall ? 9 : 12);
        rows.forEach((row, i) => { row.room = down - bars(i).reduce((a, b) => a + b, 0); });
        const onStrip = Math.round(slit * (tall ? 0.58 : 0.5));
        for (const row of rows) {
            const { room } = row;
            px(row.el, { width: across, height: down });
            for (const { strip } of row.slabs) {
                px(strip, { width: slit, height: room });
            }
            const wide = Math.round(window.blockWidth(row.piece.name, onBar));
            row.write = (more = 0) => row.slabs.forEach(({ tag }) => tag.fit(edge, Math.round((lid - onBar) / 2), wide, onBar + more));
            row.write();
            for (const slab of row.slabs) {
                const long = Math.round(window.blockWidth(slab.colour, onStrip));
                slab.write = (more = 0) => slab.hues.forEach((hue) => hue.fit(Math.round((slit + onStrip) / 2) + more, Math.round((room - long) / 2), long, onStrip + more));
                slab.write();
            }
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
        const heights = open === null ? rows.map(() => down / rows.length) : high === MENU ? rows.map(() => lid) : bars(high).map((height, i) => (i === high ? rows[i].room : height));
        let y = tall ? bar + (open === MENU ? down - lid * rows.length : 0) : 0;
        return rows.map((row, i) => {
            const n = row.slabs.length, m = row.doors, at = y, drop = i === high ? 0 : lid;
            y += heights[i];
            return {
                x: across - width, y: at, height: y - at,
                cells: row.slabs.map((_, c) => {
                    const j = mod(c - row.base, n), strip = width + (swept && j < m ? (j - m) * slit : j * slit + 1);     // waiting just out of sight
                    const over = j === n - 1 ? 1 : 0;                           // the last cloth runs past the edge of the screen
                    if (i !== open) return { x: j * width / n, cloth: width / n + over, drop, strip };
                    if (!j) return { x: 0, cloth: 0, drop, strip };
                    return { x: !swept ? width - (n - j) * slit : j > m ? width - (n - j + m) * slit : (j - m - 1) * slit, cloth: slit + over, drop, strip };
                })
            };
        });
    };

    /** Every moving part and its place, t of the way from one pose to another. */
    const parts = (a, b = a, t = 0) => rows.flatMap((row, i) => {
        const mix = (u, v) => Math.round((u + (v - u) * t) * devicePixelRatio) / devicePixelRatio, left = mix(a[i].x, b[i].x);
        return [[row.el, left + (tall ? 0 : bar), mix(a[i].y, b[i].y)], ...row.slabs.flatMap((slab, c) => {
            const u = a[i].cells[c], v = b[i].cells[c], x = mix(u.x, v.x), cloth = mix(u.cloth, v.cloth);
            // What stands on a wall is held still while the wall is being uncovered, and so is the name on a bar.
            return [[slab.el, x, 0], [slab.tag.svg, -x, 0], [slab.inside, cloth, mix(u.drop, v.drop)], [slab.still, -left - x - cloth, 0], [slab.strip, mix(u.strip, v.strip), 0]];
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
        row.slabs.forEach(({ el, strip }, c) => {
            const j = mod(c - base, n);
            el.style.zIndex = j;
            strip.style.zIndex = n + j;
            el.classList.toggle('is-first', !j);
        });
    };

    let running = [];
    let lifted = null;                          // cloth that is being pointed at, and has started to open
    /** Ends whatever is moving, exactly where it was going. */
    const settle = () => {
        [...running, ...(lifted?.moves || [])].forEach((move) => move.cancel());
        running = [];
        lifted = null;
        still();
        rows.forEach((row, i) => { order(row, row.at); row.el.classList.toggle('is-open', i === now.open); });
        if (now.open !== MENU) stage.classList.remove('is-aside');
        draw(parts(pose(now.open)));
        pace(0);
        rows.forEach((row) => row.slabs.forEach((slab) => {
            slab.still.style.visibility = '';
            if (slab !== shown()) { slab.face(false); slab.buy?.show(false); slab.open(false); }  // a garment shuts on its front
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
        if (open !== now.open) rows[now.open]?.el.classList.remove('is-open');
        // Never both ways at once: first everything goes down, then everything goes across.
        const [a, b] = ends, half = b.map((to, i) => ({ ...a[i], y: to.y, height: to.height, cells: to.cells.map(({ drop }, c) => ({ ...a[i].cells[c], drop })) }));
        if (half.some(({ y, height }, i) => y !== a[i].y || height !== a[i].height)) ends = [a, half, b];
        return { open, at, ends };
    };

    /** Goes through a list of places, each move taking its own time. */
    const go = (stops, times) => {
        const total = times.reduce((a, b) => a + b, 0), end = stops[stops.length - 1];
        draw(end);
        if (calm.matches) return [];
        let so = 0;
        const offsets = [0, ...times.map((ms) => (so += ms) / total)];
        return end.flatMap(([el], i) => {
            const path = stops.map((stop) => place(stop[i][1], stop[i][2]));
            return path.every((p) => p === path[0]) ? [] : [el.animate(path.map((transform, k) => ({ transform, offset: Math.min(1, offsets[k]), easing: FALL })), { duration: total })];
        });
    };
    /** At rest. Cloth may have moved under a mouse that has not, so this looks again at what is being pointed at. */
    const land = () => {
        settle();
        if (mouse) over = places.get(document.elementFromPoint(...mouse)) || null;
        lift();
        listen();
    };
    const wait = () => { if (running.length) running[0].finished.then(land, () => {}); else land(); };
    const run = (stops, times) => { running = go(stops, times); wait(); };

    /** What can be reached: only what is open. */
    const attend = () => {
        const stands = pose(now.open);
        rows.forEach((row, i) => row.slabs.forEach((slab, c) => {
            const open = slab === shown(), cloth = i === now.open ? slit : stands[i].cells[c].cloth;
            slab.inside.inert = !open;
            slab.opener.hidden = open;
            if (!open) px(slab.opener, { width: cloth, height: stands[i].height });
        }));
        const open = now.open === MENU;
        stage.classList.toggle('is-begun', now.open !== null);
        if (open) stage.classList.add('menu-seen', 'is-aside');
        links.inert = !open;
        menuButton.setAttribute('aria-expanded', String(open));
        menuButton.textContent = open ? 'Close' : 'Menu';
    };

    const carry = ({ open, at, ends }, ms = SLAM, t = 0) => {
        const [first, second, third] = ends;
        const before = document.activeElement, row = rows[open];
        if (row && rows[now.open]) known[open === now.open ? 'across' : 'down'] = true;
        riffles = 0;
        now.open = open;
        if (row) { row.at = at; last = open; }
        run([parts(first, second, t), parts(second), ...(third ? [parts(third)] : [])], third ? [ms * 0.85, SLAM * 0.75] : [ms]);
        attend();
        said.textContent = shown()?.title || '';
        // Someone using the keyboard carries on inside what has just opened.
        if (before && before !== menuButton && stage.contains(before)) (row ? shown().el : words[0].a).focus({ preventScroll: true });
    };
    const show = (open, at = rows[open]?.at, way = 1, ms = SLAM) => {
        if (open === now.open && (!rows[open] || at === rows[open].at)) return;
        const t = lifted && lifted.open === open && lifted.at === at ? lifted.t : 0;    // it carries on from where it is
        carry(aim(open, at, way), ms, t);
    };

    /** The garment or the colour next door, if there is one. */
    const next = (sideways, way) => {
        const row = rows[now.open];
        if (!row) return null;
        if (!sideways) return rows[now.open + way] ? [now.open + way, rows[now.open + way].at, 1] : null;
        return row.slabs.length > 1 ? [now.open, mod(row.at + way, row.slabs.length), way] : null;
    };
    const step = (sideways, way) => { const to = next(sideways, way); if (to) show(...to); };

    // ------------------------------------------------------------ a hint

    const OPENS = 120, TURN = 150, WAITS = 30, LASTS = 250;                     // ms: opening or shutting, from one to the next, and how long each stays open
    const known = { down: false, across: false };                               // what somebody has found out for themselves
    let riffling = 0, riffles = 0, left = 6, quiet = 0;
    /** Stops the riffle, and lets go of everything it has stretched. */
    const still = () => {
        clearTimeout(quiet);
        if (!riffling) return;
        cancelAnimationFrame(riffling);
        riffling = 0;
        rows.forEach((row) => { row.write(); row.slabs.forEach((slab) => slab.write()); });
    };
    /** How far open cloth is, t ms after its turn began: it gathers speed, stops dead, waits, and slams shut. */
    const gape = (t, waits) => {
        const shuts = t - OPENS - waits;
        return t <= 0 || shuts >= OPENS ? 0 : t < OPENS ? (t / OPENS) ** 2.4 : shuts <= 0 ? 1 : 1 - (shuts / OPENS) ** 2.4;
    };
    /** As if a thumb ran along the pile: every garment further down opens until its name shows, and shuts, one after another up
        to the one next door, which opens widest, and its name stretches with it. Then the colours do the same. */
    const riffle = (down, across, all) => {
        const row = rows[now.open], from = all ? 0 : -1;                        // all of them, or only the one next door
        const below = down ? rows.slice(now.open + 1).reverse().slice(from) : [];
        const beside = across ? row.slabs.map((_, j) => row.slabs[mod(row.at + j, row.slabs.length)]).slice(1).reverse().slice(from) : [];
        const time = (list) => (list.length ? (list.length - 1) * TURN + 2 * OPENS + LASTS : 0), then = time(below) + (below.length ? 60 : 0), end = then + time(beside);
        const opens = (list, k, t) => gape(t - k * TURN, k === list.length - 1 ? LASTS : WAITS);
        let began = 0;
        const frame = (clock) => {
            began = began || clock;
            const t = clock - began, at = pose(now.open);
            if (t >= end) { land(); return; }
            let rise = 0, slide = 0;
            below.forEach((other, k) => {
                const more = opens(below, k, t) * (k === below.length - 1 ? lid * 0.8 : lid - sill);
                at[rows.indexOf(other)].y -= (rise += more);
                if (k === below.length - 1) other.write(more);
            });
            beside.forEach((slab, k) => {
                const more = opens(beside, k, t - then) * slit * 0.8, cell = at[now.open].cells[row.slabs.indexOf(slab)];
                cell.x -= (slide += more);
                cell.cloth += more;
                slab.write(more);
            });
            draw(parts(at));
            riffling = requestAnimationFrame(frame);
        };
        riffling = requestAnimationFrame(frame);
    };
    /** Waits for somebody who does nothing, and never hints at what they already know. The first time it is the whole pile,
        after that only a twitch, and in the end it gives up. */
    const listen = () => {
        clearTimeout(quiet);
        const row = rows[now.open];
        if (!row || calm.matches || riffles > 2 || !left) return;
        const down = !known.down && now.open < rows.length - 1, across = !known.across && row.slabs.length > 1;
        if (down || across) quiet = setTimeout(() => {
            if (hold || lifted || running.length || sheet.el.open || picker.open || shown()?.still.querySelector('.is-shown, .buy:focus-visible, .seam:hover')) return;        // busy after all: it listens again when that is over
            left--;
            riffle(down, across, !riffles++);
        }, [1500, 6000, 9000][riffles]);
    };

    // ------------------------------------------------------------ hands

    /** Cloth that is pointed at starts to open, by a few pixels, and waits. The mere edge of a garment opens until its name shows. */
    let over = null, mouse = null;
    const places = new Map(rows.flatMap((row, open) => row.slabs.map((slab, at) => [slab.opener, { open, at }])));
    const lift = () => {
        if (!over || lifted || running.length || riffling || hold || now.open === null) return;
        const { open, at } = over;
        if (rows[open].slabs[at] === shown()) return;
        const was = rows[open].slabs[at].opener.getBoundingClientRect();
        const { ends: [a, b] } = aim(open, at), from = parts(a), to = parts(b);
        const t = (was.height < lid && open !== now.open ? lid - sill : LIFT) / Math.max(...to.map(([, x, y], i) => Math.max(Math.abs(x - from[i][1]), Math.abs(y - from[i][2]))));
        lifted = { open, at, t, was, moves: go([from, parts(a, b, t)], [110]) };
    };
    const point = (place) => {
        if (place === over) { lift(); return; }
        over = place;
        if (!lifted) { lift(); return; }
        running = lifted.moves;
        lifted = null;
        running.forEach((move) => move.reverse());
        wait();
    };
    /** What the mouse is on. Cloth that has lifted still answers where it lay, even if its neighbour has moved in there. */
    const under = (e) => {
        const was = lifted?.was;
        return was && e.clientX >= was.left && e.clientX < was.right && e.clientY >= was.top && e.clientY < was.bottom ? over : places.get(e.target) || null;
    };
    stage.addEventListener('pointermove', (e) => { if (e.pointerType === 'mouse' && !e.buttons) point(under(e)); });
    stage.addEventListener('pointerleave', (e) => { if (e.pointerType === 'mouse') point(null); });
    for (const [opener, place] of places) {
        opener.addEventListener('click', (e) => { const { open, at } = (e.detail && lifted && over) || place; show(open, at); });
        opener.addEventListener('focus', () => { if (opener.matches(':focus-visible')) point(place); });
        opener.addEventListener('blur', () => { if (over === place) point(null); });
    }
    for (const kind of ['pointermove', 'pointerdown', 'pointerout']) addEventListener(kind, (e) => {
        const gone = e.pointerType !== 'mouse' || (kind === 'pointerout' && !e.relatedTarget);     // a finger, or a mouse that left the window
        mouse = gone ? null : [e.clientX, e.clientY];
    }, true);
    for (const { seam } of garments) seam.addEventListener('click', () => {
        if (riffling) settle();
        clearTimeout(quiet);
        look(false);
        picker.showModal();
        sharpen();
        (choices.find(({ el }) => el.getAttribute('aria-pressed') === 'true') || choices[0]).el.focus({ preventScroll: true });
    });
    let finger = false;                         // what the last press was made with
    picker.addEventListener('pointerdown', (e) => { finger = e.pointerType === 'touch'; }, true);
    for (const it of [...choices, ...men]) {
        const { one, el } = it;
        el.addEventListener('click', (e) => {
            e.stopPropagation();
            if (one === chess) {
                look(true);
                (men.find((man) => man.one === picked) || men[0]).el.focus({ preventScroll: true });
                return;
            }
            // A finger can't point at a label first, so the first press shows it.
            if (finger && e.detail && big !== it) { grow(it, true); return; }
            pick(one);
            picker.close();
            // Once the popup is gone it is pushed out through the seam, slowly enough to be seen.
            if (calm.matches || !shown()) return;
            const label = shown().seam.firstElementChild, slide = label.animate([{ transform: 'translateX(105%)' }, { transform: 'none' }], { delay: 200, duration: 900, easing: 'cubic-bezier(0.3, 0, 0.2, 1)', fill: 'backwards' });
            slide.pause();
            label.decode().catch(() => {}).then(() => slide.play());
        });
        el.addEventListener('pointermove', (e) => { if (e.pointerType === 'mouse' && big !== it && !el.dataset.over) { el.dataset.over = 1; later(it, 80); } });
        el.addEventListener('pointerleave', (e) => { delete el.dataset.over; if (e.pointerType === 'mouse') later(null, 140); });
        el.addEventListener('focus', () => { if (el.matches(':focus-visible') && !finger) grow(it); });
    }
    back.addEventListener('click', () => { look(false); set.focus({ preventScroll: true }); });
    none.addEventListener('click', () => { pick(null); picker.close(); });
    shut.addEventListener('click', () => picker.close());
    picker.addEventListener('click', (e) => { if (e.target === picker) picker.close(); else grow(null); });      // beside it, or between the labels
    picker.addEventListener('close', () => { grow(null); listen(); });
    menuButton.addEventListener('click', () => show(now.open === MENU ? last : MENU));

    // Taking hold of the cloth: up and down for the garments, sideways for the colours.
    let hold = null, slid = false, meant;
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
            meant = undefined;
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
        hold.pull = clamp(Math.abs(by) / (hold.sideways ? across - slit * (rows[now.open].slabs.length - 2) : rows[now.open].room - lid), 0, 1);
        draw(parts(hold.move.ends[0], hold.move.ends[1], hold.pull));
    });
    const letGo = (e) => {
        if (!hold || e.pointerId !== hold.id) return;
        const { moving, trail, way, pull, move } = hold;
        hold = null;
        if (!moving || !move) { listen(); return; }
        const first = trail[0], end = trail[trail.length - 1], speed = end.t > first.t ? (end.by - first.by) / (end.t - first.t) : 0;
        const go = e.type !== 'pointercancel' && (Math.abs(speed) > 0.22 ? Math.sign(speed) === way : Math.abs(end.by) > 40);
        if (go) carry(move, Math.max(110, SLAM * (1 - pull)), pull);
        else run([parts(move.ends[0], move.ends[1], pull), parts(move.ends[0])], [Math.max(110, SLAM * pull)]);
    };
    stage.addEventListener('pointerup', letGo);
    stage.addEventListener('pointercancel', letGo);
    // A press that lands in the middle of the riffle was meant for what was there before it.
    const PRESSED = 'button, a, .buy, .tell, .can-turn';
    addEventListener('pointerdown', (e) => {
        if (!e.target.closest?.('.buy')) shown()?.buy?.show(false);
        if (!e.target.closest?.('.tell, .more')) shown()?.open(false);
        meant = undefined;
        if (!riffling) return;
        settle();
        meant = document.elementFromPoint(e.clientX, e.clientY)?.closest(PRESSED) || null;
    }, true);
    stage.addEventListener('click', (e) => {
        const to = meant, astray = to !== undefined && to !== e.target.closest(PRESSED);
        meant = undefined;
        if (!slid && !astray) return;
        e.preventDefault();
        e.stopPropagation();
        if (!slid) to?.click();
        slid = false;
    }, true);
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
        if (e.altKey || e.ctrlKey || e.metaKey || sheet.el.open || picker.open) return;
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
        listen();
    }).observe(stage);

    window.roomIsReady?.();
    // The cloth slams apart while the last of the page before it is still being torn away.
    const opening = await window.roomOpens;
    if (now.open !== null) return;
    await new Promise((go) => setTimeout(go, opening ? opening * 0.54 : 420));
    if (now.open === null) show(0, 0, 1, SLAM * 1.15);
})();
