(() => {
    const collection = document.getElementById('swag-collection');
    const template = document.getElementById('swag-spread-template');
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
    const FRAME_MS = 1000 / 30;

    const seedFrom = (text) => {
        let hash = 0;
        for (const char of text) hash = (hash * 31 + char.charCodeAt(0)) | 0;
        return Math.abs(hash) % 997;
    };

    // The drifting knit pattern behind each piece.
    const createKnit = (canvas, spread, hero, spec, seed) => {
        const ctx = canvas.getContext('2d');
        const cream = [[], [], []];
        const accent = [[], []];
        const blue = [];

        const noise = (ix, iy) => {
            let h = (ix * 374761393) ^ (iy * 668265263) ^ (seed * 362437);
            h = (h ^ (h >>> 13)) >>> 0;
            h = Math.imul(h, 1274126177) >>> 0;
            return ((h ^ (h >>> 16)) >>> 0) / 4294967295;
        };

        const paint = (cells, color) => {
            ctx.fillStyle = color;
            for (let i = 0; i < cells.length; i += 3) ctx.fillRect(cells[i], cells[i + 1], cells[i + 2], cells[i + 2]);
            cells.length = 0;
        };

        // Sine and cosine of a value for each row or column, looked up instead of recalculated per cell.
        const waves = (count, value) => {
            const sin = new Float32Array(count);
            const cos = new Float32Array(count);
            for (let i = 0; i < count; i += 1) {
                sin[i] = Math.sin(value(i));
                cos[i] = Math.cos(value(i));
            }
            return { sin, cos };
        };

        return (time) => {
            const still = reducedMotion.matches;
            const box = spread.getBoundingClientRect();
            const width = Math.round(box.width);
            const height = Math.round(box.height);
            if (width <= 1 || height <= 1) return;
            if (canvas.width !== width || canvas.height !== height) {
                canvas.width = width;
                canvas.height = height;
            }

            const local = (node) => {
                const rect = node.getBoundingClientRect();
                const left = rect.left - box.left;
                const top = rect.top - box.top;
                return {
                    left, top, width: rect.width, height: rect.height,
                    right: left + rect.width, bottom: top + rect.height,
                    midX: left + rect.width / 2, midY: top + rect.height / 2
                };
            };
            const h = local(hero);
            const s = local(spec);
            const cx = h.midX + Math.sin(time * 0.18 + seed) * h.width * 0.04;
            const cy = h.midY + Math.cos(time * 0.14 + seed * 0.7) * h.height * 0.035;
            const radius = Math.max(h.width, h.height) * 0.82;
            const grid = Math.max(5, Math.min(10, Math.min(width, height) * 0.009));
            const pixel = Math.max(3, grid * 0.86);
            const phase = time * 0.72 + seed * 0.029;
            const driftX = Math.sin(time * 0.21 + seed) * 0.24;
            const driftY = Math.cos(time * 0.17 + seed * 0.73) * 0.2;

            const columns = Math.floor((width + grid * 2) / grid) + 1;
            const rows = Math.floor((height + grid * 2) / grid) + 1;
            const xAt = (i) => (i - 1) * grid;
            const nxAt = (i) => (xAt(i) - cx) / radius;
            const nyAt = (j) => (xAt(j) - cy) / radius;
            const stripeX = waves(columns, (i) => (nxAt(i) + driftX) * 16.5 + phase).sin;
            const stripeY = waves(rows, (j) => (nyAt(j) - driftY) * 18.2 - phase * 0.72).cos;
            const slantX = waves(columns, (i) => nxAt(i) * 21.73 + phase * 1.12);
            const slantY = waves(rows, (j) => nyAt(j) * 33.92);
            const specX = waves(columns, (i) => ((xAt(i) - s.midX) / s.width) * 18 + phase * 0.62);
            const specY = waves(rows, (j) => ((xAt(j) - s.midY) / s.height) * 18);
            const diagonalX = waves(columns, (i) => xAt(i) / (grid * 5.5) + phase);
            const diagonalY = waves(rows, (j) => xAt(j) / (grid * 5.5));

            for (let j = 0; j < rows; j += 1) {
                const y = xAt(j);
                const ny = nyAt(j);
                const specRow = y > s.top - grid * 18 && y < s.bottom + grid * 18;
                const heroRow = y > h.top + grid * 2 && y < h.bottom - grid * 2;
                for (let i = 0; i < columns; i += 1) {
                    const x = xAt(i);
                    const nx = nxAt(i);
                    const nearSpec = specRow && x > s.left - grid * 18 && x < s.right + grid * 18;
                    const ellipse = Math.sqrt((nx * nx) / 1.22 + (ny * ny) / 0.72);
                    const nearHero = ellipse < 1.85 && ellipse > 0.16;
                    if (!nearHero && !nearSpec) continue;

                    const grain = noise(i - 1, j - 1);
                    if (heroRow && x > h.left + grid * 2 && x < h.right - grid * 2 && grain < 0.88) continue;

                    const band = Math.abs(stripeX[i] + stripeY[j]
                        + slantX.sin[i] * slantY.cos[j] + slantX.cos[i] * slantY.sin[j]
                        + specX.cos[i] * specY.cos[j] + specX.sin[i] * specY.sin[j]);
                    let onRing = nearHero && band < 0.38;
                    if (nearHero && !onRing) {
                        const angle = Math.atan2(ny * 1.24, nx * 0.82);
                        const orbit = ellipse + 0.18 * Math.sin(angle * 6 + phase) + 0.11 * Math.cos(angle * 10 - phase * 0.82);
                        onRing = Math.abs(orbit - 0.88) < 0.055 + grain * 0.02;
                    }

                    const px = x + (grain - 0.5) * grid * 0.18;
                    const py = y + (noise(j - 1, i - 1) - 0.5) * grid * 0.18;
                    const size = pixel * (0.72 + grain * 0.72);
                    if (onRing) {
                        accent[grain > 0.48 ? 1 : 0].push(px, py, size * 1.1);
                    } else if (nearSpec && grain > 0.34
                        && Math.abs(diagonalX.sin[i] * diagonalY.cos[j] + diagonalX.cos[i] * diagonalY.sin[j]) < 0.13) {
                        blue.push(px, py, size * 0.74);
                    } else if ((nearHero && band < 1.18 + grain * 0.36) || (nearSpec && grain > 0.72)) {
                        const shade = Math.min(2, Math.floor((1 - Math.min(1, band / 2.4)) * 3));
                        cream[shade].push(px, py, size * (nearSpec ? 0.6 : 0.82));
                    }
                }
            }

            ctx.clearRect(0, 0, width, height);
            (still ? [0.08, 0.13, 0.2] : [0.1, 0.16, 0.24]).forEach((alpha, i) => paint(cream[i], `rgba(242, 234, 215, ${alpha})`));
            ctx.globalAlpha = still ? 0.36 : 0.44;
            paint(accent[0], canvas.dataset.accent);
            ctx.globalAlpha = still ? 0.48 : 0.58;
            paint(accent[1], canvas.dataset.accent);
            ctx.globalAlpha = 1;
            paint(blue, `rgba(18, 56, 255, ${still ? 0.18 : 0.26})`);

            ctx.globalAlpha = still ? 0.42 : 0.56;
            ctx.strokeStyle = canvas.dataset.accent;
            ctx.lineWidth = Math.max(2, grid * 0.35);
            ctx.strokeRect(
                Math.round(h.left - grid * 2), Math.round(h.top - grid * 2),
                Math.round(h.width + grid * 4), Math.round(h.height + grid * 4)
            );
            ctx.globalAlpha = 1;

            ctx.fillStyle = 'rgba(242, 234, 215, 0.44)';
            for (let i = 0; i < 6; i += 1) {
                ctx.fillRect(Math.round(h.midX * 0.2 + s.midX * 0.8 + i * grid * 2.2), Math.round(h.top + grid * (2 + i)), grid, grid);
            }
        };
    };

    const knits = new Map();
    const onScreen = new Set();
    let frame = 0;
    let last = 0;

    const drawVisible = (time) => onScreen.forEach((canvas) => knits.get(canvas)(time));

    const animate = (now) => {
        frame = requestAnimationFrame(animate);
        if (now - last < FRAME_MS - 2) return;
        last = now;
        drawVisible(now / 1000);
    };

    const refresh = () => {
        cancelAnimationFrame(frame);
        if (reducedMotion.matches) frame = requestAnimationFrame(() => drawVisible(0));
        else if (onScreen.size) frame = requestAnimationFrame(animate);
    };

    const watcher = new IntersectionObserver((entries) => {
        entries.forEach(({ target, isIntersecting }) => onScreen[isIntersecting ? 'add' : 'delete'](target));
        refresh();
    });

    const renderItem = (item, index, total) => {
        const node = template.content.firstElementChild.cloneNode(true);
        const find = (name) => node.querySelector(`[data-${name}]`);
        const edition = item.edition || String(index + 1).padStart(2, '0');

        find('edition').textContent = edition;
        find('edition-small').textContent = `${edition} / ${String(total).padStart(2, '0')}`;
        find('status-label').textContent = item.status;
        find('name').textContent = item.name;
        find('subtitle').textContent = item.subtitle;
        find('caption').textContent = item.caption;
        find('material').textContent = item.material;
        find('construction').textContent = item.construction;
        find('sizes').textContent = item.sizes.join(' · ');

        const photo = find('hero-img');
        const canvas = find('stage-canvas');
        const views = node.querySelectorAll('[data-view]');
        if (index === 0) photo.fetchPriority = 'high';
        else photo.loading = 'lazy';

        let color = item.colorways[0];
        let view = 'front';

        const swatches = item.colorways.map((option) => {
            const button = document.createElement('button');
            button.type = 'button';
            button.className = 'swag-swatch';
            button.style.setProperty('--dot', option.swatch);
            button.setAttribute('aria-label', `Show ${option.name}`);
            button.title = option.print_color ? `${option.name} · ${option.print_color} print` : option.name;
            button.addEventListener('click', () => {
                color = option;
                sync();
            });
            const li = document.createElement('li');
            li.append(button);
            find('swatches').append(li);
            return button;
        });

        const sync = () => {
            node.style.setProperty('--piece-accent', color.swatch);
            canvas.dataset.accent = color.swatch;
            find('active-colorway').textContent = color.name;
            photo.src = color[view];
            photo.alt = `${item.name} in ${color.name}, ${view} view`;
            views.forEach((button) => button.setAttribute('aria-pressed', String(button.dataset.view === view)));
            swatches.forEach((button, i) => button.setAttribute('aria-pressed', String(item.colorways[i] === color)));
            if (reducedMotion.matches) refresh();
        };

        views.forEach((button) => button.addEventListener('click', () => {
            view = button.dataset.view;
            sync();
        }));

        const cta = document.createElement(item.buy_url ? 'a' : 'span');
        cta.className = item.buy_url ? 'swag-buy' : 'swag-status';
        cta.textContent = item.buy_url ? `Buy${item.price_usd ? ` — $${item.price_usd}` : ''}` : 'Not yet for sale';
        if (item.buy_url) {
            cta.href = item.buy_url;
            cta.target = '_blank';
            cta.rel = 'noopener';
        }
        find('cta').append(cta);

        knits.set(canvas, createKnit(canvas, node, find('hero'), node.querySelector('.swag-spec'), seedFrom(`${item.id}-${index}`)));
        photo.addEventListener('load', () => reducedMotion.matches && refresh());
        sync();
        return node;
    };

    addEventListener('resize', () => reducedMotion.matches && refresh(), { passive: true });
    reducedMotion.addEventListener('change', refresh);

    fetch('data/swag.json')
        .then((response) => {
            if (!response.ok) throw new Error(`HTTP ${response.status}`);
            return response.json();
        })
        .then((items) => {
            collection.append(...items.map((item, index) => renderItem(item, index, items.length)));
            document.documentElement.classList.add('is-ready');
            knits.forEach((_, canvas) => watcher.observe(canvas));
        })
        .catch((error) => {
            console.error('Could not load data/swag.json', error);
            const message = document.createElement('p');
            message.className = 'swag-error';
            message.textContent = 'The collection could not be loaded.';
            collection.append(message);
        });
})();
