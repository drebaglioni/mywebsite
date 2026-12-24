// Library: every entry floats on the chrome, sized by how much it was liked.
(() => {
    const KNOWN_MISSING_OPENLIB_ISBNS = new Set([
        '9780375718943',
        '9780316421140',
        '9780811227629',
        '9781035039210',
        '9780143442547',
        '9780141032139',
        '9780544456259',
        '9781439569740',
        '9780375726054',
        '9781913547875',
        '9798590336197',
        '9780385354301',
        '9780004216652',
        '9780593655900',
        '9781090403681'
    ]);

    const state = {
        items: [],
        localCovers: {},
        selectedId: null,
        filters: { subjects: new Set(), years: new Set(), formats: new Set(), statuses: new Set(), search: '', sort: 'rating' }
    };

    const refs = {
        shelf: document.getElementById('book-shelf'),
        count: document.getElementById('result-count'),
        empty: document.getElementById('empty-state'),
        filters: document.getElementById('library-filters'),
        clear: document.getElementById('clear-filters'),
        sort: document.getElementById('sort-select'),
        search: document.getElementById('library-search'),
        detail: document.getElementById('library-detail'),
        page: document.getElementById('detail-content'),
        close: document.getElementById('detail-close')
    };

    const LINK_LABELS = { article: 'Read the article', podcast: 'Listen to it' };

    function normalizeText(value) {
        return (value || '').toString().trim();
    }

    function escapeHtml(value) {
        return normalizeText(value)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function sentence(value) {
        const words = value.replace(/-/g, ' ');
        return (words.charAt(0).toUpperCase() + words.slice(1)).replace(/^Ai\b/, 'AI');
    }

    function isAudio(item) {
        return item.format === 'podcast' || item.format === 'audiobook';
    }

    function stars(rating) {
        return '★'.repeat(rating);
    }

    function extractYouTubeId(urlValue) {
        const raw = normalizeText(urlValue);
        if (!raw) {
            return '';
        }

        const shortMatch = raw.match(/youtu\.be\/([A-Za-z0-9_-]{11})/);
        if (shortMatch) {
            return shortMatch[1];
        }

        const watchMatch = raw.match(/[?&]v=([A-Za-z0-9_-]{11})/);
        if (watchMatch) {
            return watchMatch[1];
        }

        const embedMatch = raw.match(/\/embed\/([A-Za-z0-9_-]{11})/);
        if (embedMatch) {
            return embedMatch[1];
        }

        return '';
    }

    function normalizeIsbn(value) {
        return normalizeText(value).replace(/[^0-9Xx]/g, '').toUpperCase();
    }

    function extractOpenLibraryIsbn(coverUrl) {
        const raw = normalizeText(coverUrl);
        if (!raw) {
            return '';
        }
        const match = raw.match(/covers\.openlibrary\.org\/b\/isbn\/([^/?#-]+)-[SML]\.jpg/i);
        if (!match) {
            return '';
        }
        try {
            return normalizeIsbn(decodeURIComponent(match[1]));
        } catch (error) {
            return normalizeIsbn(match[1]);
        }
    }

    function isKnownMissingOpenLibraryCover(coverUrl) {
        const isbn = extractOpenLibraryIsbn(coverUrl);
        return Boolean(isbn && KNOWN_MISSING_OPENLIB_ISBNS.has(isbn));
    }

    // Covers saved in this site come first; the original web address is the backup.
    function getCoverUrl(rawItem) {
        if (state.localCovers[rawItem.id]) {
            return state.localCovers[rawItem.id];
        }

        const manualCover = normalizeText(rawItem.cover_image || rawItem.cover_url || rawItem.cover || rawItem.image);
        if (manualCover) {
            if (isKnownMissingOpenLibraryCover(manualCover)) {
                return '';
            }
            return manualCover;
        }

        const isbn = normalizeIsbn(rawItem.isbn);
        if ((rawItem.format === 'book' || rawItem.format === 'audiobook') && isbn) {
            if (KNOWN_MISSING_OPENLIB_ISBNS.has(isbn)) {
                return '';
            }
            return 'https://covers.openlibrary.org/b/isbn/' + encodeURIComponent(isbn) + '-M.jpg?default=false';
        }

        if (rawItem.format === 'podcast') {
            const youtubeId = extractYouTubeId(rawItem.url);
            if (youtubeId) {
                return 'https://img.youtube.com/vi/' + youtubeId + '/mqdefault.jpg';
            }
        }

        return '';
    }

    function collectFilterOptions(items) {
        const subjects = new Set();
        const years = new Set();
        const formats = new Set();
        const statuses = new Set();

        items.forEach((item) => {
            item.subjects.forEach((subject) => subjects.add(subject));
            if (item.year != null) {
                years.add(String(item.year));
            }
            formats.add(item.format);
            statuses.add(item.status);
        });

        return {
            subjects: Array.from(subjects).sort((a, b) => a.localeCompare(b)),
            years: Array.from(years).sort((a, b) => Number(b) - Number(a)),
            formats: Array.from(formats).sort((a, b) => a.localeCompare(b)),
            statuses: Array.from(statuses).sort((a, b) => a.localeCompare(b))
        };
    }

    function normalizeAuthorKey(author) {
        return String(author || '')
            .normalize('NFKD')
            .replace(/[\u0300-\u036f]/g, '')
            .trim()
            .toLowerCase();
    }

    function numberOrInfinity(value) {
        return value == null || !Number.isFinite(Number(value)) ? Infinity : Number(value);
    }

    // Read order inside an author group: year read, then finished date,
    // then release year, then title.
    function compareReadOrder(a, b) {
        const ya = numberOrInfinity(a.year);
        const yb = numberOrInfinity(b.year);
        if (ya !== yb) {
            return ya - yb;
        }
        const fa = a.finished || '9999';
        const fb = b.finished || '9999';
        if (fa !== fb) {
            return fa.localeCompare(fb);
        }
        return compareByPublished(a, b);
    }

    function compareByPublished(a, b) {
        const pa = numberOrInfinity(a.published);
        const pb = numberOrInfinity(b.published);
        if (pa !== pb) {
            return pa - pb;
        }
        return a.title.localeCompare(b.title);
    }

    // Earliest read point of a book as a sortable number (year, then month and day).
    function readKey(item) {
        const finishedYear = item.finished ? Number(item.finished.slice(0, 4)) : null;
        const year = item.year != null ? Number(item.year) : finishedYear;
        if (year == null || !Number.isFinite(year)) {
            return Infinity;
        }
        const monthDay = item.finished ? Number(item.finished.slice(5, 7) + item.finished.slice(8, 10)) : 0;
        return (year * 10000) + monthDay;
    }

    // Same-author books stay together; groups ordered by earliest read, then author.
    function sortGroupedByAuthor(items, compareBooks) {
        const groups = new Map();
        items.forEach((item) => {
            const authorKey = normalizeAuthorKey(item.author);
            const key = authorKey || `__title__${normalizeAuthorKey(item.title)}`;
            if (!groups.has(key)) {
                groups.set(key, { key, books: [] });
            }
            groups.get(key).books.push(item);
        });

        const ranked = Array.from(groups.values()).map((group) => {
            group.books.sort(compareBooks);
            group.firstRead = group.books.reduce((min, book) => Math.min(min, readKey(book)), Infinity);
            return group;
        });

        ranked.sort((a, b) => {
            if (a.firstRead !== b.firstRead) {
                return a.firstRead < b.firstRead ? -1 : 1;
            }
            return a.key.localeCompare(b.key);
        });

        return ranked.flatMap((group) => group.books);
    }

    // Rating sort: rating high to low. Within a rating, same-author books stay
    // together in read order. Unrated books last: completed, in progress, to read.
    function sortByRatingGroupedByAuthor(items) {
        const output = [];
        const rated = items.filter((item) => item.rating != null);
        const ratings = Array.from(new Set(rated.map((item) => Number(item.rating)))).sort((a, b) => b - a);
        ratings.forEach((rating) => {
            const bucket = rated.filter((item) => Number(item.rating) === rating);
            output.push(...sortGroupedByAuthor(bucket, compareReadOrder));
        });

        const unrated = items.filter((item) => item.rating == null);
        const knownStatuses = ['completed', 'in-progress'];
        output.push(...sortGroupedByAuthor(unrated.filter((item) => item.status === 'completed'), compareReadOrder));
        output.push(...sortGroupedByAuthor(unrated.filter((item) => item.status === 'in-progress'), compareReadOrder));
        output.push(...sortGroupedByAuthor(unrated.filter((item) => !knownStatuses.includes(item.status)), compareByPublished));
        return output;
    }

    function statusTagLabel(status) {
        if (status === 'in-progress') {
            return 'In progress';
        }
        if (status === 'to-read') {
            return 'To read';
        }
        return '';
    }

    function applyFilters(items) {
        const { subjects, years, formats, statuses, search, sort } = state.filters;
        const filtered = items.filter((item) => (
            (!subjects.size || item.subjects.some((subject) => subjects.has(subject)))
            && (!years.size || years.has(String(item.year)))
            && (!formats.size || formats.has(item.format))
            && (!statuses.size || statuses.has(item.status))
            && (!search || item.searchText.includes(search))
        ));

        if (sort === 'rating') {
            return sortByRatingGroupedByAuthor(filtered);
        }
        if (sort === 'title') {
            return filtered.sort((a, b) => a.title.localeCompare(b.title));
        }
        return filtered.sort((a, b) => (
            (b.finished || '').localeCompare(a.finished || '')
            || (b.year || 0) - (a.year || 0)
            || a.title.localeCompare(b.title)
        ));
    }

    function jacket(item, eager) {
        const words = `<span class="jacket jacket-${item.format === 'article' ? 'article' : 'book'}"><strong>${escapeHtml(item.title)}</strong><small>${escapeHtml(item.author || '')}</small></span>`;
        if (!item.coverUrl) {
            return words;
        }
        return `<img src="${escapeHtml(item.coverUrl)}" alt="" loading="${eager ? 'eager' : 'lazy'}" decoding="async">${words}`;
    }

    function caption(item) {
        const parts = [item.rating ? stars(item.rating) : statusTagLabel(item.status), isAudio(item) ? 'Audio' : ''].filter(Boolean);
        return parts.length ? `<span class="plate" aria-hidden="true">${parts.join(' ')}</span>` : '';
    }

    function renderShelf() {
        const items = applyFilters(state.items);
        refs.shelf.dataset.sort = state.filters.sort;
        refs.empty.hidden = items.length > 0;
        refs.count.textContent = `${items.length} ${items.length === 1 ? 'entry' : 'entries'}`;
        refs.shelf.innerHTML = items.map((item, index) => {
            const label = [item.title, item.author, item.rating ? `${item.rating} out of 5 stars` : statusTagLabel(item.status)].filter(Boolean).join(', ');
            return `<button type="button" class="cover${item.coverUrl ? ' has-image' : ''}" data-id="${escapeHtml(item.id)}" data-rating="${item.rating || 0}" aria-label="${escapeHtml(label)}">${jacket(item, index < 8)}${caption(item)}</button>`;
        }).join('');

        refs.filters.querySelectorAll('[data-filter]').forEach((button) => {
            button.setAttribute('aria-pressed', String(state.filters[button.dataset.filter].has(button.dataset.value)));
        });
    }

    function readableDate(value) {
        const date = new Date(`${value}T12:00:00`);
        return Number.isNaN(date.getTime()) ? value : date.toLocaleDateString('en-GB', { day: 'numeric', month: 'long', year: 'numeric' });
    }

    function openDetail(id) {
        const item = state.items.find((entry) => entry.id === id);
        if (!item) return;
        state.selectedId = id;
        const facts = [
            ['Rating', item.rating ? `${item.rating} out of 5` : ''],
            ['Finished', item.finished ? readableDate(item.finished) : item.year],
            ['Status', statusTagLabel(item.status)],
            ['Published', item.published],
            ['Subjects', item.subjects.map(sentence).join(', ')],
            ['Format', item.format === 'book' ? '' : sentence(item.format)]
        ].filter(([, value]) => value);
        const note = normalizeText(item.notes);

        refs.page.innerHTML = `
            <div class="detail-cover${item.coverUrl ? ' has-image' : ''}">${jacket(item, true)}</div>
            <h2 class="display">${escapeHtml(item.title)}</h2>
            ${item.author ? `<p class="detail-author">${escapeHtml(item.author)}</p>` : ''}
            ${note ? `<p class="detail-note">${escapeHtml(note)}</p>` : ''}
            <dl>${facts.map(([name, value]) => `<div><dt>${name}</dt><dd>${escapeHtml(value)}</dd></div>`).join('')}</dl>
            ${item.url ? `<a href="${escapeHtml(item.url)}" target="_blank" rel="noreferrer">${LINK_LABELS[item.format] || 'About this book'}</a>` : ''}`;
        if (!refs.detail.open) refs.detail.showModal();
        refs.detail.scrollTop = 0;
    }

    function buildFilters(items) {
        const options = collectFilterOptions(items);
        [['subjects', sentence], ['years', String], ['formats', sentence], ['statuses', sentence]].forEach(([key, label]) => {
            document.getElementById(`filter-${key}`).innerHTML = options[key]
                .map((value) => `<button type="button" data-filter="${key}" data-value="${escapeHtml(value)}" aria-pressed="false">${escapeHtml(label(value))}</button>`)
                .join('');
        });
    }

    async function loadLibrary() {
        try {
            const [response, covers] = await Promise.all([
                fetch('data/library.json'),
                fetch('data/library-covers.json').then((result) => (result.ok ? result.json() : {})).catch(() => ({}))
            ]);
            if (!response.ok) throw new Error(`Library data returned ${response.status}`);
            const data = await response.json();
            state.localCovers = covers;
            state.items = (Array.isArray(data) ? data : []).map((item) => ({
                ...item,
                subjects: Array.isArray(item.subjects) ? item.subjects : [],
                rating: item.rating ? Math.min(5, Math.round(Number(item.rating))) : null,
                coverUrl: getCoverUrl(item),
                searchText: [item.title, item.author, item.notes].map(normalizeText).join(' ').toLowerCase()
            }));
            buildFilters(state.items);
            renderShelf();
        } catch (error) {
            refs.count.textContent = '';
            refs.empty.hidden = false;
            refs.empty.textContent = 'The library could not be loaded. Please try again.';
            console.error(error);
        }
    }

    refs.shelf.addEventListener('click', (event) => {
        const cover = event.target.closest('.cover');
        if (cover) openDetail(cover.dataset.id);
    });

    // A cover that fails to load is replaced by a printed jacket with the title.
    document.addEventListener('error', (event) => {
        const holder = event.target.closest?.('.has-image');
        if (!holder || event.target.tagName !== 'IMG') return;
        event.target.remove();
        holder.classList.remove('has-image');
        const item = state.items.find((entry) => entry.id === (holder.dataset.id || state.selectedId));
        if (item) item.coverUrl = '';
    }, true);

    refs.close.addEventListener('click', () => refs.detail.close());
    refs.detail.addEventListener('click', (event) => {
        if (event.target === refs.detail) refs.detail.close();
    });

    refs.filters.addEventListener('click', (event) => {
        const button = event.target.closest('[data-filter]');
        if (!button) return;
        const chosen = state.filters[button.dataset.filter];
        if (!chosen.delete(button.dataset.value)) chosen.add(button.dataset.value);
        renderShelf();
    });

    refs.clear.addEventListener('click', () => {
        ['subjects', 'years', 'formats', 'statuses'].forEach((key) => state.filters[key].clear());
        state.filters.search = '';
        refs.search.value = '';
        renderShelf();
    });

    refs.search.addEventListener('input', () => {
        state.filters.search = refs.search.value.trim().toLowerCase();
        renderShelf();
    });

    refs.sort.addEventListener('change', () => {
        state.filters.sort = refs.sort.value;
        renderShelf();
    });

    function initFoilCanvas() {
        const canvas = document.getElementById('foil-canvas');
        const reducedMotionQuery = window.matchMedia('(prefers-reduced-motion: reduce)');
        if (!canvas) {
            return;
        }

        const gl = canvas.getContext('webgl', { antialias: false, alpha: false, preserveDrawingBuffer: false });
        if (!gl) {
            return;
        }

        const vertexSource = [
            'attribute vec2 a_position;',
            'void main() {',
            '  gl_Position = vec4(a_position, 0.0, 1.0);',
            '}'
        ].join('\n');

        const fragmentSource = [
            'precision highp float;',
            'uniform vec2 u_resolution;',
            'uniform float u_time;',
            'uniform float u_scroll;',
            'float hash(vec2 p) {',
            '  p = fract(p * vec2(123.34, 456.21));',
            '  p += dot(p, p + 45.32);',
            '  return fract(p.x * p.y);',
            '}',
            'float noise(vec2 p) {',
            '  vec2 i = floor(p);',
            '  vec2 f = fract(p);',
            '  vec2 u = f * f * (3.0 - 2.0 * f);',
            '  return mix(mix(hash(i), hash(i + vec2(1.0, 0.0)), u.x), mix(hash(i + vec2(0.0, 1.0)), hash(i + vec2(1.0, 1.0)), u.x), u.y);',
            '}',
            'float fbm(vec2 p) {',
            '  float v = 0.0;',
            '  float a = 0.5;',
            '  for (int i = 0; i < 5; i++) {',
            '    v += a * noise(p);',
            '    p = mat2(1.62, 1.18, -1.18, 1.62) * p;',
            '    a *= 0.52;',
            '  }',
            '  return v;',
            '}',
            'float ridge(float x) {',
            '  return 1.0 - abs(2.0 * x - 1.0);',
            '}',
            'vec2 rotate2(vec2 p, float a) {',
            '  float c = cos(a);',
            '  float s = sin(a);',
            '  return mat2(c, -s, s, c) * p;',
            '}',
            'float heightField(vec2 p, float t, float s) {',
            '  vec2 q = p;',
            '  float swirl = fbm(q * 0.86 + vec2(t * 0.42, -s * 0.28));',
            '  q = rotate2(q, (swirl - 0.5) * 1.55);',
            '  vec2 warp = vec2(',
            '    fbm(q * 1.36 + vec2(t * 0.78, -s * 0.36)),',
            '    fbm(q * 1.08 + vec2(-t * 0.62, s * 0.42))',
            '  ) - 0.5;',
            '  q += warp * 0.72;',
            '  q += vec2(sin(q.y * 4.8 + t * 2.2), cos(q.x * 4.1 - t * 1.75)) * 0.055;',
            '  float broad = fbm(q * 1.62 + warp * 1.75);',
            '  float crinkle = fbm(q * 6.4 + warp * 3.2 + vec2(t * 1.6, -t));',
            '  float foldA = ridge(fract((q.x * 1.72 - q.y * 0.88 + broad * 1.28 + s * 0.7) * 1.55));',
            '  float foldB = ridge(fract((q.x * -0.74 + q.y * 1.92 + crinkle * 0.72 - s * 0.46) * 1.32));',
            '  float foldC = ridge(fract((length(q + warp * 0.34) * 2.85 + broad * 0.78 - t * 0.64)));',
            '  return broad * 0.58 + crinkle * 0.12 + pow(foldA, 8.0) * 0.18 + pow(foldB, 9.0) * 0.13 + pow(foldC, 7.0) * 0.1;',
            '}',
            'float band(vec2 q, vec2 dir, float offset, float width) {',
            '  dir = normalize(dir);',
            '  float d = dot(q, dir) - offset;',
            '  return 1.0 - smoothstep(width, width * 2.6, abs(d));',
            '}',
            'void main() {',
            '  vec2 uv = gl_FragCoord.xy / u_resolution.xy;',
            '  vec2 p = uv - 0.5;',
            '  p.x *= u_resolution.x / u_resolution.y;',
            '  float t = u_time * 0.052;',
            '  float s = u_scroll * 0.001;',
            '  float eps = 0.0028;',
            '  float h = heightField(p, t, s);',
            '  float hx = heightField(p + vec2(eps, 0.0), t, s) - heightField(p - vec2(eps, 0.0), t, s);',
            '  float hy = heightField(p + vec2(0.0, eps), t, s) - heightField(p - vec2(0.0, eps), t, s);',
            '  vec3 normal = normalize(vec3(-hx * 19.0, -hy * 19.0, 1.0));',
            '  vec2 refl = p + normal.xy * 1.05 + vec2(t * 0.34, -s * 0.34);',
            '  refl = rotate2(refl, (h - 0.5) * 0.5);',
            '  float white = 0.0;',
            '  white += band(refl, vec2(0.92, -0.26), -0.48, 0.072) * 1.05;',
            '  white += band(refl, vec2(0.76, 0.64), 0.02, 0.092) * 1.18;',
            '  white += band(refl, vec2(-0.46, 0.89), 0.46, 0.066) * 0.98;',
            '  white += band(refl + normal.xy * 0.34, vec2(0.99, 0.13), 0.24, 0.038) * 1.2;',
            '  white += smoothstep(0.82, 1.0, ridge(fract((refl.x * 2.4 + refl.y * 0.7 + h * 1.45) * 1.2))) * 0.22;',
            '  float black = 0.0;',
            '  black += band(refl, vec2(0.72, 0.7), -0.18, 0.096) * 1.0;',
            '  black += band(refl, vec2(-0.4, 0.92), 0.31, 0.07) * 0.84;',
            '  black += smoothstep(0.78, 1.0, ridge(fract((refl.x * -1.2 + refl.y * 2.15 - h * 1.1) * 1.1))) * 0.22;',
            '  vec3 lightA = normalize(vec3(-0.42, -0.38, 0.82));',
            '  vec3 lightB = normalize(vec3(0.58, 0.22, 0.78));',
            '  float specA = pow(max(0.0, dot(normal, lightA)), 68.0);',
            '  float specB = pow(max(0.0, dot(normal, lightB)), 34.0);',
            '  float crease = smoothstep(0.08, 0.32, abs(hx) + abs(hy));',
            '  float fresnel = pow(1.0 - clamp(normal.z, 0.0, 1.0), 1.7);',
            '  float value = 0.5 + white * 0.42 + specA * 0.62 + specB * 0.22 - black * 0.42 + (h - 0.5) * 0.18 + crease * 0.14 + fresnel * 0.16;',
            '  value = clamp(value, 0.0, 1.0);',
            '  vec3 low = vec3(0.018, 0.024, 0.033);',
            '  vec3 mid = vec3(0.56, 0.61, 0.65);',
            '  vec3 high = vec3(1.0, 1.0, 0.98);',
            '  vec3 color = mix(low, mid, smoothstep(0.08, 0.64, value));',
            '  color = mix(color, high, smoothstep(0.68, 0.9, value));',
            '  color += white * vec3(0.07, 0.075, 0.08);',
            '  color += specA * vec3(0.22);',
            '  float skyReflect = smoothstep(0.18, 0.9, normal.y * 0.5 + 0.5);',
            '  float warmReflect = smoothstep(0.54, 1.0, normal.x * 0.5 + 0.5);',
            '  float shadowReflect = smoothstep(0.48, 1.08, black + fresnel * 0.42);',
            '  float blueBand = band(refl + normal.xy * 0.16, vec2(0.64, 0.77), -0.08, 0.16);',
            '  float amberBand = band(refl - normal.xy * 0.2, vec2(-0.72, 0.69), 0.34, 0.13);',
            '  vec3 chromeTint = color;',
            '  chromeTint = mix(chromeTint, vec3(0.33, 0.6, 0.95), max(skyReflect * 0.38, blueBand * 0.42));',
            '  chromeTint = mix(chromeTint, vec3(0.95, 0.67, 0.32), max(warmReflect * 0.18, amberBand * 0.26));',
            '  chromeTint = mix(chromeTint, vec3(0.006, 0.01, 0.018), shadowReflect * 0.26);',
            '  float tintMask = smoothstep(0.18, 0.86, value) * (1.0 - smoothstep(0.92, 1.0, value));',
            '  color = mix(color, chromeTint, tintMask);',
            '  color = mix(color, vec3(dot(color, vec3(0.333))), 0.24);',
            '  gl_FragColor = vec4(clamp(color, 0.0, 1.0), 1.0);',
            '}'
        ].join('\n');

        function compileShader(type, source) {
            const shader = gl.createShader(type);
            gl.shaderSource(shader, source);
            gl.compileShader(shader);
            if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS)) {
                throw new Error(gl.getShaderInfoLog(shader) || 'Shader compile failed');
            }
            return shader;
        }

        let program;
        try {
            const vertexShader = compileShader(gl.VERTEX_SHADER, vertexSource);
            const fragmentShader = compileShader(gl.FRAGMENT_SHADER, fragmentSource);
            program = gl.createProgram();
            gl.attachShader(program, vertexShader);
            gl.attachShader(program, fragmentShader);
            gl.linkProgram(program);
            if (!gl.getProgramParameter(program, gl.LINK_STATUS)) {
                throw new Error(gl.getProgramInfoLog(program) || 'Shader link failed');
            }
        } catch (error) {
            return;
        }

        const buffer = gl.createBuffer();
        gl.bindBuffer(gl.ARRAY_BUFFER, buffer);
        gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 1, -1, -1, 1, -1, 1, 1, -1, 1, 1]), gl.STATIC_DRAW);

        const positionLocation = gl.getAttribLocation(program, 'a_position');
        const resolutionLocation = gl.getUniformLocation(program, 'u_resolution');
        const timeLocation = gl.getUniformLocation(program, 'u_time');
        const scrollLocation = gl.getUniformLocation(program, 'u_scroll');

        let rafId = null;
        let startTime = performance.now();

        function getScrollOffset() {
            return window.scrollY
                || window.pageYOffset
                || document.documentElement.scrollTop
                || document.body.scrollTop
                || 0;
        }

        function resize() {
            const dpr = Math.min(window.devicePixelRatio || 1, 2);
            const width = Math.max(1, Math.floor(window.innerWidth * dpr));
            const height = Math.max(1, Math.floor(window.innerHeight * dpr));
            if (canvas.width !== width || canvas.height !== height) {
                canvas.width = width;
                canvas.height = height;
            }
            gl.viewport(0, 0, width, height);
        }

        function render(now) {
            resize();
            gl.useProgram(program);
            gl.bindBuffer(gl.ARRAY_BUFFER, buffer);
            gl.enableVertexAttribArray(positionLocation);
            gl.vertexAttribPointer(positionLocation, 2, gl.FLOAT, false, 0, 0);
            gl.uniform2f(resolutionLocation, canvas.width, canvas.height);
            gl.uniform1f(timeLocation, reducedMotionQuery.matches ? 0 : (now - startTime) / 1000);
            gl.uniform1f(scrollLocation, getScrollOffset());
            gl.drawArrays(gl.TRIANGLES, 0, 6);
            if (!reducedMotionQuery.matches) {
                rafId = requestAnimationFrame(render);
            } else {
                rafId = null;
            }
        }

        function requestRender() {
            if (rafId === null) {
                rafId = requestAnimationFrame(render);
            }
        }

        document.body.classList.add('foil-canvas-ready');
        window.addEventListener('resize', requestRender, { passive: true });
        window.addEventListener('scroll', requestRender, { passive: true });
        reducedMotionQuery.addEventListener('change', () => {
            startTime = performance.now();
            requestRender();
        });
        requestRender();
    }

    initFoilCanvas();
    loadLibrary();
})();
