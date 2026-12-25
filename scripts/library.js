(() => {
    const byId = (id) => document.getElementById(id);
    const shelf = byId('book-shelf');
    const count = byId('result-count');
    const empty = byId('empty-state');
    const detail = byId('detail-content');
    const panel = byId('library-detail');

    const STATUS = { 'completed': 'Completed', 'in-progress': 'In progress', 'to-read': 'To read' };
    const EAGER_COVERS = 6;

    const filters = { subjects: new Set(), years: new Set(), formats: new Set(), statuses: new Set() };
    const cards = new Map();
    let items = [];
    let savedCovers = {};
    let search = '';
    let sort = 'rating';
    let selected = null;

    const titleCase = (value) => value.split('-').map((word) => word.charAt(0).toUpperCase() + word.slice(1)).join(' ');
    const statusLabel = (value) => STATUS[value] || titleCase(value);

    function el(tag, className, text) {
        const node = document.createElement(tag);
        if (className) node.className = className;
        if (text != null) node.textContent = text;
        return node;
    }

    // --- Sorting -----------------------------------------------------------

    const byTitle = (a, b) => a.title.localeCompare(b.title);
    const orLast = (value) => value ?? Infinity;
    const compare = (a, b) => (a === b ? 0 : a < b ? -1 : 1);

    const byPublished = (a, b) => compare(orLast(a.published), orLast(b.published)) || byTitle(a, b);
    const byRead = (a, b) => compare(orLast(a.year), orLast(b.year))
        || compare(a.finished || '9999', b.finished || '9999')
        || byPublished(a, b);
    const byRecent = (a, b) => compare(b.finished || '', a.finished || '') || (b.year - a.year) || byTitle(a, b);

    const plain = (text) => text.normalize('NFKD').replace(/[\u0300-\u036f]/g, '').trim().toLowerCase();

    // When a book was read, as a sortable number like 20240131.
    function readKey({ year, finished }) {
        const readYear = year ?? (finished ? Number(finished.slice(0, 4)) : Infinity);
        return readYear * 10000 + (finished ? Number(finished.slice(5).replace('-', '')) : 0);
    }

    // Keeps an author's books together, with authors ordered by when they were first read.
    function groupByAuthor(books, compareBooks) {
        const authors = new Map();
        books.forEach((book) => {
            const key = plain(book.author || '') || `__title__${plain(book.title)}`;
            if (!authors.has(key)) authors.set(key, { key, books: [], first: Infinity });
            const author = authors.get(key);
            author.books.push(book);
            author.first = Math.min(author.first, readKey(book));
        });
        return [...authors.values()]
            .sort((a, b) => compare(a.first, b.first) || a.key.localeCompare(b.key))
            .flatMap((author) => author.books.sort(compareBooks));
    }

    // Best rated first, then unrated books: finished, in progress, to read.
    function byRating(books) {
        const ratings = [...new Set(books.map((book) => book.rating))].filter((rating) => rating != null).sort((a, b) => b - a);
        const unrated = (status) => books.filter((book) => book.rating == null && book.status === status);
        return [
            ...ratings.flatMap((rating) => groupByAuthor(books.filter((book) => book.rating === rating), byRead)),
            ...groupByAuthor(unrated('completed'), byRead),
            ...groupByAuthor(unrated('in-progress'), byRead),
            ...groupByAuthor(unrated('to-read'), byPublished)
        ];
    }

    function visibleItems() {
        const allows = (set, value) => !set.size || set.has(value);
        const found = items.filter((item) => (
            (!filters.subjects.size || item.subjects.some((subject) => filters.subjects.has(subject)))
            && allows(filters.years, String(item.year))
            && allows(filters.formats, item.format)
            && allows(filters.statuses, item.status)
            && item.searchText.includes(search)
        ));
        if (sort === 'rating') return byRating(found);
        return found.sort(sort === 'title' ? byTitle : byRecent);
    }

    // --- Drawing -----------------------------------------------------------

    // Use the copy stored in this site, unless the cover was changed after it was saved.
    function coverUrl(item) {
        const source = item.cover_image || (item.isbn ? `https://covers.openlibrary.org/b/isbn/${item.isbn}-L.jpg?default=false` : '');
        return source && savedCovers[item.id] === source ? `assets/images/library/${item.id}.webp` : source;
    }

    function createCard(item, eager) {
        const card = el('button', 'cover-item');
        card.type = 'button';
        card.dataset.id = item.id;
        card.title = item.title;
        card.setAttribute('aria-label', item.title);

        // Sits under the cover, and shows if the cover is slow or missing.
        const fallback = el('span', 'cover-fallback');
        const topic = (item.subjects[0] || item.format).replace(/-/g, ' ');
        const title = item.title.length > 42 ? `${item.title.slice(0, 39).trimEnd()}…` : item.title;
        fallback.append(el('strong', '', title), el('small', '', item.author || 'Unknown'), el('small', '', topic));

        const surface = el('span', 'cover-surface');
        surface.append(fallback);
        if (coverUrl(item)) {
            const image = el('img', 'cover-image');
            image.alt = '';
            image.width = 232;
            image.height = 348;
            image.decoding = 'async';
            image.loading = eager ? 'eager' : 'lazy';
            image.addEventListener('error', () => image.remove());
            image.src = coverUrl(item);
            surface.append(image);
        }
        if (item.format === 'podcast' || item.format === 'audiobook') surface.append(el('span', 'cover-audio-chip', 'Audio'));

        const meta = el('span', 'cover-meta');
        if (item.rating) {
            const rating = el('span', 'cover-rating');
            rating.setAttribute('aria-label', `${item.rating} out of 5 stars`);
            for (let i = 0; i < 5; i += 1) rating.append(el('span', i < item.rating ? 'star is-on' : 'star', '★'));
            meta.append(rating);
        }
        if (item.status !== 'completed') meta.append(el('span', `cover-status-tag status-${item.status}`, statusLabel(item.status)));

        const frame = el('span', 'cover-card');
        frame.append(surface, meta);
        card.append(frame);
        return card;
    }

    function renderShelf() {
        const visible = visibleItems();
        shelf.replaceChildren(...visible.map((item, index) => {
            if (!cards.has(item.id)) cards.set(item.id, createCard(item, index < EAGER_COVERS));
            return cards.get(item.id);
        }));
        count.textContent = `${visible.length} ${visible.length === 1 ? 'item' : 'items'}`;
        empty.hidden = visible.length > 0;
        if (selected && !visible.includes(selected)) select(null);
    }

    function select(item) {
        if (selected) cards.get(selected.id).classList.remove('selected');
        selected = item;
        panel.classList.toggle('is-open', Boolean(item));
        if (!item) return;
        // Keep the panel off the chosen book: it moves to the left of the shelf when needed.
        const card = cards.get(item.id).getBoundingClientRect();
        const books = shelf.getBoundingClientRect();
        const hidden = card.right > innerWidth - panel.offsetWidth - 24;
        panel.classList.toggle('is-left', hidden && card.left + card.right > books.left + books.right);
        cards.get(item.id).classList.add('selected');
        panel.scrollTop = 0;

        const rows = [
            ['Author', item.author],
            ['Format', titleCase(item.format)],
            ['Status', statusLabel(item.status)],
            ['Year read', item.year],
            ['Published', item.published],
            ['Finished', item.finished],
            ['Rating', item.rating && `${item.rating}/5`],
            ['Subjects', item.subjects.map(titleCase).join(', ')],
            ['Notes', item.notes]
        ].filter(([, value]) => value).map(([label, value]) => {
            const row = el('p');
            row.append(el('strong', '', `${label}:`), ` ${value}`);
            return row;
        });
        detail.replaceChildren(el('h4', '', item.title), ...rows);
        if (item.url) {
            const link = el('a', 'detail-link', 'Open source ↗');
            link.href = item.url;
            link.target = '_blank';
            link.rel = 'noreferrer';
            detail.append(link);
        }
    }

    function buildFilter(id, key, values, label = titleCase) {
        byId(id).append(...values.map((value) => {
            const button = el('button', 'filter-item');
            button.type = 'button';
            button.setAttribute('aria-pressed', 'false');
            button.append(el('span', 'filter-box'), label(value));
            button.addEventListener('click', () => {
                const active = !filters[key].has(value);
                filters[key][active ? 'add' : 'delete'](value);
                button.classList.toggle('active', active);
                button.setAttribute('aria-pressed', String(active));
                renderShelf();
            });
            return button;
        }));
    }

    // --- Events ------------------------------------------------------------

    shelf.addEventListener('click', (event) => {
        const card = event.target.closest('.cover-item');
        if (!card) return;
        const item = items.find(({ id }) => id === card.dataset.id);
        select(item === selected ? null : item);
    });

    document.addEventListener('click', (event) => {
        if (selected && !event.target.closest('.cover-item, .library-detail')) select(null);
    });

    byId('detail-close').addEventListener('click', () => {
        const card = selected && cards.get(selected.id);
        select(null);
        if (card) card.focus({ preventScroll: true });
    });

    document.addEventListener('keydown', (event) => {
        if (event.key === 'Escape') select(null);
    });

    let searchTimer;
    byId('library-search').addEventListener('input', (event) => {
        clearTimeout(searchTimer);
        searchTimer = setTimeout(() => {
            search = event.target.value.toLowerCase();
            renderShelf();
        }, 120);
    });

    byId('sort-select').addEventListener('change', (event) => {
        sort = event.target.value;
        renderShelf();
    });

    // --- Start -------------------------------------------------------------

    async function load() {
        const read = async (url) => {
            const response = await fetch(url);
            if (!response.ok) throw new Error(`${url}: HTTP ${response.status}`);
            return response.json();
        };
        [items, savedCovers] = await Promise.all([
            read('data/library.json'),
            read('data/library-covers.json').catch(() => ({}))
        ]);
        items.forEach((item) => {
            item.searchText = [item.title, item.author || 'Unknown', item.notes].filter(Boolean).join(' ').toLowerCase();
        });

        const unique = (values) => [...new Set(values)].sort((a, b) => a.localeCompare(b));
        buildFilter('subject-filters', 'subjects', unique(items.flatMap((item) => item.subjects)));
        buildFilter('year-filters', 'years', unique(items.filter((item) => item.year).map((item) => String(item.year))).reverse());
        buildFilter('format-filters', 'formats', unique(items.map((item) => item.format)));
        buildFilter('status-filters', 'statuses', unique(items.map((item) => item.status)), statusLabel);
        renderShelf();
    }

    load().catch((error) => {
        console.error('Could not load data/library.json', error);
        empty.hidden = false;
        empty.textContent = 'The library could not be loaded.';
    });
})();
