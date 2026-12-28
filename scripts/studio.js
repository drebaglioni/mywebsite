// Studio Baglioni: one garment per screen. The wall takes the colour of the photograph.
(() => {
    const collection = document.getElementById('collection');
    const detail = document.getElementById('piece-detail');
    const content = document.getElementById('piece-content');
    const CONTACT = 'aristotlecheckmate@gmail.com';

    const luminance = (hex) => {
        const [r, g, b] = [1, 3, 5].map((start) => {
            const channel = parseInt(hex.slice(start, start + 2), 16) / 255;
            return channel <= 0.03928 ? channel / 12.92 : ((channel + 0.055) / 1.055) ** 2.4;
        });
        return 0.2126 * r + 0.7152 * g + 0.0722 * b;
    };

    function element(tag, properties = {}, children = []) {
        const node = Object.assign(document.createElement(tag), properties);
        node.append(...children);
        return node;
    }

    function openDetail(piece, colour) {
        content.replaceChildren(
            element('img', { src: colour.close || piece.close, alt: `${piece.name}, close-up of the fabric` }),
            element('h2', { className: 'display', id: 'piece-detail-name', textContent: piece.name }),
            element('p', { textContent: piece.subtitle }),
            element('dl', {}, [['Fabric', piece.material], ['Construction', piece.construction], ['Print', piece.print], ['Sizes', piece.sizes.join(', ')], ['Made', piece.made], ['Status', piece.status]]
                .filter(([, value]) => value)
                .map(([term, value]) => element('div', {}, [element('dt', { textContent: term }), element('dd', { textContent: value })]))),
            element('a', { className: 'text-button', textContent: 'Email', href: `mailto:${CONTACT}?subject=${encodeURIComponent(piece.name)}` })
        );
        detail.showModal();
        detail.scrollTop = 0;
    }

    function buildPiece(piece, index) {
        const state = { colour: 0, view: 'front' };
        const photo = element('img', { className: 'piece-photo', width: 1122, height: 1402, loading: index ? 'lazy' : 'eager' });
        const colourName = element('span', { className: 'piece-colour' });
        const turn = element('button', { type: 'button', className: 'text-button' });
        const details = element('button', { type: 'button', className: 'text-button', textContent: 'Details' });
        const dots = piece.colorways.map((colour, position) => {
            const dot = element('button', { type: 'button', className: 'dot', ariaLabel: colour.name });
            dot.style.setProperty('--dot', colour.swatch);
            dot.addEventListener('click', () => { state.colour = position; update(); });
            return dot;
        });
        const section = element('section', { className: 'piece', id: piece.id }, [
            photo,
            element('h2', { className: 'display piece-name', textContent: piece.name }),
            element('div', { className: 'piece-side' }, [
                element('div', { className: 'piece-dots' }, piece.colorways.length > 1 ? [...dots, colourName] : [colourName]),
                element('div', { className: 'piece-actions' }, [turn, details])
            ])
        ]);

        function update() {
            const colour = piece.colorways[state.colour];
            const wall = colour[`${state.view}_backdrop`];
            const light = luminance(wall) > 0.2;
            section.style.setProperty('--wall', wall);
            section.style.setProperty('--on-wall', light ? '#0b0b0c' : '#f2f0e6');
            section.style.setProperty('--name', colour.name_color || '');
            photo.src = colour[state.view];
            photo.alt = `${piece.name}, ${colour.name}, ${state.view}`;
            colourName.textContent = colour.name;
            turn.textContent = state.view === 'front' ? 'See the back' : 'See the front';
            dots.forEach((dot, position) => dot.setAttribute('aria-pressed', String(position === state.colour)));
            paintHeader();
        }

        turn.addEventListener('click', () => { state.view = state.view === 'front' ? 'back' : 'front'; update(); });
        details.addEventListener('click', () => openDetail(piece, piece.colorways[state.colour]));
        collection.append(section);
        update();
    }

    // The menu takes the text colour of whichever garment is behind it.
    function paintHeader() {
        const under = [...document.querySelectorAll('.piece')]
            .find((section) => section.getBoundingClientRect().bottom > 32);
        const colour = under ? getComputedStyle(under).color : '';
        document.documentElement.style.setProperty('--header-ink', colour);
    }

    document.getElementById('piece-close').addEventListener('click', () => detail.close());
    detail.addEventListener('click', (event) => { if (event.target === detail) detail.close(); });
    window.addEventListener('scroll', paintHeader, { passive: true });

    fetch('data/swag.json?v=20261229')
        .then((response) => {
            if (!response.ok) throw new Error(`Studio data returned ${response.status}`);
            return response.json();
        })
        .then((pieces) => pieces.forEach(buildPiece))
        .catch((error) => {
            collection.append(element('p', { className: 'studio-error', textContent: 'The collection could not be loaded. Please try again.' }));
            console.error(error);
        });
})();
