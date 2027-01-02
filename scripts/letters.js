/* Block letters made only of straight cuts, for the Studio. They are drawn to fill any box: however tall or
   wide the word is pulled, its strokes keep their weight. blockWord(text, width, height) gives an SVG path, and
   blockWidth(text, height) says how wide the word stands when nothing pulls it. */
(() => {
    'use strict';

    const ring = (points, dx) => 'M' + points.map(([x, y]) => `${(x + dx).toFixed(2)} ${y.toFixed(2)}`).join('L') + 'Z';
    const box = (x, y, X, Y) => [[x, y], [X, y], [X, Y], [x, Y]];
    const hole = (x, y, X, Y) => [[x, y], [x, Y], [X, Y], [X, y]];

    // How wide each letter is next to an O.
    const WIDE = { A: 1, B: 1, C: 0.98, D: 1, E: 0.86, F: 0.84, G: 1, H: 1, I: 0.4, J: 0.88, K: 1.02, L: 0.8, M: 1.42, N: 1.1, O: 1, P: 0.98, R: 1.02, S: 0.98, T: 0.96, U: 1, V: 1.02, W: 1.42, Y: 1, '-': 0.5, ' ': 0.3, 3: 0.98, 6: 1, 7: 0.94 };
    const GAP = 0.13;

    // w and h are the letter's own size, s its upright strokes, a its level ones, k its cut corners.
    const DRAWN = {
        A: ({ w, h, s, a, m }) => [[[0, 0], [w, 0], [w, h], [w - s, h], [w - s, m + a], [s, m + a], [s, h], [0, h]], hole(s, a, w - s, m)],
        B: ({ w, h, s, a, m, k }) => [[[0, 0], [w - k, 0], [w, k], [w, m - k * 0.6], [w - k * 0.6, m], [w, m + k * 0.6], [w, h - k], [w - k, h], [0, h]],
            hole(s, a, w - s, m - a / 2), hole(s, m + a / 2, w - s, h - a)],
        C: ({ w, h, s, a }) => [[[0, 0], [w, 0], [w, h * 0.35], [w - s, h * 0.35], [w - s, a], [s, a], [s, h - a], [w - s, h - a], [w - s, h * 0.65], [w, h * 0.65], [w, h], [0, h]]],
        D: ({ w, h, s, a, k }) => [[[0, 0], [w - k, 0], [w, k], [w, h - k], [w - k, h], [0, h]], hole(s, a, w - s, h - a)],
        E: ({ w, h, s, a, m }) => [[[0, 0], [w, 0], [w, a], [s, a], [s, m - a / 2], [w * 0.92, m - a / 2], [w * 0.92, m + a / 2], [s, m + a / 2], [s, h - a], [w, h - a], [w, h], [0, h]]],
        F: ({ w, h, s, a, m }) => [[[0, 0], [w, 0], [w, a], [s, a], [s, m - a / 2], [w * 0.92, m - a / 2], [w * 0.92, m + a / 2], [s, m + a / 2], [s, h], [0, h]]],
        G: ({ w, h, s, a, m }) => [[[0, 0], [w, 0], [w, h * 0.31], [w - s, h * 0.31], [w - s, a], [s, a], [s, h - a], [w - s, h - a], [w - s, m + a * 0.7], [w * 0.52, m + a * 0.7], [w * 0.52, m - a * 0.3], [w, m - a * 0.3], [w, h], [0, h]]],
        H: ({ w, h, s, a, m }) => [[[0, 0], [s, 0], [s, m - a / 2], [w - s, m - a / 2], [w - s, 0], [w, 0], [w, h], [w - s, h], [w - s, m + a / 2], [s, m + a / 2], [s, h], [0, h]]],
        I: ({ w, h }) => [box(0, 0, w, h)],
        J: ({ w, h, s, a }) => [[[w - s, 0], [w, 0], [w, h], [0, h], [0, h * 0.62], [s, h * 0.62], [s, h - a], [w - s, h - a]]],
        K: ({ w, h, s, m }) => [[[0, 0], [s, 0], [s, h * 0.36], [w - s * 1.15, 0], [w, 0], [s + (w - s) * 0.44, m], [w, h], [w - s * 1.15, h], [s, h * 0.64], [s, h], [0, h]]],
        L: ({ w, h, s, a }) => [[[0, 0], [s, 0], [s, h - a], [w, h - a], [w, h], [0, h]]],
        M: ({ w, h, s }) => { const q = s * 0.95; return [[[0, 0], [q * 1.05, 0], [w / 2, h * 0.62], [w - q * 1.05, 0], [w, 0], [w, h], [w - q, h], [w - q, h * 0.32], [w / 2 + q * 0.34, h * 0.94], [w / 2 - q * 0.34, h * 0.94], [q, h * 0.32], [q, h], [0, h]]]; },
        N: ({ w, h, s }) => [[[0, 0], [s * 1.02, 0], [w - s, h * 0.62], [w - s, 0], [w, 0], [w, h], [w - s * 1.02, h], [s, h * 0.38], [s, h], [0, h]]],
        O: ({ w, h, s, a }) => [box(0, 0, w, h), hole(s, a, w - s, h - a)],
        P: ({ w, h, s, a, m }) => [[[0, 0], [w, 0], [w, m + a * 1.1], [s, m + a * 1.1], [s, h], [0, h]], hole(s, a, w - s, m + a * 0.1)],
        R: ({ w, h, s, a, m, k }) => [[[0, 0], [w - k, 0], [w, k], [w, m - k * 0.5], [w - k * 0.6, m + a * 0.1], [w, m + k * 0.8], [w, h], [w - s, h], [w - s, m + a / 2], [s, m + a / 2], [s, h], [0, h]], hole(s, a, w - s, m - a / 2)],
        S: ({ w, h, s, a, m }) => [[[0, 0], [w, 0], [w, h * 0.31], [w - s, h * 0.31], [w - s, a], [s, a], [s, m - a / 2], [w, m - a / 2], [w, h], [0, h], [0, h * 0.69], [s, h * 0.69], [s, h - a], [w - s, h - a], [w - s, m + a / 2], [0, m + a / 2]]],
        T: ({ w, h, s, a }) => [[[0, 0], [w, 0], [w, a], [w / 2 + s * 0.53, a], [w / 2 + s * 0.53, h], [w / 2 - s * 0.53, h], [w / 2 - s * 0.53, a], [0, a]]],
        U: ({ w, h, s, a }) => [[[0, 0], [s, 0], [s, h - a], [w - s, h - a], [w - s, 0], [w, 0], [w, h], [0, h]]],
        V: ({ w, h, s }) => [[[0, 0], [s * 1.06, 0], [w / 2, h * 0.64], [w - s * 1.06, 0], [w, 0], [w / 2 + s * 0.6, h], [w / 2 - s * 0.6, h]]],
        W: ({ w, h, s }) => { const q = s * 0.95; return [[[0, 0], [q, 0], [q, h * 0.68], [w / 2 - q * 0.34, h * 0.06], [w / 2 + q * 0.34, h * 0.06], [w - q, h * 0.68], [w - q, 0], [w, 0], [w, h], [w - q * 1.05, h], [w / 2, h * 0.38], [q * 1.05, h], [0, h]]]; },
        Y: ({ w, h, s, a, m }) => [[[0, 0], [s, 0], [s, m - a / 2], [w - s, m - a / 2], [w - s, 0], [w, 0], [w, m + a / 2], [w / 2 + s * 0.53, m + a / 2], [w / 2 + s * 0.53, h], [w / 2 - s * 0.53, h], [w / 2 - s * 0.53, m + a / 2], [0, m + a / 2]]],
        3: ({ w, h, s, a, m }) => [[[0, 0], [w, 0], [w, h], [0, h], [0, h * 0.69], [s, h * 0.69], [s, h - a], [w - s, h - a], [w - s, m + a / 2], [w * 0.3, m + a / 2], [w * 0.3, m - a / 2], [w - s, m - a / 2], [w - s, a], [s, a], [s, h * 0.31], [0, h * 0.31]]],
        6: ({ w, h, s, a, m }) => [[[0, 0], [w, 0], [w, h * 0.31], [w - s, h * 0.31], [w - s, a], [s, a], [s, m - a / 2], [w, m - a / 2], [w, h], [0, h]], hole(s, m + a / 2, w - s, h - a)],
        7: ({ w, h, s, a }) => [[[0, 0], [w, 0], [w, h * 0.31], [w * 0.4 + s * 1.04, h], [w * 0.4, h], [w - s, h * 0.31], [w - s, a], [0, a]]],
        ' ': () => [],
        '-': ({ w, a, m }) => [box(0, m - a / 2, w, m + a / 2)]
    };

    const spell = (text) => [...text.toUpperCase()].filter((c) => DRAWN[c]);
    const units = (letters) => letters.reduce((sum, c) => sum + WIDE[c], 0) + GAP * (letters.length - 1);

    window.blockWord = (text, width, height) => {
        const letters = spell(text), unit = width / units(letters);
        const s = Math.min(unit * 0.36, height * 0.5), a = Math.min(s * 1.12, height * 0.17), k = Math.min(unit * 0.3, height * 0.16);
        let x = 0;
        return letters.map((c) => {
            const w = unit * WIDE[c], d = DRAWN[c]({ w, h: height, s, a, k, m: height / 2 }).map((points) => ring(points, x)).join('');
            x += w + GAP * unit;
            return d;
        }).join('');
    };
    window.blockWidth = (text, height) => units(spell(text)) * height * 0.9;
})();
