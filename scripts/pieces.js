// Chess pieces woven from dots. Lines of dots run from the foot of each piece to its crown, and every
// piece has the same number of dots in the same order, so one can come apart and gather as another.
// A piece stands one unit tall, with its middle at the origin.
const chessPieces = (() => {
    const TURN = Math.PI * 2;
    const mix = (a, b, k) => a + (b - a) * k;
    const ramp = (a, b, x) => {
        const k = Math.max(0, Math.min(1, (x - a) / (b - a)));
        return k * k * (3 - 2 * k);
    };

    // Evenly spaced points along a chain of corners, with the corners slightly rounded.
    function along(corners, count) {
        const line = [corners[0]];
        for (let i = 0; i < corners.length - 1; i += 1) {
            const [a, b] = [corners[i], corners[i + 1]];
            line.push([mix(a[0], b[0], 0.25), mix(a[1], b[1], 0.25)], [mix(a[0], b[0], 0.75), mix(a[1], b[1], 0.75)]);
        }
        line.push(corners.at(-1));
        const far = [0];
        for (let i = 1; i < line.length; i += 1) far.push(far[i - 1] + Math.hypot(line[i][0] - line[i - 1][0], line[i][1] - line[i - 1][1]));
        let at = 0;
        return Array.from({ length: count }, (_, i) => {
            const want = (far.at(-1) * (i + 0.5)) / count;
            while (far[at + 1] < want) at += 1;
            const k = (want - far[at]) / (far[at + 1] - far[at] || 1);
            return [mix(line[at][0], line[at + 1][0], k), mix(line[at][1], line[at + 1][1], k)];
        });
    }

    // Outlines of the turned pieces: distance from the middle, height.
    const foot = (r, h) => [[0, 0], [0.93, 0], [1, 0.08], [1, 0.22], [0.886, 0.3], [0.857, 0.38], [0.896, 0.44], [0.875, 0.53], [0.7, 0.68]]
        .map(([x, y]) => [x * r, y * h]);
    const collar = (r, y, s) => [[0, 0], [0.052, 0.021], [0.057, 0.033], [0.043, 0.045], [0.017, 0.054], [0.027, 0.067], [0.03, 0.078], [0.008, 0.09]]
        .map(([x, h]) => [r + x * s, y + h * s]);
    const ball = (y, r, from) => Array.from({ length: 12 }, (_, i) => {
        const angle = (mix(from, 90, i / 11) * Math.PI) / 180;
        return [r * Math.cos(angle), y + r * Math.sin(angle)];
    });

    const TURNED = {
        pawn: {
            outline: [...foot(0.315, 0.25), [0.19, 0.215], [0.152, 0.29], [0.123, 0.38], [0.107, 0.47], [0.1, 0.55], [0.103, 0.6],
                [0.172, 0.632], [0.18, 0.648], [0.165, 0.665], [0.11, 0.682], ...ball(0.835, 0.165, -56)]
        },
        rook: {
            outline: [...foot(0.305, 0.25), [0.205, 0.225], [0.184, 0.31], [0.171, 0.42], [0.164, 0.52], [0.164, 0.6], [0.171, 0.655],
                [0.214, 0.685], [0.22, 0.7], [0.205, 0.716], [0.185, 0.732], [0.19, 0.76], [0.226, 0.8], [0.238, 0.825], [0.238, 0.86],
                [0.238, 0.93], [0.238, 1], [0.236, 1], [0.172, 1], [0.17, 1], [0.17, 0.94], [0.17, 0.885], [0.168, 0.88], [0.08, 0.88], [0, 0.88]],
            shape(p, angle) { // battlements
                if (p[1] > 0.905 && p[0] > 0.1) p[1] = mix(p[1], 0.905, ramp(0.3, 0.42, Math.cos(angle * 6)));
            }
        },
        bishop: {
            outline: [...foot(0.25, 0.225), [0.142, 0.2], [0.116, 0.27], [0.099, 0.35], [0.089, 0.43], [0.085, 0.51], ...collar(0.088, 0.556, 1.1),
                [0.092, 0.668], [0.116, 0.7], [0.133, 0.74], [0.137, 0.775], [0.128, 0.815], [0.107, 0.855], [0.077, 0.895], [0.046, 0.925],
                [0.026, 0.94], ...ball(0.968, 0.032, -50)],
            shape(p, angle) { // the cut in the mitre
                const x = p[0] * Math.cos(angle);
                const off = (p[1] - 0.852) * 0.78 - (x - 0.1) * 0.62;
                p[0] *= 1 - 0.55 * Math.exp(-((off / 0.0068) ** 4)) * ramp(-0.03, 0.02, x) * ramp(0.72, 0.76, p[1]) * ramp(0.95, 0.93, p[1]);
            }
        },
        queen: {
            outline: [...foot(0.235, 0.215), [0.136, 0.185], [0.11, 0.25], [0.093, 0.33], [0.083, 0.42], [0.079, 0.5], [0.079, 0.57],
                ...collar(0.083, 0.608, 1.05), [0.086, 0.715], [0.092, 0.76], [0.105, 0.81], [0.122, 0.855], [0.142, 0.897], [0.152, 0.92],
                [0.15, 0.922], [0.126, 0.905], [0.1, 0.9], [0.07, 0.912], [0.045, 0.93], [0.028, 0.941], ...ball(0.968, 0.032, -48)],
            shape(p, angle) { // the points of the crown
                const rim = ramp(0.1, 0.152, p[0]) * ramp(0.8, 0.9, p[1]);
                const wave = Math.abs(Math.cos(angle * 4.5));
                p[0] += rim * (0.012 * wave - 0.004);
                p[1] += rim * (0.055 * wave - 0.028);
            }
        },
        king: {
            outline: [...foot(0.22, 0.205), [0.128, 0.174], [0.104, 0.235], [0.089, 0.31], [0.079, 0.39], [0.075, 0.47], [0.075, 0.535],
                ...collar(0.079, 0.572, 1), [0.081, 0.675], [0.088, 0.72], [0.1, 0.77], [0.114, 0.815], [0.123, 0.84], [0.123, 0.85],
                [0.108, 0.861], [0.07, 0.874], [0.04, 0.884], [0.018, 0.892]]
        }
    };

    // The knight is a row of ribs. Each joins a point on the front of its outline to one on the back.
    const RIBS = [ // front x, y, back x, y, half thickness, how square
        [0.196, 0.212, -0.19, 0.212, 0.188, 2], [0.232, 0.262, -0.2, 0.29, 0.184, 2], [0.244, 0.322, -0.212, 0.385, 0.17, 2.1],
        [0.224, 0.388, -0.222, 0.485, 0.154, 2.2], [0.176, 0.45, -0.224, 0.585, 0.138, 2.3], [0.12, 0.505, -0.21, 0.685, 0.125, 2.4],
        [0.078, 0.548, -0.176, 0.778, 0.117, 2.5], [0.06, 0.578, -0.12, 0.856, 0.114, 2.6], [0.074, 0.594, -0.048, 0.903, 0.117, 2.6],
        [0.11, 0.59, 0.03, 0.922, 0.12, 2.6], [0.154, 0.572, 0.106, 0.91, 0.114, 2.6], [0.198, 0.549, 0.17, 0.868, 0.102, 2.6],
        [0.238, 0.525, 0.222, 0.81, 0.089, 2.6], [0.274, 0.503, 0.268, 0.746, 0.078, 2.6], [0.306, 0.487, 0.31, 0.686, 0.072, 2.6],
        [0.338, 0.481, 0.352, 0.64, 0.07, 2.6], [0.37, 0.488, 0.39, 0.612, 0.064, 2.4], [0.396, 0.51, 0.413, 0.588, 0.048, 2.2],
        [0.41, 0.545, 0.411, 0.552, 0.002, 2]
    ];
    const LAST_RIB = RIBS.length - 1;
    const SET_BACK = 0.125; // its nose reaches forward, so it stands further back to stay in the middle

    function rib(t) {
        const i = Math.min(LAST_RIB - 1, Math.floor(t));
        const k = t - i;
        const [a, b, c, d] = [i - 1, i, i + 1, i + 2].map((n) => RIBS[Math.max(0, Math.min(LAST_RIB, n))]);
        return b.map((v, n) => 0.5 * (2 * v + (c[n] - a[n]) * k + (2 * a[n] - 5 * v + 4 * c[n] - d[n]) * k * k + (3 * v - a[n] - 3 * c[n] + d[n]) * k ** 3));
    }

    // Ribs sit closer together where the outline moves fastest, so the dots stay even.
    function ribsFor(count) {
        const FINE = 400;
        const marks = [0];
        let before = rib(0);
        for (let i = 1; i <= FINE; i += 1) {
            const now = rib((i / FINE) * LAST_RIB);
            marks.push(marks[i - 1] + 0.62 * Math.hypot(now[2] - before[2], now[3] - before[3])
                + 0.38 * Math.hypot(now[0] - before[0], now[1] - before[1]) + 0.3 * Math.abs(now[4] - before[4]));
            before = now;
        }
        let at = 0;
        return Array.from({ length: count }, (_, i) => {
            const want = (marks.at(-1) * (i + 0.5)) / count;
            while (marks[at + 1] < want) at += 1;
            return ((at + (want - marks[at]) / (marks[at + 1] - marks[at])) / FINE) * LAST_RIB;
        });
    }

    function horse(t, [fx, fy, bx, by, deep, square], angle) {
        const round = (v) => Math.sign(v) * Math.abs(v) ** (2 / square);
        const across = Math.cos(angle);
        // The mane is a ridge down the back, cut into locks.
        const mane = ramp(-0.72, -0.98, across) * ramp(1.2, 2.4, t) * ramp(9.4, 8.4, t);
        const a = round(across) - mane * (0.03 + 0.15 * (1 - ((t * 1.15) % 1)) ** 2);
        let z = round(Math.sin(angle)) * deep * (1 - 0.55 * mane);
        const x = (fx + bx) / 2 + ((fx - bx) / 2) * a;
        const y = (fy + by) / 2 + ((fy - by) / 2) * a;
        if (t > 4) { // the face, raised from the sides of the head and cut into them
            const from = (u, v) => Math.hypot(x - u, y - v);
            const bell = (d, r) => Math.exp(-((d / r) ** 2));
            const line = (u1, v1, u2, v2, r, taper = 0) => {
                const k = Math.max(0, Math.min(1, ((x - u1) * (u2 - u1) + (y - v1) * (v2 - v1)) / ((u2 - u1) ** 2 + (v2 - v1) ** 2)));
                return bell(from(mix(u1, u2, k), mix(v1, v2, k)), r) * mix(1, Math.sin(k * Math.PI), taper);
            };
            const cheek = from(0.128, 0.69);
            const eye = from(0.198, 0.8);
            const nostril = from(0.378, 0.584);
            z += Math.sign(z) * Math.min(1, (Math.abs(z) / (deep || 1)) * 1.5) * (
                0.03 * ramp(0.092, 0.062, cheek) - 0.022 * bell(cheek - 0.108, 0.014) * ramp(0.16, 0.06, x)
                - 0.03 * bell(eye, 0.03) + 0.034 * ramp(0.016, 0.004, eye) + 0.02 * line(0.15, 0.822, 0.236, 0.826, 0.012, 1)
                - 0.034 * line(0.372, 0.592, 0.386, 0.574, 0.0095) + 0.01 * bell(nostril - 0.022, 0.008)
                - 0.026 * line(0.412, 0.53, 0.318, 0.538, 0.0065)
                + 0.009 * line(0.22, 0.75, 0.355, 0.605, 0.016, 1)
            );
        }
        return [x - SET_BACK, y, z];
    }

    // Lays a grid of dots over a surface and works out which way each of them faces.
    function weave(out, start, rows, lines, surface) {
        const points = new Float32Array(rows * lines * 3);
        for (let j = 0, n = 0; j < rows; j += 1) {
            for (let i = 0; i < lines; i += 1, n += 3) points.set(surface(j, (i / lines) * TURN), n);
        }
        for (let j = 0, n = 0; j < rows; j += 1) {
            const [below, above] = [Math.max(0, j - 1) * lines, Math.min(rows - 1, j + 1) * lines];
            for (let i = 0; i < lines; i += 1, n += 1) {
                const [left, right] = [(j * lines + ((i + lines - 1) % lines)) * 3, (j * lines + ((i + 1) % lines)) * 3];
                const [low, high] = [(below + i) * 3, (above + i) * 3];
                const [ax, ay, az] = [points[high] - points[low], points[high + 1] - points[low + 1], points[high + 2] - points[low + 2]];
                const [bx, by, bz] = [points[right] - points[left], points[right + 1] - points[left + 1], points[right + 2] - points[left + 2]];
                const facing = [ay * bz - az * by, az * bx - ax * bz, ax * by - ay * bx];
                const length = Math.hypot(...facing);
                out.set([points[n * 3], points[n * 3 + 1] - 0.5, points[n * 3 + 2],
                    ...(length > 1e-9 ? facing.map((v) => v / length) : [0, j * 2 > rows ? 1 : -1, 0])], (start + n) * 6);
            }
        }
        return start + rows * lines;
    }

    const turned = (path, shape) => (j, angle) => {
        const p = [...path[j]];
        const around = angle + 2.2 * p[1]; // the lines wind a little on their way up
        if (shape) shape(p, around);
        return [p[0] * Math.cos(around), p[1], p[0] * Math.sin(around)];
    };

    function build(kind, rows, lines) {
        const out = new Float32Array(rows * lines * 6);
        if (kind === 'knight') {
            const base = Math.round(rows * 0.19);
            const ear = Math.round(rows * 0.04);
            const body = rows - base - ear * 2;
            const path = along([...foot(0.3, 0.27), [0.2, 0.19], [0.196, 0.205], [0.196, 0.212]], base);
            const spots = ribsFor(body);
            const ribs = spots.map(rib);
            const flat = (j, angle) => [path[j][0] * Math.cos(angle) - SET_BACK, path[j][1], path[j][0] * Math.sin(angle)];
            let n = weave(out, 0, base + body, lines, (j, angle) => (j < base ? flat(j, angle)
                : horse(spots[j - base], ribs[j - base], angle)));
            // The ears turn the same number of dots the other way: fewer lines, more dots on each.
            const round = Math.round(Math.sqrt(ear * lines * 0.32));
            const up = Math.floor((ear * lines) / round);
            [1, -1].forEach((side) => {
                const end = n + ear * lines;
                weave(out, n, up, round, (j, angle) => {
                    const k = (j + 0.5) / up;
                    const r = 0.027 * (1 - k) ** 0.8 * (1 + 0.75 * Math.sin(k * 3.1));
                    const lean = Math.cos(angle) * r;
                    return [0.066 + 0.03 * k * k - 0.022 * k + lean - SET_BACK, 0.888 + 0.122 * k - lean * 0.35, side * (0.06 + 0.026 * k) + Math.sin(angle) * r * 0.6];
                });
                for (let i = n + up * round; i < end; i += 1) out.copyWithin(i * 6, n * 6, n * 6 + 6); // a few left over
                n = end;
            });
            return out;
        }

        const { outline, shape } = TURNED[kind];
        if (kind !== 'king') {
            weave(out, 0, rows, lines, turned(along(outline, rows), shape));
            return out;
        }
        const cross = Math.round(rows * 0.07);
        let n = weave(out, 0, rows - cross, lines, turned(along(outline, rows - cross)));
        const round = 40;
        const arm = Math.floor((cross * lines) / 4 / round);
        [[0, 1], [1, 0], [0, -1], [-1, 0]].forEach(([dx, dy]) => {
            n = weave(out, n, arm, round, (j, angle) => {
                const t = (j + 0.5) / arm;
                const wide = Math.cos(angle) * (0.0115 + 0.019 * t ** 2.2);
                return [dx * t * 0.054 + dy * wide, 0.946 + dy * t * 0.054 - dx * wide, Math.sin(angle) * 0.0135 * (1 - t ** 14)];
            });
        });
        for (; n < rows * lines; n += 1) out.copyWithin(n * 6, 0, 6);
        return out;
    }

    return { build };
})();
