// Home: giant chess pieces adrift. Each is a surface woven from dots (scripts/pieces.js), and the dots do not
// quite hold. They lift off in veils and break away when stirred, and every few seconds one of the pieces
// comes apart and gathers as another. Pick a piece up and throw it, or click it to break it.
(() => {
    const canvas = document.getElementById('shape');
    const stage = document.querySelector('.stage');
    const name = document.querySelector('.name');
    const header = document.querySelector('.site-header');
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');

    const MARKS = 16; // how many recent pointer movements are still stirring the dots
    const [ROWS, LINES] = innerWidth <= 760 ? [480, 120] : [520, 140]; // dots on each line, lines on each piece
    const DOTS = ROWS * LINES;

    const vertexShader = `
        uniform vec2 uView;            // the canvas, in pixels
        uniform float uTime;
        uniform float uPixel;
        uniform float uReach;
        uniform vec4 uMenu;            // left, top, right, bottom
        uniform vec4 uMarks[${MARKS}]; // where the pointer passed, and which way

        uniform mat3 uTurned;
        uniform vec2 uYaw;             // of the piece it is, and of the one it is becoming
        uniform vec2 uCentre;
        uniform float uSize;
        uniform float uOwn;            // so no two pieces wear away in the same places
        uniform float uArrive;         // 0 = loose dust, 1 = the piece
        uniform float uChange;         // 0 = the piece it is, 1 = the next one
        uniform float uShed;           // how freely the dots lift off
        uniform vec2 uWake;            // how far they trail when it moves quickly

        attribute vec3 aFrom;
        attribute vec3 aFromFacing;
        attribute vec3 aTo;
        attribute vec3 aToFacing;
        attribute vec3 aSeed;
        varying float vNear;
        varying float vSeed;
        varying float vAlpha;

        const vec3 WIND = vec3(-0.9, 0.23, 0.09);

        float patches(vec3 p) {
            return 0.5 + 0.25 * sin(p.x * 5.1 + p.y * 3.7 + 1.3) * cos(p.y * 6.3 - p.z * 4.1)
                + 0.25 * sin(p.z * 7.3 + p.x * 2.9 - p.y * 5.2);
        }

        vec3 current(vec3 p) {
            return vec3(sin(p.y * 7.0 + p.z * 3.0) + 0.5 * sin(p.y * 17.0 + 1.0),
                sin(p.x * 6.0 - p.z * 5.0 + 2.0) + 0.5 * cos(p.x * 15.0),
                cos(p.x * 5.0 + p.y * 4.0) + 0.5 * sin(p.z * 13.0));
        }

        vec3 spun(vec3 p, float angle) {
            float c = cos(angle);
            float s = sin(angle);
            return vec3(c * p.x + s * p.z, p.y, c * p.z - s * p.x);
        }

        void main() {
            // A change blows through the piece from the lee side, taking it in patches.
            float late = (0.5 + aFrom.x * 0.9 - aFrom.y * 0.25) * 0.5 + patches(aFrom * 1.3 + uOwn) * 0.35 + aSeed.x * 0.15;
            float k = clamp(uChange * 1.8 - clamp(late, 0.0, 1.0) * 0.8, 0.0, 1.0);
            float loose = sin(k * 3.1416);
            float over = smoothstep(0.2, 0.8, k);
            float wring = loose * 1.1 * aFrom.y;
            vec3 body = mix(spun(aFrom, uYaw.x + wring), spun(aTo, uYaw.y + wring), over);
            vec3 facing = uTurned * mix(spun(aFromFacing, uYaw.x + wring), spun(aToFacing, uYaw.y + wring), over);
            vec3 at = uTurned * body;
            facing = normalize(facing + 0.0001);

            // On the lee side the surface lifts off in veils: whole lines at first, then loose dust.
            vec3 downwind = normalize(WIND);
            float lee = smoothstep(-0.3, 0.75, dot(facing, downwind));
            float worn = smoothstep(0.42, 0.9, patches(body * 1.55 + uOwn + uTime * vec3(0.05, -0.07, 0.04)));
            float want = uShed * lee * worn * mix(1.0, 0.18, smoothstep(0.24, 0.38, body.y)); // crowns stay mostly whole
            float pull = want * (1.0 + (aSeed.x - 0.5) * 0.5 * want);
            vec3 scatter = aSeed - 0.5;
            at += WIND * pow(pull, 1.9) + current(at * 0.75 + downwind * pull * 0.5 + uTime * 0.03) * 0.13 * pull * pull
                + scatter * 0.2 * pull * pull * pull;

            // A few dots leave for good. They drift off, fade, and start again from the surface.
            float life = fract(uTime * 0.06 * (0.7 + 0.6 * aSeed.z) + aSeed.y);
            float leaves = step(aSeed.x, want * 0.2);
            at += leaves * (WIND * pow(life, 1.2) * (0.4 + aSeed.z * 0.9) + current(at * 0.8 + downwind * life) * 0.15 * life);

            float adrift = pow(1.0 - uArrive, 2.0);
            at += loose * loose * (current(at * 0.55 + uTime * 0.06) * 0.2 + WIND * (0.12 + aSeed.z * 0.3) + scatter * 0.16);
            at += adrift * (current(body * 0.5) * 0.5 + WIND * (aSeed.z * 0.7 - 0.25) + scatter * 0.24);

            float lens = 2.6 / (2.6 - min(at.z, 1.6));
            vec2 spot = uCentre + vec2(at.x, -at.y) * uSize * lens;
            spot -= uWake * (0.25 + aSeed.x * aSeed.x * 1.5);

            vec2 stir = vec2(0.0);
            for (int i = 0; i < ${MARKS}; i += 1) {
                vec2 gap = spot - uMarks[i].xy;
                stir += uMarks[i].zw * exp(-dot(gap, gap) / uReach);
            }
            float push = length(stir);
            stir *= min(1.0, 80.0 / (push + 0.001));
            push = min(push, 80.0);
            spot += stir * (0.3 + aSeed.y * 1.2) + scatter.xy * push * 1.7;

            float free = max(max(pull, leaves), max(loose, min(1.0, push / 60.0)));
            vNear = clamp(at.z * 1.5 + 0.5, 0.0, 1.0);
            vSeed = aSeed.x;
            // Light falls from the upper left. The shaded side is drawn with heavier dots, like an engraving.
            float shade = mix(1.0 - smoothstep(-0.35, 0.95, dot(facing, vec3(-0.451, 0.621, 0.641))), 0.5, free);
            float front = mix(smoothstep(-0.3, 0.35, facing.z), 0.7, free);
            // The dots thin out behind the menu so its letters stay readable.
            vec2 off = max(max(uMenu.xy - spot, spot - uMenu.zw), 0.0);
            vAlpha = mix(0.2, 1.0, front) * mix(0.62, 1.0, vNear) * mix(1.0, 0.55, pull)
                * mix(1.0, smoothstep(0.0, 0.05, life) * (1.0 - life * life), leaves)
                * smoothstep(0.0, 0.6, uArrive) * mix(0.16, 1.0, smoothstep(0.0, 40.0, length(off)));
            gl_PointSize = uPixel * mix(0.95, 2.45, front * (0.3 + 0.7 * vNear)) * mix(0.74, 1.42, shade) * (0.78 + aSeed.y * 0.5) * lens;
            gl_Position = vec4(spot.x / uView.x * 2.0 - 1.0, 1.0 - spot.y / uView.y * 2.0, 0.0, 1.0);
        }
    `;

    const fragmentShader = `
        precision mediump float;
        varying float vNear;
        varying float vSeed;
        varying float vAlpha;

        void main() {
            float far = length(gl_PointCoord - 0.5);
            if (far > 0.5) discard;
            vec3 ink = mix(vec3(0.20, 0.40, 0.95), vec3(0.0, 0.11, 0.62), clamp(vNear * 0.9 + vSeed * 0.25 - 0.1, 0.0, 1.0));
            float alpha = (1.0 - smoothstep(0.28, 0.5, far)) * vAlpha;
            gl_FragColor = vec4(ink * alpha, alpha);
        }
    `;

    const gl = canvas.getContext('webgl', { antialias: false, depth: false, powerPreference: 'high-performance' });
    if (!gl) return; // No 3D support: the name stands on its own.

    const seeds = Float32Array.from({ length: DOTS * 3 }, Math.random);
    let uniform = null;
    let place = null;
    let menu = null; // left, top, right, bottom
    let menuGoal = null;
    let seedBuffer = null;
    let woven = {};

    function setUp() {
        const program = gl.createProgram();
        [[gl.VERTEX_SHADER, vertexShader], [gl.FRAGMENT_SHADER, fragmentShader]].forEach(([type, source]) => {
            const shader = gl.createShader(type);
            gl.shaderSource(shader, source);
            gl.compileShader(shader);
            gl.attachShader(program, shader);
        });
        gl.linkProgram(program);
        if (!gl.getProgramParameter(program, gl.LINK_STATUS)) return false;
        gl.useProgram(program);
        const list = (source, word) => [...source.matchAll(new RegExp(`${word} \\w+ (\\w+)`, 'g'))].map((match) => match[1]);
        uniform = Object.fromEntries(list(vertexShader, 'uniform').map((key) => [key, gl.getUniformLocation(program, key)]));
        place = Object.fromEntries(list(vertexShader, 'attribute').map((key) => [key, gl.getAttribLocation(program, key)]));
        Object.values(place).forEach((location) => gl.enableVertexAttribArray(location));
        woven = {};
        seedBuffer = gl.createBuffer();
        gl.bindBuffer(gl.ARRAY_BUFFER, seedBuffer);
        gl.bufferData(gl.ARRAY_BUFFER, seeds, gl.STATIC_DRAW);
        gl.vertexAttribPointer(place.aSeed, 3, gl.FLOAT, false, 0, 0);
        gl.enable(gl.BLEND);
        gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
        return true;
    }

    function weave(kind) {
        if (!woven[kind]) {
            woven[kind] = gl.createBuffer();
            gl.bindBuffer(gl.ARRAY_BUFFER, woven[kind]);
            gl.bufferData(gl.ARRAY_BUFFER, chessPieces.build(kind, ROWS, LINES), gl.STATIC_DRAW);
        }
        return woven[kind];
    }

    if (!setUp()) return;

    const CHANGE = 3.4; // seconds for a piece to come apart and gather as the next
    const REST = 5.2;   // and between one change and the next

    let width = 0;
    let height = 0;
    let ratio = 1;
    let time = 0;
    let last = 0;
    let frame = 0;
    let grip = null;
    let pointer = null;
    let untilChange = 4.2;
    let slow = 0;
    let thin = 1; // 2 = every other line, for machines that cannot keep up
    let turn = 0;

    // Each piece drifts about its own station and leans its own way. Upright screens have room for one.
    const makePiece = (kind) => ({ kind, yaw: Math.random() * 6, spin: 0 });
    const bodies = ['knight', 'king'].map((kind, i) => ({
        now: makePiece(kind), next: null, change: 0, own: i * 2.7 + 0.4, arrive: -i * 0.22,
        home: { x: 0, y: 0 }, size: 1, lean: 0, nod: 0, looks: 1, aside: 0,
        at: { x: 0, y: 0 }, speed: { x: 0, y: 0 }, // measured in heights of the piece
        roll: 0, pitch: 0, rolling: 0, pitching: 0
    }));
    const waiting = ['queen', 'rook', 'bishop', 'pawn'];
    let shown = bodies;

    const marks = Array.from({ length: MARKS }, () => ({ x: 0, y: 0, dx: 0, dy: 0, age: 9 }));
    const markData = new Float32Array(MARKS * 4);
    let markAt = 0;

    const between = (value, low, high) => Math.max(low, Math.min(high, value));

    // Most pieces turn on the spot for ever. The knight keeps its profile to the room and only looks about.
    const gaze = (body) => (body.looks > 0 ? -0.42 : -2.72) + 0.4 * Math.sin(time * 0.23 + body.own);

    function turnPiece(piece, body, seconds) {
        if (piece.kind === 'knight') piece.spin += ((gaze(body) - piece.yaw) * 1.5 - piece.spin * 1.6) * seconds;
        else piece.spin += (0.2 - piece.spin) * (1 - Math.exp(-seconds / 1.7));
        piece.yaw += piece.spin * seconds;
    }

    function breakUp(body) {
        if (body.next || body.arrive < 1) return;
        body.next = makePiece(waiting.shift());
        if (body.next.kind === 'knight') body.next.yaw = gaze(body);
        waiting.push(body.now.kind);
        untilChange = Math.max(untilChange, CHANGE + 1.2);
    }

    function move(seconds) {
        time += seconds;
        untilChange -= seconds;
        if (untilChange <= 0) {
            const body = shown[(turn += 1) % shown.length];
            untilChange = 1;
            if (body !== grip?.body && !body.next) {
                breakUp(body);
                untilChange = CHANGE + REST;
            }
        }

        shown.forEach((body) => {
            const { at, speed, own } = body;
            const held = grip?.body === body;
            body.arrive = Math.min(1, body.arrive + seconds / 1.8);
            if (body.next) {
                body.change += seconds / CHANGE;
                if (body.change >= 1) [body.now, body.next, body.change] = [body.next, null, 0];
            }

            // The room is never quite still: a slow current carries the pieces about. On a narrow screen a knight
            // keeps nearer its spot, or its nose would leave the page.
            const sway = body.aside && [body.now, body.next].some((piece) => piece?.kind === 'knight') ? 0.45 : 1;
            const goal = held ? { x: at.x + (pointer.x - grip.x - centreOf(body).x) / body.size, y: at.y + (pointer.y - grip.y - centreOf(body).y) / body.size } : {
                x: sway * (0.075 * Math.sin(time * 0.17 + own) + 0.03 * Math.sin(time * 0.41 + own * 2)),
                y: 0.028 * Math.sin(time * 0.23 + own * 1.7) + 0.012 * Math.sin(time * 0.47 + own)
            };
            // Thrown, a piece glides. The further out it gets, the harder it is drawn back, so it never leaves.
            // A narrow screen gives it less room.
            const room = Math.min(1, width / (1.5 * body.size));
            const pull = held ? 90 : 0.9 + (6 / room) * Math.max(0, Math.hypot(at.x, at.y) - 0.2 * room);
            const drag = Math.exp(-(held ? 13 : 0.62 + 1.3 * Math.hypot(speed.x, speed.y)) * seconds);
            ['x', 'y'].forEach((key) => {
                speed[key] = between((speed[key] + (goal[key] - at[key]) * pull * seconds) * drag, -3, 3);
                at[key] += speed[key] * seconds;
            });

            // It rights itself like a buoy, however far it has tumbled.
            const lean = body.lean + 0.13 * Math.sin(time * 0.21 + own * 1.3);
            const nod = body.nod + 0.12 * Math.sin(time * 0.19 + own * 2.1);
            body.rolling = (body.rolling + Math.sin(lean - body.roll) * (held ? 0.4 : 1.3) * seconds) * Math.exp(-0.55 * seconds);
            body.pitching = (body.pitching + Math.sin(nod - body.pitch) * 1.6 * seconds) * Math.exp(-0.8 * seconds);
            body.roll += body.rolling * seconds;
            body.pitch += body.pitching * seconds;
            turnPiece(body.now, body, seconds);
            if (body.next) turnPiece(body.next, body, seconds);
        });

        marks.forEach((mark, i) => {
            mark.age += seconds;
            const strength = mark.age < 0.1 ? mark.age / 0.1 : Math.exp(-(((mark.age - 0.1) / 1.25) ** 2));
            markData.set([mark.x, mark.y, mark.dx * strength, mark.dy * strength], i * 4);
        });
    }

    function centreOf(body) {
        // A knight's nose reaches further than the other pieces, so on a narrow screen it stands to one side.
        const aside = (piece) => (piece?.kind === 'knight' ? body.aside : 0);
        const k = body.next ? body.change * body.change * (3 - 2 * body.change) : 0;
        const x = body.home.x + aside(body.now) * (1 - k) + aside(body.next) * k;
        return { x: x + body.at.x * body.size, y: body.home.y + body.at.y * body.size };
    }

    function render() {
        gl.uniform1f(uniform.uTime, time);
        gl.uniform4fv(uniform.uMarks, markData);
        gl.uniform4fv(uniform.uMenu, menu);
        gl.clear(gl.COLOR_BUFFER_BIT);
        shown.forEach((body) => {
            const centre = centreOf(body);
            const [c, s] = [Math.cos(body.roll), Math.sin(body.roll)];
            const [d, t] = [Math.cos(body.pitch), Math.sin(body.pitch)];
            const next = body.next || body.now;
            const pace = Math.hypot(body.speed.x, body.speed.y);
            const wake = body.size * 0.07 * Math.min(1, pace);
            gl.uniformMatrix3fv(uniform.uTurned, false, [c, s, 0, -s * d, c * d, t, s * t, -c * t, d]);
            gl.uniform2f(uniform.uYaw, body.now.yaw, next.yaw);
            gl.uniform2f(uniform.uCentre, centre.x, centre.y);
            gl.uniform1f(uniform.uSize, body.size);
            gl.uniform1f(uniform.uPixel, ratio * between(body.size / 880, 0.72, 1.6) * (thin > 1 ? 1.25 : 1));
            gl.uniform1f(uniform.uOwn, body.own);
            gl.uniform1f(uniform.uArrive, Math.max(0, body.arrive));
            gl.uniform1f(uniform.uChange, body.change);
            gl.uniform1f(uniform.uShed, Math.min(1, 0.66 + 0.24 * Math.sin(time * 0.31 + body.own * 3) + pace * 0.5));
            gl.uniform2f(uniform.uWake, body.speed.x * wake, body.speed.y * wake);
            [[body.now, 'aFrom'], [next, 'aTo']].forEach(([piece, key]) => {
                gl.bindBuffer(gl.ARRAY_BUFFER, weave(piece.kind));
                gl.vertexAttribPointer(place[key], 3, gl.FLOAT, false, 24 * thin, 0);
                gl.vertexAttribPointer(place[`${key}Facing`], 3, gl.FLOAT, false, 24 * thin, 12);
            });
            gl.drawArrays(gl.POINTS, 0, DOTS / thin);
        });
    }

    function animate(now) {
        frame = requestAnimationFrame(animate);
        const seconds = between((now - last) / 1000, 0, 0.1);
        last = now;
        slow = seconds > 0.04 ? slow + 1 : Math.max(0, slow - 1);
        if (slow > 40) thin = 2;
        // Small steps keep the physics steady when the screen is slow.
        const steps = Math.ceil(seconds / 0.02) || 1;
        for (let i = 0; i < steps; i += 1) move(seconds / steps);
        menu = menu.map((side, i) => side + (menuGoal[i] - side) * (1 - Math.exp(-seconds * 7)));
        render();
    }

    function drawStill() {
        shown.forEach((body) => {
            body.arrive = 1;
            [body.roll, body.pitch] = [body.lean, body.nod];
            if (body.now.kind === 'knight') body.now.yaw = gaze(body);
        });
        render();
    }

    // Where each piece belongs: across, down, height of the piece, lean, nod, and which way a knight looks.
    function resize() {
        width = stage.clientWidth;
        height = stage.clientHeight;
        ratio = Math.min(devicePixelRatio || 1, 2);
        const upright = height > width;
        const above = name.offsetTop; // the room over the name
        const full = upright ? Math.min(above * 1.18, width * 1.62) : between(above * 1.8, height * 0.95, width * 0.72);
        const middle = 70 + full / 2; // the crowns stay clear of the menu
        const stations = upright
            ? [[0.5, Math.max(middle, above * 0.56), 1, 0.04, 0.1, 1]]
            : [[0.7, middle, 1, 0.02, 0.1, 1], [0.27, middle * 1.05, 1.02, 0.25, 0.26, 1]];
        shown = bodies.slice(0, stations.length);
        stations.forEach(([x, y, size, lean, nod, looks], i) => {
            const body = bodies[i];
            if (body.size === 1) [body.roll, body.pitch, body.now.yaw] = [lean, nod, body.now.kind === 'knight' ? (looks > 0 ? -0.42 : -2.72) : body.now.yaw];
            Object.assign(body, { home: { x: x * width, y }, size: size * full, lean, nod, looks, aside: upright ? -0.1 * width * looks : 0 });
        });

        const pixels = [width, canvas.clientHeight].map((length) => Math.round(length * ratio));
        if (canvas.width !== pixels[0] || canvas.height !== pixels[1]) [canvas.width, canvas.height] = pixels; // this also wipes it
        gl.viewport(0, 0, ...pixels);
        gl.uniform2f(uniform.uView, width, canvas.clientHeight);
        gl.uniform1f(uniform.uReach, (innerWidth <= 760 ? 44 : 64) ** 2);
        findMenu();
        if (reducedMotion.matches) drawStill();
    }

    // The dots make room for the menu, whether it is the pawn or the words.
    function findMenu() {
        const [pawn, words] = [header.querySelector('.pawn'), header.querySelector('.site-links')].map((part) => part.getBoundingClientRect());
        const open = header.classList.contains('is-open') || (header.classList.contains('is-arriving') && width > 760);
        menuGoal = [open ? Math.min(pawn.left, words.left) : pawn.left, open ? Math.min(pawn.top, words.top) : pawn.top, pawn.right, open ? Math.max(pawn.bottom, words.bottom) : pawn.bottom];
        menu = menu || menuGoal.slice();
        if (!reducedMotion.matches) return;
        menu = menuGoal.slice();
        if (shown.length) render();
    }

    function updateMotion() {
        cancelAnimationFrame(frame);
        if (reducedMotion.matches) {
            drawStill();
        } else if (!document.hidden) {
            last = performance.now();
            frame = requestAnimationFrame(animate);
        }
    }

    // How deep inside a piece a point is: 0 outside, 1 on its middle line.
    function depth(body, x, y) {
        const centre = centreOf(body);
        const [c, s] = [Math.cos(body.roll), Math.sin(body.roll)];
        const [dx, dy] = [(x - centre.x) / body.size, (centre.y - y) / body.size];
        const [px, py] = [dx * c + dy * s, dy * c - dx * s]; // as if it stood straight
        let away = Math.hypot(px, py - between(py, -0.4, 0.4));
        if (body.now.kind === 'knight') {
            const k = between((px * body.looks + 0.02) / 0.4, 0, 1);
            away = Math.min(away, Math.hypot(px * body.looks - k * 0.36, py - 0.28 + k * 0.26));
        }
        return between((0.25 - away) / 0.12, 0, 1);
    }

    function under(event) {
        let found = null;
        shown.forEach((body) => {
            const deep = depth(body, event.clientX, event.clientY);
            if (deep > (found?.deep || 0)) found = { body, deep };
        });
        return found;
    }

    function letGo(event) {
        if (event.pointerId !== grip?.id) return;
        const { body, moved } = grip;
        grip = null;
        document.body.classList.remove('is-dragging');
        if (event.type === 'pointerup' && moved < 8) breakUp(body);
    }

    document.addEventListener('pointermove', (event) => {
        if (grip && event.pointerId !== grip.id) return; // a second finger
        const from = pointer || { x: event.clientX, y: event.clientY };
        const dx = event.clientX - from.x;
        const dy = event.clientY - from.y;
        pointer = { x: event.clientX, y: event.clientY };
        if (reducedMotion.matches) return;

        const found = grip ? { body: grip.body, deep: 1 } : under(event);
        if (found) {
            const { body, deep } = found;
            const centre = centreOf(body);
            const hold = (grip ? 5 : 0.5) * deep;
            const [sx, sy] = [dx / body.size, dy / body.size];
            const [rx, ry] = [(pointer.x - centre.x) / body.size, (pointer.y - centre.y) / body.size];
            // Pushed off centre, it swings; pushed across, it turns.
            body.rolling = between(body.rolling - (rx * sy - ry * sx) * hold, -4, 4);
            body.pitching = between(body.pitching + sy * hold * 0.35, -2, 2);
            body.now.spin = between(body.now.spin + sx * hold, -4, 4);
            if (grip) {
                grip.moved += Math.hypot(dx, dy);
            } else {
                body.speed.x += sx * 0.12 * deep;
                body.speed.y += sy * 0.12 * deep;
            }
        }
        if (!grip) {
            const length = Math.hypot(dx, dy);
            if (length > 1) {
                const push = Math.min(54, length * 1.9) / length;
                marks[markAt] = { x: event.clientX, y: event.clientY, dx: dx * push, dy: dy * push, age: 0 };
                markAt = (markAt + 1) % MARKS;
            }
            document.body.classList.toggle('is-grabbable', Boolean(found));
        }
    }, { passive: true });

    // A new touch, or the mouse coming back from elsewhere, is not a sweep across the page.
    const lose = () => { if (!grip) pointer = null; };
    document.addEventListener('pointerdown', lose, { passive: true, capture: true });
    document.documentElement.addEventListener('pointerleave', lose);

    canvas.addEventListener('pointerdown', (event) => {
        const found = !reducedMotion.matches && !grip && under(event);
        if (!found) return;
        const centre = centreOf(found.body);
        pointer = { x: event.clientX, y: event.clientY };
        grip = { id: event.pointerId, body: found.body, x: event.clientX - centre.x, y: event.clientY - centre.y, moved: 0 };
        document.body.classList.add('is-dragging');
        canvas.setPointerCapture(event.pointerId);
    });
    canvas.addEventListener('pointerup', letGo);
    canvas.addEventListener('pointercancel', letGo);

    canvas.addEventListener('webglcontextlost', (event) => {
        event.preventDefault();
        cancelAnimationFrame(frame);
    });
    canvas.addEventListener('webglcontextrestored', () => {
        if (!setUp()) return;
        resize();
        updateMotion();
    });

    addEventListener('resize', resize, { passive: true });
    header.addEventListener('menuchange', findMenu);
    document.addEventListener('visibilitychange', updateMotion);
    reducedMotion.addEventListener('change', updateMotion);
    document.fonts.ready.then(resize); // the menu changes width when its typeface arrives

    resize();
    updateMotion();

    // Weave the pieces still to come one at a time, between frames, so none of them holds up a change.
    const ahead = [...waiting];
    const weaveAhead = () => {
        if (!ahead.length || reducedMotion.matches) return;
        weave(ahead.shift());
        setTimeout(weaveAhead, 250);
    };
    setTimeout(weaveAhead, 2600);
})();
