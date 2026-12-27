// Home: one shape, adrift. It is a slice of a Calabi-Yau manifold, the form string theory gives to the
// hidden dimensions of space. The slice lives in four dimensions, so as it turns it folds through itself.
// Stir it with the pointer, or pick it up and throw it.
(() => {
    const canvas = document.getElementById('shape');
    const stage = document.querySelector('.stage');
    const name = document.querySelector('.name');
    const links = document.querySelectorAll('.site-links, .site-header .menu-button');
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');

    const FLOATS = 6; // per dot: a point in four dimensions, two random seeds
    const MARKS = 14; // how many recent pointer movements are still stirring the dots

    const vertexShader = `
        uniform vec4 uAcross;   // how it is turned: two complex numbers for each half of the shape
        uniform vec4 uUp;
        uniform vec2 uView;     // the canvas, in pixels
        uniform vec2 uCentre;
        uniform float uRadius;
        uniform vec2 uWake;     // how far the dots trail when it moves quickly
        uniform float uArrive;  // 0 = loose dust, 1 = the shape
        uniform float uPixel;
        uniform vec4 uMenu;     // left, top, right, bottom
        uniform vec4 uMarks[${MARKS}]; // where the pointer passed, and which way
        uniform float uReach;
        attribute vec4 aPoint;
        attribute vec2 aSeed;
        varying float vNear;
        varying float vSeed;
        varying float vAlpha;

        vec2 times(vec2 a, vec2 b) { return vec2(a.x * b.x - a.y * b.y, a.x * b.y + a.y * b.x); }

        void main() {
            vec2 across = times(uAcross.xy, aPoint.xy) + times(uAcross.zw, aPoint.zw);
            vec2 up = times(uUp.xy, aPoint.xy) + times(uUp.zw, aPoint.zw);
            vec3 at = vec3(across.x, up.x, (across.y + up.y) * 0.7071) / 1.57;
            float lens = 3.4 / (3.4 - at.z);
            vec2 spot = uCentre + vec2(at.x, -at.y) * uRadius * lens;

            vec2 loose = vec2(fract(aSeed.x * 17.31 + aSeed.y), fract(aSeed.y * 23.7 + aSeed.x)) - 0.5;
            spot += loose * uRadius * 1.5 * pow(1.0 - uArrive, 3.0);
            spot -= uWake * (0.25 + aSeed.x * aSeed.x * 1.5);

            vec2 stir = vec2(0.0);
            for (int i = 0; i < ${MARKS}; i += 1) {
                vec2 gap = spot - uMarks[i].xy;
                stir += uMarks[i].zw * exp(-dot(gap, gap) / uReach);
            }
            stir *= min(1.0, 60.0 / (length(stir) + 0.001));
            spot += stir * (0.35 + aSeed.y * 1.1) + loose * length(stir) * 1.1;

            vNear = clamp(at.z * 0.5 + 0.5, 0.0, 1.0);
            vSeed = aSeed.x;
            // The dots thin out behind the menu so its letters stay readable.
            vec2 off = max(max(uMenu.xy - spot, spot - uMenu.zw), 0.0);
            vAlpha = mix(0.42, 1.0, vNear) * uArrive * mix(0.2, 1.0, smoothstep(0.0, 40.0, length(off)));
            gl_PointSize = uPixel * mix(0.9, 2.62, vNear * vNear) * (0.72 + aSeed.y * 0.62) * lens;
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

    // The surface is every pair of complex numbers with a^5 + b^5 = 1, laid out as 25 patches.
    function buildDots(across, down) {
        const N = 5;
        const dots = new Float32Array(N * N * across * down * FLOATS);
        const root = (re, im, turn) => {
            const size = Math.hypot(re, im) ** (2 / N);
            const angle = (Math.atan2(im, re) * 2 + turn * 2 * Math.PI) / N;
            return [size * Math.cos(angle), size * Math.sin(angle)];
        };
        let n = 0;
        for (let i = 0; i < across; i += 1) {
            for (let j = 0; j < down; j += 1) {
                const x = ((i + 0.5) / across) * 2 - 1;
                const y = ((j + 0.5) / down) * (Math.PI / 2);
                for (let a = 0; a < N; a += 1) {
                    for (let b = 0; b < N; b += 1) {
                        dots.set([
                            ...root(Math.cosh(x) * Math.cos(y), Math.sinh(x) * Math.sin(y), a),
                            ...root(Math.sinh(x) * Math.cos(y), Math.cosh(x) * Math.sin(y), b),
                            Math.random(), Math.random()
                        ], n);
                        n += FLOATS;
                    }
                }
            }
        }
        return dots;
    }

    const gl = canvas.getContext('webgl', { antialias: false, depth: false, powerPreference: 'high-performance' });
    if (!gl) return; // No 3D support: the name stands on its own.

    const dots = innerWidth <= 760 ? buildDots(46, 40) : buildDots(64, 56);
    let uniform = null;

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
        gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
        gl.bufferData(gl.ARRAY_BUFFER, dots, gl.STATIC_DRAW);
        [['aPoint', 4, 0], ['aSeed', 2, 16]].forEach(([key, size, offset]) => {
            const location = gl.getAttribLocation(program, key);
            gl.enableVertexAttribArray(location);
            gl.vertexAttribPointer(location, size, gl.FLOAT, false, FLOATS * 4, offset);
        });
        gl.enable(gl.BLEND);
        gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
        uniform = Object.fromEntries(['uAcross', 'uUp', 'uView', 'uCentre', 'uRadius', 'uWake', 'uArrive', 'uPixel', 'uMenu',
            'uMarks', 'uReach'].map((key) => [key, gl.getUniformLocation(program, key)]));
        return true;
    }
    if (!setUp()) return;

    let width = 0;
    let height = 0;
    let ratio = 1;
    let radius = 1;                   // of the shape, in pixels
    const home = { x: 0, y: 0 };      // the spot it drifts around

    // Distances below are measured in radii, so it moves the same way on every screen.
    const at = { x: 0, y: 0 };
    const speed = { x: 0, y: 0 };
    const spin = { x: 0.5, y: 1.4 };  // it arrives turning, then settles into a slow tumble
    const turned = { x: 0.9, y: 0.7 };
    let arrive = 0;
    let time = 0;
    let last = 0;
    let frame = 0;
    let grip = null;
    let pointer = null;

    const marks = Array.from({ length: MARKS }, () => ({ x: 0, y: 0, dx: 0, dy: 0, age: 9 }));
    const markData = new Float32Array(MARKS * 4);
    let markAt = 0;

    const between = (value, low, high) => Math.max(low, Math.min(high, value));

    function move(seconds) {
        time += seconds;
        arrive = Math.min(1, arrive + seconds / 1.9);

        // The room is never quite still: a slow current carries the shape about.
        const current = {
            x: 0.27 * Math.sin(time * 0.17) + 0.08 * Math.sin(time * 0.41 + 1.3),
            y: 0.11 * Math.sin(time * 0.21 + 0.6) + 0.05 * Math.sin(time * 0.47)
        };
        const goal = grip ? { x: (pointer.x - grip.x - home.x) / radius, y: (pointer.y - grip.y - home.y) / radius } : current;
        // Thrown, it glides. The further out it gets, the harder it is drawn back, so it never leaves.
        const pull = grip ? 90 : 0.9 + 4 * Math.max(0, Math.hypot(at.x, at.y) - 0.35);
        const drag = Math.exp(-(grip ? 13 : 0.62 + 1.1 * Math.hypot(speed.x, speed.y)) * seconds);
        ['x', 'y'].forEach((key) => {
            speed[key] = between((speed[key] + (goal[key] - at[key]) * pull * seconds) * drag, -4, 4);
            at[key] += speed[key] * seconds;
        });

        const settle = 1 - Math.exp(-seconds / 1.7);
        spin.x += (0.07 + 0.05 * Math.sin(time * 0.13) - spin.x) * settle;
        spin.y += (0.13 - spin.y) * settle;
        turned.x += spin.x * seconds;
        turned.y += spin.y * seconds;

        marks.forEach((mark, i) => {
            mark.age += seconds;
            const strength = mark.age < 0.1 ? mark.age / 0.1 : Math.exp(-(((mark.age - 0.1) / 0.95) ** 2));
            markData.set([mark.x, mark.y, mark.dx * strength, mark.dy * strength], i * 4);
        });
    }

    function render() {
        // Two halves, each a complex number: blend them, turn each one, then tilt the result. Turning
        // it only in these ways avoids the few directions from which it would look like a plain ball.
        const blend = 0.62 + 0.36 * Math.sin(time * 0.083 - 0.6);
        const tilt = 0.3 * Math.sin(time * 0.057 + 0.4);
        const [c, d] = [Math.cos(blend), Math.sin(blend)];
        const [ax, ay] = [Math.cos(turned.y), -Math.sin(turned.y)];
        const [bx, by] = [Math.cos(turned.x), Math.sin(turned.x)];
        const across = [ax * c, ay * c, -ay * d, ax * d];
        const up = [-by * d, bx * d, bx * c, by * c];
        const [e, f] = [Math.cos(tilt), Math.sin(tilt)];
        gl.uniform4fv(uniform.uAcross, across.map((value, i) => value * e - up[i] * f));
        gl.uniform4fv(uniform.uUp, across.map((value, i) => value * f + up[i] * e));
        gl.uniform2f(uniform.uCentre, home.x + at.x * radius, home.y + at.y * radius);
        // Only a real throw shakes the dots loose, so the lines stay fine while it drifts.
        const wake = radius * 0.05 * Math.min(1, Math.hypot(speed.x, speed.y) / 1.4);
        gl.uniform2f(uniform.uWake, speed.x * wake, speed.y * wake);
        gl.uniform1f(uniform.uArrive, arrive);
        gl.uniform4fv(uniform.uMarks, markData);
        gl.clear(gl.COLOR_BUFFER_BIT);
        gl.drawArrays(gl.POINTS, 0, dots.length / FLOATS);
    }

    function animate(now) {
        frame = requestAnimationFrame(animate);
        const seconds = between((now - last) / 1000, 0, 0.1);
        last = now;
        // Small steps keep the physics steady when the screen is slow.
        const steps = Math.ceil(seconds / 0.02) || 1;
        for (let i = 0; i < steps; i += 1) move(seconds / steps);
        render();
    }

    function drawStill() {
        arrive = 1;
        render();
    }

    function resize() {
        const phone = innerWidth <= 760;
        width = stage.clientWidth;
        height = stage.clientHeight;
        ratio = Math.min(devicePixelRatio || 1, 2);
        const upright = height > width;
        radius = upright ? Math.min(width * 0.64, height * 0.42) : Math.min(height * 0.64, width * 0.44);
        home.x = width * (upright ? 0.52 : 0.57);
        home.y = name.offsetTop * (upright ? 0.54 : 0.76); // its heart stays clear of the name
        const pixels = [width, canvas.clientHeight].map((length) => Math.round(length * ratio));
        if (canvas.width !== pixels[0] || canvas.height !== pixels[1]) [canvas.width, canvas.height] = pixels; // this also wipes it
        gl.viewport(0, 0, ...pixels);
        gl.uniform2f(uniform.uView, width, canvas.clientHeight);
        gl.uniform1f(uniform.uRadius, radius);
        gl.uniform1f(uniform.uReach, (phone ? 40 : 58) ** 2);
        gl.uniform1f(uniform.uPixel, ratio * between(radius / 460, 0.72, 1.3));
        const menu = [...links].map((link) => link.getBoundingClientRect()).find((box) => box.width) || { left: 0, top: -99, right: 0, bottom: -99 };
        gl.uniform4f(uniform.uMenu, menu.left - 4, menu.top + 8, menu.right + 4, menu.bottom - 8);
        if (reducedMotion.matches) drawStill();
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

    // 0 away from the shape, 1 at its heart.
    function closeness(event) {
        const away = Math.hypot(event.clientX - home.x - at.x * radius, event.clientY - home.y - at.y * radius) / radius;
        return between((1.05 - away) / 0.6, 0, 1);
    }

    function letGo(event) {
        if (event.pointerId !== grip?.id) return;
        grip = null;
        document.body.classList.remove('is-dragging');
    }

    document.addEventListener('pointermove', (event) => {
        if (grip && event.pointerId !== grip.id) return; // a second finger
        const from = pointer || { x: event.clientX, y: event.clientY };
        const dx = event.clientX - from.x;
        const dy = event.clientY - from.y;
        pointer = { x: event.clientX, y: event.clientY };
        if (reducedMotion.matches) return;

        const touch = grip ? 1 : closeness(event);
        const hold = grip ? 1.3 : 0.22 * touch;
        spin.x = between(spin.x + (dy / radius) * hold, -3, 3);
        spin.y = between(spin.y + (dx / radius) * hold, -3, 3);
        if (!grip) {
            // Passing through it stirs the dots and gives the whole thing a nudge.
            speed.x += (dx / radius) * 0.09 * touch;
            speed.y += (dy / radius) * 0.09 * touch;
            const length = Math.hypot(dx, dy);
            if (length > 1) {
                const push = Math.min(46, length * 1.6) / length;
                marks[markAt] = { x: event.clientX, y: event.clientY, dx: dx * push, dy: dy * push, age: 0 };
                markAt = (markAt + 1) % MARKS;
            }
            document.body.classList.toggle('is-grabbable', touch > 0);
        }
    }, { passive: true });

    // A new touch, or the mouse coming back from elsewhere, is not a sweep across the page.
    const lose = () => { if (!grip) pointer = null; };
    document.addEventListener('pointerdown', lose, { passive: true, capture: true });
    document.documentElement.addEventListener('pointerleave', lose);

    canvas.addEventListener('pointerdown', (event) => {
        if (reducedMotion.matches || grip || !closeness(event)) return;
        pointer = { x: event.clientX, y: event.clientY };
        grip = { id: event.pointerId, x: event.clientX - home.x - at.x * radius, y: event.clientY - home.y - at.y * radius };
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
    document.addEventListener('visibilitychange', updateMotion);
    reducedMotion.addEventListener('change', updateMotion);
    document.fonts.ready.then(resize); // the menu changes width when its typeface arrives

    resize();
    updateMotion();
})();
