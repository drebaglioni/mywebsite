// The draggable dot cloud on the homepage: a slice of a gyroid surface, drawn as WebGL points.
(() => {
    const wide = matchMedia('(min-width: 769px)');
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
    const canvas = document.getElementById('cloud');
    const title = document.querySelector('h1');

    const FOV = Math.tan(Math.PI / 8); // half of 45 degrees
    const CAMERA = [4.4, 0, 22.5];
    const HOME = [2.48, 0.01, -0.62];
    const RADIUS = 12.7; // rough size of the cloud, for grabbing it
    const FLOATS = 8; // position, normal, two random seeds

    const vertexShader = `
        uniform mat3 uRotation;
        uniform vec3 uOffset;
        uniform vec2 uLens;
        uniform vec2 uPointer;
        uniform float uTime;
        attribute vec3 aPosition;
        attribute vec3 aNormal;
        attribute vec2 aSeed;
        varying float vSeed;
        varying float vDepth;

        void main() {
            float pulse = sin(uTime * 0.58 + aSeed.x * 6.2831 + aPosition.y * 0.08);
            float shimmer = cos(uTime * 0.81 + aSeed.x * 4.9 + aPosition.x * 0.05);
            vec3 p = aPosition + aNormal * (pulse * 0.07 + shimmer * 0.03);
            p.x += uPointer.x * (0.14 + aSeed.x * 0.12);
            p.y += uPointer.y * (0.11 + (1.0 - aSeed.x) * 0.10);

            vec3 view = uRotation * p + uOffset;
            float depth = 36.0 / -view.z;
            float size = (0.68 + aSeed.y * 2.2 + sin(uTime * 1.08 + aSeed.x * 8.0) * 0.18) * depth;
            gl_PointSize = clamp(size, 0.65, 4.2);
            gl_Position = vec4(view.xy * uLens, 0.0, -view.z);

            vSeed = aSeed.x;
            vDepth = clamp(depth / 7.0, 0.0, 1.0);
        }
    `;

    const fragmentShader = `
        precision mediump float;
        varying float vSeed;
        varying float vDepth;

        void main() {
            float dist = length(gl_PointCoord - 0.5);
            if (dist > 0.5) discard;
            float blend = clamp(vSeed * 0.64 + vDepth * 0.58, 0.0, 1.0);
            vec3 color = mix(vec3(0.02, 0.08, 0.30), vec3(0.03, 0.22, 0.66), blend);
            float alpha = (1.0 - smoothstep(0.0, 0.5, dist)) * (0.68 + vDepth * 0.30);
            gl_FragColor = vec4(color * alpha, alpha);
        }
    `;

    // Walk a grid and keep the dots that sit on sin(x)cos(y) + sin(y)cos(z) + sin(z)cos(x) = 0.
    function buildPoints() {
        const K = 1.18;
        const TARGET = 85000;
        const OFFSETS = [[0, 0, 0], [0.5, 0.25, 0.75], [0.25, 0.75, 0.5], [0.75, 0.5, 0.25], [0.33, 0.66, 0.11]];

        // Each axis is independent, so its sines and cosines only need working out once.
        const axis = (count, half, dim) => OFFSETS.map((offset) => {
            const step = (2 * half) / (count - 1);
            const at = Float64Array.from({ length: count }, (_, i) => i * step - half + (offset[dim] - 0.5) * step * 0.72);
            return { at, sin: at.map((v) => Math.sin(K * v)), cos: at.map((v) => Math.cos(K * v)) };
        });
        const xs = axis(120, 7.4, 0);
        const ys = axis(98, 6, 1);
        const zs = axis(86, 5.3, 2);

        const found = [];
        for (let i = 0; i < 120; i += 1) {
            for (let j = 0; j < 98; j += 1) {
                for (let l = 0; l < 86; l += 1) {
                    for (let p = 0; p < 5; p += 1) {
                        const x = xs[p].at[i], y = ys[p].at[j], z = zs[p].at[l];
                        const ax = Math.abs(x), ay = Math.abs(y), az = Math.abs(z);
                        if (ax > 5.5 || ay > 4.4 || az > 3.9 || ax * 0.58 + ay * 0.78 + az * 0.92 > 7.05) continue;

                        const sx = xs[p].sin[i], cx = xs[p].cos[i];
                        const sy = ys[p].sin[j], cy = ys[p].cos[j];
                        const sz = zs[p].sin[l], cz = zs[p].cos[l];
                        if (Math.abs(sx * cy + sy * cz + sz * cx) > 0.092) continue;

                        found.push(x, y, z, cx * cy - sz * sx, cy * cz - sx * sy, cz * cx - sy * sz);
                    }
                }
            }
        }

        const keep = Math.min(1, TARGET / (found.length / 6));
        const points = new Float32Array((found.length / 6) * FLOATS);
        let n = 0;
        for (let i = 0; i < found.length; i += 6) {
            if (Math.random() > keep) continue;
            const nx = found[i + 3] / 1.74, ny = found[i + 4] / 1.9, nz = found[i + 5] / 1.24;
            const length = Math.hypot(nx, ny, nz) || 1;
            points.set([
                found[i] * 1.74, found[i + 1] * 1.9, found[i + 2] * 1.24,
                nx / length, ny / length, nz / length,
                Math.random(), Math.random()
            ], n);
            n += FLOATS;
        }
        return points.subarray(0, n);
    }

    function createRenderer() {
        const gl = canvas.getContext('webgl', { antialias: false, depth: false });
        if (!gl) return null;

        const program = gl.createProgram();
        [[gl.VERTEX_SHADER, vertexShader], [gl.FRAGMENT_SHADER, fragmentShader]].forEach(([type, source]) => {
            const shader = gl.createShader(type);
            gl.shaderSource(shader, source);
            gl.compileShader(shader);
            gl.attachShader(program, shader);
        });
        gl.linkProgram(program);
        if (!gl.getProgramParameter(program, gl.LINK_STATUS)) return null;
        gl.useProgram(program);

        const points = buildPoints();
        gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
        gl.bufferData(gl.ARRAY_BUFFER, points, gl.STATIC_DRAW);
        [['aPosition', 3, 0], ['aNormal', 3, 12], ['aSeed', 2, 24]].forEach(([name, size, offset]) => {
            const location = gl.getAttribLocation(program, name);
            gl.enableVertexAttribArray(location);
            gl.vertexAttribPointer(location, size, gl.FLOAT, false, FLOATS * 4, offset);
        });
        gl.enable(gl.BLEND);
        gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);

        const uniform = (name) => gl.getUniformLocation(program, name);
        const uRotation = uniform('uRotation'), uOffset = uniform('uOffset'), uLens = uniform('uLens');
        const uPointer = uniform('uPointer'), uTime = uniform('uTime');

        return {
            resize() {
                const ratio = Math.min(devicePixelRatio || 1, 1.75);
                canvas.width = Math.round(innerWidth * ratio);
                canvas.height = Math.round(innerHeight * ratio);
                gl.viewport(0, 0, canvas.width, canvas.height);
                gl.uniform2f(uLens, innerHeight / (innerWidth * FOV), 1 / FOV);
            },
            draw(time, spin, position, look) {
                const a = Math.cos(spin.x), b = Math.sin(spin.x);
                const c = Math.cos(spin.y), d = Math.sin(spin.y);
                const e = Math.cos(spin.z), f = Math.sin(spin.z);
                gl.uniformMatrix3fv(uRotation, false, [
                    c * e, a * f + b * e * d, b * f - a * e * d,
                    -c * f, a * e - b * f * d, b * e + a * f * d,
                    d, -b * c, a * c
                ]);
                gl.uniform3f(uOffset, position[0] - CAMERA[0], position[1] - CAMERA[1], position[2] - CAMERA[2]);
                gl.uniform2f(uPointer, look.x, look.y);
                gl.uniform1f(uTime, time);
                gl.clear(gl.COLOR_BUFFER_BIT);
                gl.drawArrays(gl.POINTS, 0, points.length / FLOATS);
            }
        };
    }

    let renderer;
    let frame = 0;
    let last = 0;
    let drag = null;
    const pointer = { x: 0, y: 0 };
    const look = { x: 0, y: 0 };
    const spin = { x: 0.10, y: 0.33, z: -0.08 };
    const pulled = { x: 0, y: 0, toX: 0, toY: 0 };
    const shift = { x: 0, y: 0 };

    const clamp = (value, limit) => Math.max(-limit, Math.min(limit, value));
    const position = () => [
        HOME[0] + look.x * 0.46 + pulled.x,
        HOME[1] + look.y * 0.24 + pulled.y,
        HOME[2]
    ];
    const pixelsPerUnit = () => innerHeight / (2 * FOV * (CAMERA[2] - HOME[2]));

    function animate(now) {
        frame = requestAnimationFrame(animate);
        // Measured in 60ths of a second so it moves at the same speed on every screen.
        const ticks = Math.min((now - last) / (1000 / 60), 6);
        last = now;
        const ease = (rate) => 1 - (1 - rate) ** ticks;

        look.x += (pointer.x - look.x) * ease(0.03);
        look.y += (pointer.y - look.y) * ease(0.03);
        pulled.x += (pulled.toX - pulled.x) * ease(drag ? 0.36 : 0.12);
        pulled.y += (pulled.toY - pulled.y) * ease(drag ? 0.36 : 0.12);
        spin.x += (-0.08 + look.y * 0.34 - spin.x) * ease(0.048);
        spin.y += (0.36 + look.x * 0.52 - spin.y) * ease(0.048);
        spin.z += 0.0009 * ticks;
        shift.x += (look.x * -4.5 - shift.x) * ease(0.07);
        shift.y += (look.y * -4.5 - shift.y) * ease(0.07);

        title.style.transform = `translate3d(${shift.x.toFixed(2)}px, ${shift.y.toFixed(2)}px, 0)`;
        renderer.draw(now / 1000, spin, position(), look);
    }

    function overCloud(event) {
        const [x, y] = position();
        const scale = pixelsPerUnit();
        const reach = Math.max(96, RADIUS * scale);
        const dx = (event.clientX - innerWidth / 2 - (x - CAMERA[0]) * scale) / (reach * 0.72);
        const dy = (event.clientY - innerHeight / 2 + (y - CAMERA[1]) * scale) / (reach * 0.58);
        return dx * dx + dy * dy <= 1;
    }

    function endDrag() {
        drag = null;
        document.body.classList.remove('is-dragging');
    }

    function update() {
        if (wide.matches && !reducedMotion.matches) {
            if (renderer === undefined) renderer = createRenderer();
            if (!renderer) return;
            renderer.resize();
            if (!frame) {
                last = performance.now();
                frame = requestAnimationFrame(animate);
            }
        } else {
            cancelAnimationFrame(frame);
            frame = 0;
            endDrag();
            title.style.transform = '';
        }
    }

    document.addEventListener('pointermove', (event) => {
        if (!frame) return;
        pointer.x = (event.clientX / innerWidth - 0.5) * 2;
        pointer.y = (event.clientY / innerHeight - 0.5) * 2;
        if (drag) {
            const scale = pixelsPerUnit();
            pulled.toX = clamp(drag.fromX + (event.clientX - drag.x) / scale, 5.8);
            pulled.toY = clamp(drag.fromY + (drag.y - event.clientY) / scale, 3.8);
        }
        document.body.classList.toggle('is-grabbable', Boolean(drag) || (event.target === canvas && overCloud(event)));
    }, { passive: true });

    canvas.addEventListener('pointerdown', (event) => {
        if (!frame || !overCloud(event)) return;
        drag = { x: event.clientX, y: event.clientY, fromX: pulled.toX, fromY: pulled.toY };
        document.body.classList.add('is-dragging');
        canvas.setPointerCapture(event.pointerId);
        event.preventDefault();
    });
    canvas.addEventListener('lostpointercapture', endDrag);

    addEventListener('resize', update, { passive: true });
    reducedMotion.addEventListener('change', update);
    update();
})();
