// The home sculpture: a dotted gyroid drawn twice each frame. The near half goes on a
// canvas above the name and the whole form goes below it, so the letters sit inside it.
(() => {
    const back = document.getElementById('sculpture-back');
    const front = document.getElementById('sculpture-front');
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
    const isPhone = () => innerWidth <= 760;

    const LENS = Math.tan(Math.PI / 8); // half of a 45 degree view
    const CAMERA_Z = 22.5;
    const REST = { x: 0, y: 0.4, z: -0.62 };
    const FLOATS = 8; // per dot: position, normal, two random seeds

    const vertexShader = `
        uniform mat3 uRotation;
        uniform vec3 uOffset;
        uniform vec2 uLens;
        uniform vec2 uPointer;
        uniform float uTime;
        uniform float uIntro;
        uniform float uPixel;
        uniform float uFrontOnly;
        attribute vec3 aPosition;
        attribute vec3 aNormal;
        attribute vec2 aSeed;
        varying float vSeed;
        varying float vDepth;

        void main() {
            float pulse = sin(uTime * 0.58 + aSeed.x * 6.2831 + aPosition.y * 0.08);
            float shimmer = cos(uTime * 0.81 + aSeed.x * 4.9 + aPosition.x * 0.05);
            // Dots drift in from a loose cloud and settle into the form.
            float gather = pow(1.0 - uIntro, 3.0) * (3.0 + aSeed.x * 9.0);
            vec3 at = aPosition + aNormal * (pulse * 0.07 + shimmer * 0.03 + gather);
            at.x += uPointer.x * (0.14 + aSeed.x * 0.12);
            at.y += uPointer.y * (0.11 + (1.0 - aSeed.x) * 0.10);

            vec3 view = uRotation * at + uOffset;
            float depth = 36.0 / -view.z;
            float size = (0.68 + aSeed.y * 2.2 + sin(uTime * 1.08 + aSeed.x * 8.0) * 0.18) * depth;
            gl_PointSize = clamp(size, 0.65, 4.2) * uPixel;
            gl_Position = vec4(view.xy * uLens, 0.0, -view.z);
            if (uFrontOnly > 0.5 && view.z < uOffset.z + 0.6) gl_Position = vec4(2.0, 2.0, 2.0, 1.0);

            vSeed = aSeed.x;
            vDepth = clamp(depth / 7.0, 0.0, 1.0);
        }
    `;

    const fragmentShader = `
        precision mediump float;
        uniform float uFade;
        varying float vSeed;
        varying float vDepth;

        void main() {
            float dist = length(gl_PointCoord - 0.5);
            if (dist > 0.5) discard;
            float blend = clamp(vSeed * 0.64 + vDepth * 0.58, 0.0, 1.0);
            vec3 color = mix(vec3(0.0, 0.09, 0.42), vec3(0.0, 0.24, 0.86), blend);
            float alpha = (1.0 - smoothstep(0.12, 0.5, dist)) * (0.72 + vDepth * 0.28) * uFade;
            gl_FragColor = vec4(color * alpha, alpha);
        }
    `;

    // Walk a grid and keep the dots that sit on sin(x)cos(y) + sin(y)cos(z) + sin(z)cos(x) = 0.
    function buildDots(target) {
        const K = 1.18;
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

        // Thinning by this hash, rather than at random, is what gives the dots their woven look.
        const hash = (i, j, l, p) => {
            const h = (i * 73856093) ^ (j * 19349663) ^ (l * 83492791) ^ (p * 2654435761);
            return ((h ^ (h >>> 13)) >>> 0) / 4294967295;
        };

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

                        found.push(x, y, z, cx * cy - sz * sx, cy * cz - sx * sy, cz * cx - sy * sz, hash(i, j, l, p));
                    }
                }
            }
        }

        const keep = Math.min(1, target / (found.length / 7));
        const dots = new Float32Array((found.length / 7) * FLOATS);
        let n = 0;
        for (let i = 0; i < found.length; i += 7) {
            if (found[i + 6] > keep) continue;
            const nx = found[i + 3] / 1.74, ny = found[i + 4] / 1.9, nz = found[i + 5] / 1.24;
            const length = Math.hypot(nx, ny, nz) || 1;
            dots.set([
                found[i] * 1.74, found[i + 1] * 1.9, found[i + 2] * 1.24,
                nx / length, ny / length, nz / length,
                Math.random(), Math.random()
            ], n);
            n += FLOATS;
        }
        return dots.subarray(0, n);
    }

    const gl = back.getContext('webgl', { antialias: false, depth: false, powerPreference: 'high-performance' });
    if (!gl) return; // No 3D support: the name stands on its own.

    const program = gl.createProgram();
    [[gl.VERTEX_SHADER, vertexShader], [gl.FRAGMENT_SHADER, fragmentShader]].forEach(([type, source]) => {
        const shader = gl.createShader(type);
        gl.shaderSource(shader, source);
        gl.compileShader(shader);
        gl.attachShader(program, shader);
    });
    gl.linkProgram(program);
    if (!gl.getProgramParameter(program, gl.LINK_STATUS)) return;
    gl.useProgram(program);

    const dots = buildDots(isPhone() ? 34000 : 85000);
    gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
    gl.bufferData(gl.ARRAY_BUFFER, dots, gl.STATIC_DRAW);
    [['aPosition', 3, 0], ['aNormal', 3, 12], ['aSeed', 2, 24]].forEach(([name, size, offset]) => {
        const location = gl.getAttribLocation(program, name);
        gl.enableVertexAttribArray(location);
        gl.vertexAttribPointer(location, size, gl.FLOAT, false, FLOATS * 4, offset);
    });
    gl.enable(gl.BLEND);
    gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);

    const uniform = Object.fromEntries(
        ['uRotation', 'uOffset', 'uLens', 'uPointer', 'uTime', 'uIntro', 'uFade', 'uPixel', 'uFrontOnly']
            .map((name) => [name, gl.getUniformLocation(program, name)])
    );
    const frontContext = front.getContext('2d');

    const spin = { x: 0.1, y: 0.33, z: -0.08 };
    const pointer = { x: 0, y: 0 };
    const look = { x: 0, y: 0 };
    const pull = { x: 0, y: 0, toX: 0, toY: 0 };
    let drag = null;
    let frame = 0;
    let last = 0;
    let time = 0;
    let intro = 0; // 0 to 1 over the first 1.8 seconds

    const clamp = (value, limit) => Math.max(-limit, Math.min(limit, value));

    function drawDots(frontOnly) {
        gl.uniform1f(uniform.uFrontOnly, frontOnly ? 1 : 0);
        gl.clear(gl.COLOR_BUFFER_BIT);
        gl.drawArrays(gl.POINTS, 0, dots.length / FLOATS);
    }

    function render() {
        const a = Math.cos(spin.x), b = Math.sin(spin.x);
        const c = Math.cos(spin.y), d = Math.sin(spin.y);
        const e = Math.cos(spin.z), f = Math.sin(spin.z);
        gl.uniformMatrix3fv(uniform.uRotation, false, [
            c * e, a * f + b * e * d, b * f - a * e * d,
            -c * f, a * e - b * f * d, b * e + a * f * d,
            d, -b * c, a * c
        ]);
        gl.uniform3f(uniform.uOffset, REST.x + look.x * 0.46 + pull.x, REST.y + look.y * 0.24 + pull.y, REST.z - CAMERA_Z);
        gl.uniform2f(uniform.uPointer, look.x, look.y);
        gl.uniform1f(uniform.uTime, time);
        gl.uniform1f(uniform.uIntro, intro);
        gl.uniform1f(uniform.uFade, intro);

        drawDots(true);
        frontContext.clearRect(0, 0, front.width, front.height);
        frontContext.drawImage(back, 0, 0);
        drawDots(false);
    }

    function drawStill() {
        Object.assign(spin, { x: -0.08, y: 0.36, z: -0.08 });
        intro = 1;
        render();
    }

    function animate(now) {
        frame = requestAnimationFrame(animate);
        // Measured in 60ths of a second so it moves at the same speed on every screen.
        const elapsed = Math.min(now - last, 100);
        const ticks = elapsed / (1000 / 60);
        const ease = (rate) => 1 - (1 - rate) ** ticks;
        last = now;
        time += elapsed / 1000;
        intro = Math.min(1, intro + elapsed / 1800);

        look.x += (pointer.x - look.x) * ease(0.03);
        look.y += (pointer.y - look.y) * ease(0.03);
        pull.x += (pull.toX - pull.x) * ease(drag ? 0.36 : 0.12);
        pull.y += (pull.toY - pull.y) * ease(drag ? 0.36 : 0.12);
        spin.x += (-0.08 + look.y * 0.34 - spin.x) * ease(0.048);
        spin.y += (0.36 + look.x * 0.52 - spin.y) * ease(0.048);
        spin.z += 0.0009 * ticks;
        render();
    }

    function resize() {
        const phone = isPhone();
        const ratio = Math.min(devicePixelRatio || 1, phone ? 2 : 1.75);
        back.width = front.width = Math.floor(innerWidth * ratio);
        back.height = front.height = Math.floor(innerHeight * ratio);
        gl.viewport(0, 0, back.width, back.height);
        gl.uniform2f(uniform.uLens, innerHeight / (innerWidth * LENS), 1 / LENS);
        gl.uniform1f(uniform.uPixel, phone ? 1.25 : Math.max(1, ratio * 0.8));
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

    function overSculpture(event) {
        const dx = (event.clientX / innerWidth - 0.5) / 0.4;
        const dy = (event.clientY / innerHeight - 0.5) / 0.46;
        return dx * dx + dy * dy <= 1;
    }

    function endDrag(event) {
        if (event.pointerId !== drag?.id) return;
        drag = null;
        document.body.classList.remove('is-dragging');
    }

    document.addEventListener('pointermove', (event) => {
        pointer.x = (event.clientX / innerWidth - 0.5) * 2;
        pointer.y = (event.clientY / innerHeight - 0.5) * 2;
        if (event.pointerId === drag?.id) {
            const unit = (2 * LENS * CAMERA_Z) / innerHeight;
            pull.toX = clamp(drag.fromX + (event.clientX - drag.x) * unit, 5.8);
            pull.toY = clamp(drag.fromY + (drag.y - event.clientY) * unit, 3.8);
        } else {
            document.body.classList.toggle('is-grabbable', overSculpture(event));
        }
    }, { passive: true });

    back.addEventListener('pointerdown', (event) => {
        if (!overSculpture(event)) return;
        drag = { id: event.pointerId, x: event.clientX, y: event.clientY, fromX: pull.toX, fromY: pull.toY };
        document.body.classList.add('is-dragging');
        back.setPointerCapture(event.pointerId);
    });
    back.addEventListener('pointerup', endDrag);
    back.addEventListener('pointercancel', endDrag);

    addEventListener('resize', resize, { passive: true });
    document.addEventListener('visibilitychange', updateMotion);
    reducedMotion.addEventListener('change', updateMotion);

    resize();
    updateMotion();
})();
