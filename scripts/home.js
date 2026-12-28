// Home: drawings, statues and chess pieces adrift, slowly taking turns. Each is engraved in lines (assets/shapes) with
// dots strung along them, fine in the light and heavy in the shadows, and the dots do not quite hold. They lift off in
// veils and break away when stirred, and now and then one thing comes apart and gathers as another. Pick it up and
// throw it, or click it to break it. The ink is black, and the name is a lamp: it lights them from below.
(() => {
    const canvas = document.getElementById('shape');
    const stage = document.querySelector('.stage');
    const name = document.querySelector('.name');
    const header = document.querySelector('.site-header');
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');

    const MARKS = 16; // how many recent pointer movements are still stirring the dots
    const DOTS = innerWidth <= 760 ? 132000 : 174000; // on each thing
    const FEW = 3; // every third dot is enough to work out what stands in front of what

    // In the order they take their turns. For each: the set it belongs to, since no two of a set share the page; how
    // wide it looks at one tall, and on an upright screen where it may run off the sides; how much taller than the rest
    // it is, if it runs off the page below; which way it looks when it has the page to itself; its best side; its nod;
    // the gap between its lines, and its dots where those are finer; how easily the wind lifts them; and the part that
    // stays whole, a place on it and how far round. All can look either way, mirrored, except the statues: those are
    // fixed.
    const THINGS = {
        hermanubis: { set: 'statue', wide: 0.6, tall: 1.2, way: 1, fixed: true, look: 0.1, nod: 0.03, gap: 0.003, loose: 0.5, face: [0.04, 0.32, 0.05, 0.26] },
        cape: { set: 'drawing', wide: 0.54, way: -1, look: 0.08, nod: 0.05, gap: 0.0034, dot: 0.0027, loose: 0.34, face: [-0.04, 0.32, 0, 0.25] },
        king: { set: 'chess', wide: 0.42, way: 1, look: 0.22, nod: 0.12, gap: 0.0025, loose: 0.32, gloss: 1, face: [0, 0.3, 0, 0.3] },
        hounds: { set: 'statue', wide: 1.02, slim: 0.82, way: -1, fixed: true, look: 0.1, nod: 0.03, gap: 0.003, loose: 0.5, face: [0, 0.32, 0, 0.32] },
        man: { set: 'drawing', wide: 0.6, way: 1, look: 0.08, nod: 0.05, gap: 0.0069, dot: 0.0019, loose: 0.34, face: [-0.15, 0.25, 0, 0.2] },
        glycon: { set: 'statue', wide: 0.84, slim: 0.72, way: 1, fixed: true, look: 0.1, nod: 0.03, gap: 0.003, loose: 0.5, face: [0.04, 0.38, 0.05, 0.22] },
        knight: { set: 'chess', wide: 0.62, way: 1, look: 0.2, nod: 0.08, gap: 0.0028, dot: 0.0032, loose: 0.32, gloss: 1, face: [0.1, 0.3, 0, 0.3] },
        pair: { set: 'drawing', wide: 0.86, way: 1, look: 0.08, nod: 0.05, gap: 0.0069, dot: 0.0027, loose: 0.34, face: [0, 0.3, 0, 0.3] },
        penelope: { set: 'statue', wide: 0.88, slim: 0.68, way: -1, fixed: true, look: 0.1, nod: 0.03, gap: 0.0036, loose: 0.5, face: [-0.1, 0.24, 0.05, 0.34] },
        queen: { set: 'chess', wide: 0.47, way: 1, look: 0.1, nod: 0.14, gap: 0.0025, loose: 0.32, gloss: 1, face: [0, 0.3, 0, 0.3] }
    };

    const vertexShader = `
        uniform vec2 uView;            // the canvas, in pixels
        uniform float uTime;
        uniform float uDot;            // how wide a dot is at full ink
        uniform float uReach;
        uniform vec4 uMenu;            // left, top, right, bottom
        uniform vec2 uLamp;            // the top of the name, and how far up its light reaches
        uniform vec4 uMarks[${MARKS}]; // where the pointer passed, and which way

        uniform mat3 uTurned;
        uniform vec2 uYaw;             // of the thing it is, and of the one it is becoming
        uniform vec2 uMirror;          // -1 = the other way round
        uniform vec2 uScale;
        uniform vec2 uCentre;
        uniform float uLooks;          // 1 = to the right, -1 = to the left
        uniform float uSize;
        uniform float uOwn;            // so no two things wear away in the same places
        uniform float uArrive;         // 0 = loose dust, 1 = the thing
        uniform float uChange;         // 0 = the thing it is, 1 = the next one
        uniform vec4 uFace;            // what stays whole on the thing it is, and how far round it
        uniform vec4 uNextFace;        // and on the next one
        uniform float uShed;           // how freely the dots lift off
        uniform float uGloss;          // 0 = marble or paper, 1 = polished wood
        uniform vec2 uSparse;          // 1 = every other line is left out
        uniform vec2 uWake;            // how far they trail when it moves quickly
        uniform float uSplat;          // above 0: only note how near each dot is, in discs this wide
        uniform sampler2D uNear;       // those notes, so its near side can hide its far side
        uniform sampler2D uAhead;      // and those of whatever stands in front of it

        attribute vec3 aFrom;
        attribute vec4 aFromFacing; // and 1 if it shows on both sides, like paper
        attribute vec3 aFromShade;  // its ink, or how deep it lies; how far it is in shadow; and 1 on every other line
        attribute vec3 aTo;
        attribute vec4 aToFacing;
        attribute vec3 aToShade;
        attribute vec3 aSeed;
        varying float vNear;
        varying float vSeed;
        varying float vAlpha;
        varying float vTone;
        varying float vGlow;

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

        // Whether something stands in front of a dot. Asked at three places round it, so nothing hides more than itself.
        float hidden(vec2 sheet, float near, vec2 aside) {
            vec4 note = texture2D(uNear, sheet + aside * 3.0 / uView);
            float ahead = (dot(note.rg, vec2(255.0 / 256.0, 1.0 / 256.0)) - 0.5) * 3.0 - near;
            return step(0.5, note.a) * smoothstep(0.012, 0.03, ahead);
        }

        void main() {
            vec3 from = aFrom * vec3(uMirror.x, 1.0, 1.0);
            vec3 to = aTo * vec3(uMirror.y, 1.0, 1.0);
            vec3 WIND = vec3(-0.9 * uLooks, 0.23, 0.09); // from the side it looks to, so its face stays whole
            // A change blows through from the lee side, taking it in patches.
            float late = (0.5 + from.x * 0.9 - from.y * 0.25) * 0.5 + patches(from * 1.3 + uOwn) * 0.35 + aSeed.x * 0.15;
            float k = clamp(uChange * 1.8 - clamp(late, 0.0, 1.0) * 0.8, 0.0, 1.0);
            float loose = sin(k * 3.1416);
            float over = smoothstep(0.2, 0.8, k);
            float wring = loose * 1.1 * from.y;
            vec3 body = mix(spun(from, uYaw.x + wring) * uScale.x, spun(to, uYaw.y + wring) * uScale.y, over);
            vec3 facing = uTurned * mix(spun(aFromFacing.xyz * vec3(uMirror.x, 1.0, 1.0), uYaw.x + wring), spun(aToFacing.xyz * vec3(uMirror.y, 1.0, 1.0), uYaw.y + wring), over);
            vec3 at = uTurned * body;
            facing = normalize(facing + 0.0001);
            float paper = mix(aFromFacing.w, aToFacing.w, over);
            if (paper > 0.5 && facing.z < 0.0) facing = -facing;

            // On the lee side the surface lifts off in veils: whole lines at first, then loose dust.
            vec3 downwind = normalize(WIND);
            float lee = smoothstep(-0.1, 0.85, dot(facing, downwind));
            float worn = smoothstep(0.42, 0.9, patches(body * 1.55 + uOwn + uTime * vec3(0.05, -0.07, 0.04)));
            float whole = mix(smoothstep(0.75, 1.5, distance(aFrom, uFace.xyz) / uFace.w), smoothstep(0.75, 1.5, distance(aTo, uNextFace.xyz) / uNextFace.w), over);
            // Only some of the dots go, so the thing itself keeps its shape.
            float want = uShed * lee * worn * whole * step(aSeed.z, 0.4);
            float pull = want * (0.1 + 1.9 * aSeed.x * aSeed.x);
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
            gl_Position = vec4(spot.x / uView.x * 2.0 - 1.0, 1.0 - spot.y / uView.y * 2.0, -at.z / 3.0, 1.0);
            if (uSplat > 0.0) {
                vNear = at.z / 3.0 + 0.5;
                vAlpha = -1.0;
                gl_PointSize = uSplat * lens;
                if (max(free, adrift) > 0.3) gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
                return;
            }
            vec2 sheet = gl_Position.xy * 0.5 + 0.5;
            float behind = min(min(hidden(sheet, at.z, vec2(1.3, 0.4)), hidden(sheet, at.z, vec2(-1.0, 0.9))), hidden(sheet, at.z, vec2(-0.3, -1.3)));
            behind *= 1.0 - smoothstep(0.2, 0.7, free);
            behind = max(behind, step(0.5, texture2D(uAhead, sheet).a));
            vNear = clamp(at.z * 1.5 + 0.5, 0.0, 1.0);
            vSeed = aSeed.x;
            vec2 shade = mix(aFromShade.xy, aToShade.xy, over);
            float open = 1.0 - shade.x;
            float lit = max(0.0, dot(facing, normalize(vec3(0.55 * uLooks, 0.62, 0.56)))) * (1.0 - shade.y);
            float sky = 0.5 + 0.5 * facing.y;
            float edge = pow(1.0 - max(facing.z, 0.0), 4.0);
            // Marble: a strong light from above, a soft one from the sky, and a little thrown back from the far side.
            float thrown = max(0.0, dot(facing, normalize(vec3(-0.7 * uLooks, -0.3, 0.55))));
            float marble = 1.0 - 0.80 * lit - open * open * (0.05 + 0.14 * sky + 0.12 * thrown);
            marble = max(marble, 0.6 * edge);
            // Polished wood: dark all over, with a tall window and a thin strip of light mirrored in it.
            vec3 mirror = vec3(2.0 * facing.z * facing.xy, 2.0 * facing.z * facing.z - 1.0);
            float side = mirror.x * uLooks;
            float high = smoothstep(-0.5, -0.3, mirror.y) * (1.0 - smoothstep(0.55, 0.75, mirror.y));
            float window = smoothstep(0.42, 0.66, side) * (1.0 - smoothstep(0.78, 0.94, side)) * high;
            float strip = smoothstep(0.66, 0.78, -side) * (1.0 - smoothstep(0.90, 0.98, -side)) * high;
            float wood = 0.94 - open * (0.18 * lit + 0.10 * sky) - open * open * ((0.40 + 0.36 * lit) * window + 0.30 * strip + 0.35 * edge);
            // Paper: the pen is all ink.
            float page = 1.0 - open * min(1.0, 0.12 + 1.02 * lit + 0.16 * max(0.0, dot(facing, normalize(vec3(uLooks * 0.5, -0.55, 0.7)))));
            page = max(page, 0.55 * edge);
            float tone = clamp(mix(mix(marble, wood, uGloss), page, paper), 0.0, 1.0);
            // What faces down towards the name catches its orange, less and less the further up it is. Just over the
            // letters it stays dark, so they keep their edges.
            float close = smoothstep(uLamp.x - uLamp.y, uLamp.x - uLamp.y * 0.2, spot.y)
                * (1.0 - 0.94 * smoothstep(uLamp.x - uLamp.y * 0.2, uLamp.x - uLamp.y * 0.05, spot.y));
            float glow = open * smoothstep(0.0, 0.75, dot(facing, normalize(vec3(-0.25 * uLooks, -0.80, 0.55)))) * close;
            tone = mix(max(tone, glow * 0.62), 0.62, free);
            vGlow = mix(min(1.0, glow * 1.7), 0.35 * close, free);
            float front = mix(smoothstep(-0.3, 0.05, facing.z), 0.7, free);
            // The dots thin out behind the menu so its letters stay readable.
            vec2 off = max(max(uMenu.xy - spot, spot - uMenu.zw), 0.0);
            vAlpha = front * mix(0.35, 1.0, smoothstep(0.02, 0.3, tone)) * mix(1.0, 0.6, pull)
                * mix(1.0, smoothstep(0.0, 0.05, life) * (1.0 - life * life), leaves)
                * smoothstep(0.0, 0.6, uArrive) * (1.0 - behind) * mix(0.16, 1.0, smoothstep(0.0, 40.0, length(off)))
                * (1.0 - mix(aFromShade.z * uSparse.x, aToShade.z * uSparse.y, over));
            if (vAlpha < 0.004) gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
            vTone = tone;
            gl_PointSize = uDot * mix(0.30, 1.42, pow(tone, 1.35)) * (0.9 + aSeed.y * 0.2) * lens;
        }
    `;

    const fragmentShader = `
        #ifdef GL_FRAGMENT_PRECISION_HIGH
        precision highp float;
        #else
        precision mediump float;
        #endif
        varying float vGlow;
        varying float vNear;
        varying float vSeed;
        varying float vAlpha;
        varying float vTone;

        void main() {
            float far = length(gl_PointCoord - 0.5);
            if (far > 0.5) discard;
            if (vAlpha < 0.0) { // a note
                float fine = vNear * 256.0;
                gl_FragColor = vec4(floor(fine) / 255.0, fract(fine), 0.0, 1.0);
                return;
            }
            vec3 ink = mix(vec3(0.22, 0.196, 0.176), vec3(0.0), clamp(vTone * 1.25 - 0.3 + vSeed * 0.12, 0.0, 1.0));
            ink = mix(ink, vec3(1.0, 0.31, 0.0), vGlow);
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
    let buffers = {};
    let notes = null; // where the near side of each thing is noted down
    const strung = {}; // the dots of every thing that has arrived
    const missing = new Set(); // those that could not be fetched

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
        buffers = {};
        seedBuffer = gl.createBuffer();
        gl.bindBuffer(gl.ARRAY_BUFFER, seedBuffer);
        gl.bufferData(gl.ARRAY_BUFFER, seeds, gl.STATIC_DRAW);
        gl.vertexAttribPointer(place.aSeed, 3, gl.FLOAT, false, 0, 0);
        gl.enable(gl.BLEND);
        gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
        gl.uniform1i(uniform.uAhead, 1);
        const texture = () => {
            const made = gl.createTexture();
            gl.bindTexture(gl.TEXTURE_2D, made);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, 1, 1, 0, gl.RGBA, gl.UNSIGNED_BYTE, null);
            [gl.TEXTURE_MIN_FILTER, gl.TEXTURE_MAG_FILTER].forEach((key) => gl.texParameteri(gl.TEXTURE_2D, key, gl.NEAREST));
            [gl.TEXTURE_WRAP_S, gl.TEXTURE_WRAP_T].forEach((key) => gl.texParameteri(gl.TEXTURE_2D, key, gl.CLAMP_TO_EDGE));
            return made;
        };
        const sheet = () => ({ picture: texture(), frame: gl.createFramebuffer() });
        notes = { blank: texture(), sheets: [sheet(), sheet()], depth: gl.createRenderbuffer(), width: 0, height: 0 };
        return true;
    }

    // One dot of the notes covers three pixels of the page each way.
    function sizeNotes() {
        const [w, h] = [Math.ceil(width / 3), Math.ceil(canvas.clientHeight / 3)];
        if (notes.width === w && notes.height === h) return;
        Object.assign(notes, { width: w, height: h });
        gl.bindRenderbuffer(gl.RENDERBUFFER, notes.depth);
        gl.renderbufferStorage(gl.RENDERBUFFER, gl.DEPTH_COMPONENT16, w, h);
        notes.work = notes.sheets.every(({ picture, frame: sheet }) => {
            gl.bindTexture(gl.TEXTURE_2D, picture);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, w, h, 0, gl.RGBA, gl.UNSIGNED_BYTE, null);
            gl.bindFramebuffer(gl.FRAMEBUFFER, sheet);
            gl.framebufferTexture2D(gl.FRAMEBUFFER, gl.COLOR_ATTACHMENT0, gl.TEXTURE_2D, picture, 0);
            gl.framebufferRenderbuffer(gl.FRAMEBUFFER, gl.DEPTH_ATTACHMENT, gl.RENDERBUFFER, notes.depth);
            return gl.checkFramebufferStatus(gl.FRAMEBUFFER) === gl.FRAMEBUFFER_COMPLETE;
        });
        gl.bindFramebuffer(gl.FRAMEBUFFER, null);
    }

    // A shape is stored as lines: where each one starts, the steps from bend to bend, and which way each bend faces.
    // This hangs the dots along them, evenly.
    function string(data) {
        const [count, bends] = new Uint32Array(data, 0, 2);
        const counts = new Uint16Array(data, 8, count);
        const starts = new Int16Array(data, 8 + count * 2, count * 3);
        const steps = new Int8Array(data, 8 + count * 8, (bends - count) * 3);
        const facings = new Int8Array(data, 8 + count * 8 + (bends - count) * 3, bends * 2);
        const shades = new Uint8Array(data, 8 + count * 8 + (bends - count) * 3 + bends * 2, bends * 2);
        const line = new Float32Array(bends * 10); // where each bend is, its facing, whether both sides show, its shades and mark
        const far = new Float64Array(bends); // how much line comes before each bend
        for (let i = 0, n = 0, step = 0; i < count; i += 1) {
            const at = [starts[i * 3], starts[i * 3 + 1], starts[i * 3 + 2]];
            for (let k = counts[i] & 0x3fff; k; k -= 1, n += 1) {
                let long = 0;
                if (k !== (counts[i] & 0x3fff)) {
                    long = Math.hypot(steps[step], steps[step + 1], steps[step + 2]) / 3000;
                    for (let axis = 0; axis < 3; axis += 1, step += 1) at[axis] += steps[step] * 10;
                }
                far[n] = (n ? far[n - 1] : 0) + long;
                let [x, y] = [facings[n * 2] / 127, facings[n * 2 + 1] / 127];
                const z = 1 - Math.abs(x) - Math.abs(y);
                if (z < 0) [x, y] = [(1 - Math.abs(y)) * (x < 0 ? -1 : 1), (1 - Math.abs(x)) * (y < 0 ? -1 : 1)];
                const scale = 32767 / Math.hypot(x, y, z);
                line.set([at[0] / 30000, at[1] / 30000, at[2] / 30000, x * scale, y * scale, z * scale,
                    counts[i] & 0x8000 ? 32767 : 0, shades[n * 2], shades[n * 2 + 1], counts[i] & 0x4000 ? 255 : 0], n * 10);
            }
        }
        const dots = new ArrayBuffer(DOTS * 24);
        const [places, sides, tones] = [new Float32Array(dots), new Int16Array(dots), new Uint8Array(dots)];
        for (let i = 0, n = 0; i < DOTS; i += 1) {
            const want = (far[bends - 1] * (i + 0.5)) / DOTS;
            while (far[n + 1] < want) n += 1;
            const k = (want - far[n]) / (far[n + 1] - far[n]);
            const along = (part) => line[n * 10 + part] * (1 - k) + line[n * 10 + 10 + part] * k;
            for (let part = 0; part < 3; part += 1) places[i * 6 + part] = along(part);
            for (let part = 0; part < 4; part += 1) sides[i * 12 + 6 + part] = along(3 + part);
            for (let part = 0; part < 3; part += 1) tones[i * 24 + 20 + part] = along(7 + part);
        }
        return dots;
    }

    function bufferOf(kind) {
        if (!buffers[kind]) {
            buffers[kind] = gl.createBuffer();
            gl.bindBuffer(gl.ARRAY_BUFFER, buffers[kind]);
            gl.bufferData(gl.ARRAY_BUFFER, strung[kind], gl.STATIC_DRAW);
        }
        return buffers[kind];
    }

    if (!setUp()) return;

    const CHANGE = 4.2; // seconds for a thing to come apart and gather as the next
    const REST = 21;    // and between one change and the next

    let width = 0;
    let height = 0;
    let ratio = 1;
    let time = 0;
    let last = 0;
    let frame = 0;
    let grip = null;
    let pointer = null;
    let untilChange = 18;
    let slow = 0;
    let thin = 1; // 2 = every other line, for machines that cannot keep up
    let turn = 0;

    // Each thing drifts about its own station and leans its own way. Upright screens have room for one.
    const makeThing = (kind) => ({ kind, yaw: 0, spin: 0 });
    const bodies = [0, 1].map((i) => ({
        now: null, next: null, change: 0, own: i * 2.7 + 0.4, arrive: -i * 0.22,
        station: null, size: 1, lean: 0, looks: 1,
        at: { x: 0, y: 0 }, speed: { x: 0, y: 0 }, // measured in sizes
        roll: 0, pitch: 0, rolling: 0, pitching: 0
    }));
    const waiting = Object.keys(THINGS);
    // They change so slowly that every visit opens on different ones.
    let visit = 0;
    try {
        visit = Number(localStorage.getItem('home-visit')) || 0;
        localStorage.setItem('home-visit', visit + 1);
    } catch { /* Not allowed to remember: it opens on the first pair. */ }
    waiting.push(...waiting.splice(0, (visit * 3) % waiting.length));
    let shown = [];

    const marks = Array.from({ length: MARKS }, () => ({ x: 0, y: 0, dx: 0, dy: 0, age: 9 }));
    const markData = new Float32Array(MARKS * 4);
    let markAt = 0;

    const between = (value, low, high) => Math.max(low, Math.min(high, value));

    // Into the page, from whichever side of it the thing is on. Statues only ever look one way.
    const looksOf = ({ kind }, body) => (THINGS[kind].fixed || !body.looks ? THINGS[kind].way : body.looks);
    const mirrorOf = (thing, body) => (THINGS[thing.kind].fixed ? 1 : looksOf(thing, body));
    const bestSide = (thing, body) => THINGS[thing.kind].look * mirrorOf(thing, body);

    // A thing arrives a little before its best side, so it shows it once it has gathered.
    const pose = (thing, body) => Object.assign(thing, { yaw: bestSide(thing, body) - looksOf(thing, body) * 0.35, spin: 0 });

    // Past this it is held back harder and harder, since its far side is not drawn.
    const wall = (off, free) => -16 * Math.sign(off) * Math.max(0, Math.abs(off) - free);

    // It sways slowly about its best side.
    function turnThing(thing, body, seconds) {
        const off = thing.yaw - bestSide(thing, body);
        const sway = 0.24 * Math.sin(time * 0.17 + body.own);
        thing.spin += ((sway - off) * 0.9 + wall(off, 0.34) - thing.spin * 1.5) * seconds;
        thing.yaw += thing.spin * seconds;
    }

    // The next in line that is not of the same set as whatever else is on the page, looking into the page if possible.
    const arrived = (kind) => strung[kind];
    const expected = (kind) => !missing.has(kind);
    function nextFor(body, such) {
        const beside = shown.filter((other) => other !== body).flatMap((other) => [other.now, other.next])
            .map((thing) => thing && THINGS[thing.kind].set);
        const fresh = (kind) => !beside.includes(THINGS[kind].set);
        const inward = (kind) => looksOf({ kind }, body) === (body.looks || THINGS[kind].way);
        const wishes = [(kind) => fresh(kind) && inward(kind), fresh, () => !waiting.some((kind) => fresh(kind) && expected(kind))];
        return wishes.map((wish) => waiting.findIndex((kind) => such(kind) && wish(kind))).find((found) => found >= 0) ?? -1;
    }

    // Only what comes next is fetched, well before its turn.
    const asked = new Set();
    function fetchAhead() {
        const wanted = shown.map((body) => {
            if (expected(body.now.kind) && !arrived(body.now.kind)) return body.now.kind;
            return reducedMotion.matches && expected(body.now.kind) ? null : waiting[nextFor(body, expected)];
        });
        wanted.filter((kind) => kind && !arrived(kind) && !asked.has(kind)).forEach(async (kind) => {
            asked.add(kind);
            try {
                const answer = await fetch(`assets/shapes/${kind}.bin?v=20270101`);
                if (!answer.ok) throw new Error(answer.status);
                strung[kind] = string(await answer.arrayBuffer());
                if (reducedMotion.matches) drawStill();
            } catch {
                missing.add(kind);
            }
            fetchAhead();
        });
    }

    function breakUp(body) {
        const ready = nextFor(body, arrived);
        if (body.next || body.arrive < 1 || ready < 0) return;
        body.next = pose(makeThing(...waiting.splice(ready, 1)), body);
        waiting.push(body.now.kind);
        fetchAhead();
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
            if (!strung[body.now.kind]) {
                const ready = nextFor(body, arrived);
                if (missing.has(body.now.kind) && ready >= 0) {
                    body.now = pose(makeThing(...waiting.splice(ready, 1)), body);
                    fetchAhead();
                }
                return;
            }
            body.arrive = Math.min(1, body.arrive + seconds / 1.8);
            if (body.next) {
                body.change += seconds / CHANGE;
                if (body.change >= 1) [body.now, body.next, body.change] = [body.next, null, 0];
            }

            // The room is never quite still: a slow current carries things about.
            const goal = held ? { x: at.x + (pointer.x - grip.x - centreOf(body).x) / body.size, y: at.y + (pointer.y - grip.y - centreOf(body).y) / body.size } : {
                x: body.stray * (0.075 * Math.sin(time * 0.17 + own) + 0.03 * Math.sin(time * 0.41 + own * 2)),
                y: 0.028 * Math.sin(time * 0.23 + own * 1.7) + 0.012 * Math.sin(time * 0.47 + own)
            };
            // Thrown, it glides. The further out it gets, the harder it is drawn back, so it never leaves.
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
            const nod = blend(body, (thing) => THINGS[thing.kind].nod) + 0.12 * Math.sin(time * 0.19 + own * 2.1);
            body.rolling = (body.rolling + Math.sin(lean - body.roll) * (held ? 0.4 : 1.3) * seconds) * Math.exp(-0.55 * seconds);
            body.pitching = (body.pitching + (Math.sin(nod - body.pitch) * 1.6 + wall(body.pitch - 0.03, 0.2)) * seconds) * Math.exp(-0.8 * seconds);
            body.roll += body.rolling * seconds;
            body.pitch += body.pitching * seconds;
            turnThing(body.now, body, seconds);
            if (body.next) turnThing(body.next, body, seconds);
        });

        marks.forEach((mark, i) => {
            mark.age += seconds;
            const strength = mark.age < 0.1 ? mark.age / 0.1 : Math.exp(-(((mark.age - 0.1) / 1.25) ** 2));
            markData.set([mark.x, mark.y, mark.dx * strength, mark.dy * strength], i * 4);
        });
    }

    // A value on its way from the thing a body is to the one it is becoming.
    function blend(body, value) {
        if (!body.next) return value(body.now);
        const k = body.change * body.change * (3 - 2 * body.change);
        return value(body.now) * (1 - k) + value(body.next) * k;
    }

    // Each thing is as big as its station allows, and floats over the name if it is not tall enough to stand behind it.
    const scaleOf = (thing, body) => body.station.fit(THINGS[thing.kind]) / body.size;
    // Lines closer than this shimmer on a coarse screen, so it gets every other one, with dots twice the size.
    const sparse = ({ kind }, body) => Number(THINGS[kind].gap * body.station.fit(THINGS[kind]) * ratio < 2.9);
    const centreOf = (body) => ({
        x: body.station.x + body.at.x * body.size,
        y: blend(body, (thing) => body.station.down(THINGS[thing.kind])) + body.at.y * body.size
    });

    // Hands the dots over: every one of them, or some at even distances.
    function dress(body, every) {
        [[body.now, 'aFrom'], [body.next || body.now, 'aTo']].forEach(([thing, key]) => {
            gl.bindBuffer(gl.ARRAY_BUFFER, bufferOf(thing.kind));
            gl.vertexAttribPointer(place[key], 3, gl.FLOAT, false, 24 * every, 0);
            gl.vertexAttribPointer(place[`${key}Facing`], 4, gl.SHORT, true, 24 * every, 12);
            gl.vertexAttribPointer(place[`${key}Shade`], 3, gl.UNSIGNED_BYTE, true, 24 * every, 20);
        });
        gl.bindBuffer(gl.ARRAY_BUFFER, seedBuffer);
        gl.vertexAttribPointer(place.aSeed, 3, gl.FLOAT, false, 12 * every, 0);
        return Math.floor(DOTS / every);
    }

    const look = (unit, picture) => {
        gl.activeTexture(gl.TEXTURE0 + unit);
        gl.bindTexture(gl.TEXTURE_2D, picture);
    };

    function render() {
        gl.uniform1f(uniform.uTime, time);
        gl.uniform4fv(uniform.uMarks, markData);
        gl.uniform4fv(uniform.uMenu, menu);
        gl.clear(gl.COLOR_BUFFER_BIT);
        shown.filter((body) => strung[body.now.kind]).forEach((body, i) => { // from the front to the back
            const centre = centreOf(body);
            const [c, s] = [Math.cos(body.roll), Math.sin(body.roll)];
            const [d, t] = [Math.cos(body.pitch), Math.sin(body.pitch)];
            const next = body.next || body.now;
            const pace = Math.hypot(body.speed.x, body.speed.y);
            const wake = body.size * 0.07 * Math.min(1, pace);
            gl.uniformMatrix3fv(uniform.uTurned, false, [c, s, 0, -s * d, c * d, t, s * t, -c * t, d]);
            gl.uniform2f(uniform.uYaw, body.now.yaw, next.yaw);
            gl.uniform2f(uniform.uMirror, mirrorOf(body.now, body), mirrorOf(next, body));
            gl.uniform2f(uniform.uScale, scaleOf(body.now, body), scaleOf(next, body));
            gl.uniform2f(uniform.uCentre, centre.x, centre.y);
            gl.uniform1f(uniform.uSize, body.size);
            gl.uniform1f(uniform.uLooks, blend(body, (thing) => looksOf(thing, body)));
            [[body.now, uniform.uFace], [next, uniform.uNextFace]].forEach(([thing, key]) => gl.uniform4f(key, ...THINGS[thing.kind].face));
            gl.uniform2f(uniform.uSparse, sparse(body.now, body), sparse(next, body));
            gl.uniform1f(uniform.uDot, ratio * blend(body, (thing) => (THINGS[thing.kind].dot || THINGS[thing.kind].gap) * scaleOf(thing, body) * (1 + sparse(thing, body))) * body.size * (thin > 1 ? 1.3 : 1));
            gl.uniform1f(uniform.uOwn, body.own);
            gl.uniform1f(uniform.uArrive, Math.max(0, body.arrive));
            gl.uniform1f(uniform.uChange, body.change);
            gl.uniform1f(uniform.uGloss, blend(body, (thing) => THINGS[thing.kind].gloss || 0));
            gl.uniform1f(uniform.uShed, blend(body, (thing) => THINGS[thing.kind].loose) * Math.min(1, 0.66 + 0.24 * Math.sin(time * 0.31 + body.own * 3) + pace * 0.5));
            gl.uniform2f(uniform.uWake, body.speed.x * wake, body.speed.y * wake);

            // First note how near each part of it is, then draw it without what those parts hide.
            look(1, i && notes.work ? notes.sheets[i - 1].picture : notes.blank);
            look(0, notes.blank);
            if (notes.work) {
                const splat = blend(body, (thing) => THINGS[thing.kind].gap * scaleOf(thing, body)) * body.size * 0.483;
                gl.bindFramebuffer(gl.FRAMEBUFFER, notes.sheets[i].frame);
                gl.viewport(0, 0, notes.width, notes.height);
                gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
                gl.disable(gl.BLEND);
                gl.enable(gl.DEPTH_TEST);
                gl.uniform1f(uniform.uSplat, Math.max(2, splat));
                gl.drawArrays(gl.POINTS, 0, dress(body, FEW));
                gl.disable(gl.DEPTH_TEST);
                gl.enable(gl.BLEND);
                gl.bindFramebuffer(gl.FRAMEBUFFER, null);
                gl.viewport(0, 0, canvas.width, canvas.height);
                look(0, notes.sheets[i].picture);
            }
            gl.uniform1f(uniform.uSplat, 0);
            gl.drawArrays(gl.POINTS, 0, dress(body, thin));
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
            [body.roll, body.pitch] = [body.lean, THINGS[body.now.kind].nod];
            body.now.yaw = bestSide(body.now, body);
        });
        render();
    }

    // Where each thing belongs, and how big it can be there.
    function resize() {
        width = stage.clientWidth;
        height = stage.clientHeight;
        ratio = Math.min(devicePixelRatio || 1, 2);
        const upright = height > width;
        const above = name.offsetTop; // the room over the name
        const full = upright ? Math.min(above * 1.18, width * 1.62) : between(above * 1.8, height * 0.95, width * 0.72);
        // across, how much of the full height and of the page it may take, lean, and which way it looks (0 = its own)
        const stations = upright
            ? [[0.5, 1, 1.12, 0.04, 0]]
            : [[0.7, 1, 0.62, 0.02, -1], [0.23, 0.9, 0.45, 0.1, 1]];
        // Where there is no room for a body it hands its thing back, and takes the next one when there is.
        shown = bodies.slice(0, stations.length);
        bodies.slice(stations.length).filter((body) => body.now).forEach((body) => {
            waiting.unshift(...[body.now, body.next].filter(Boolean).map((thing) => thing.kind));
            Object.assign(body, { now: null, next: null, change: 0, arrive: 0, station: null });
        });
        stations.forEach(([x, tallest, widest, lean, looks], i) => {
            const body = bodies[i];
            body.looks = looks;
            body.now = body.now || makeThing(...waiting.splice(Math.max(0, nextFor(body, expected)), 1));
            const fit = ({ wide, slim = wide, tall = 1 }) => Math.min(full * tallest * tall, (width * widest) / (upright ? slim : wide));
            const down = (thing) => Math.max(above * 0.53, 64 + fit(thing) / 2);
            const settled = body.station;
            Object.assign(body, { station: { x: x * width, fit, down }, size: full, lean, looks, stray: upright ? 0.4 : 1 });
            if (!settled) [body.roll, body.pitch] = [lean, THINGS[body.now.kind].nod];
            if (body.arrive <= 0) pose(body.now, body);
        });

        const pixels = [width, canvas.clientHeight].map((length) => Math.round(length * ratio));
        if (canvas.width !== pixels[0] || canvas.height !== pixels[1]) [canvas.width, canvas.height] = pixels; // this also wipes it
        gl.viewport(0, 0, ...pixels);
        gl.uniform2f(uniform.uView, width, canvas.clientHeight);
        gl.uniform2f(uniform.uLamp, above, height * 0.54);
        sizeNotes();
        gl.uniform1f(uniform.uReach, (innerWidth <= 760 ? 44 : 64) ** 2);
        findMenu();
        fetchAhead();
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

    // How deep inside a thing a point is: 0 outside, 1 well within. A few hundred of its dots stand in for the rest.
    function depth(body, x, y) {
        if (!strung[body.now.kind]) return 0;
        const dots = new Float32Array(strung[body.now.kind]);
        const centre = centreOf(body);
        const scale = scaleOf(body.now, body);
        const flip = mirrorOf(body.now, body);
        const [a, b] = [Math.cos(body.now.yaw), Math.sin(body.now.yaw)];
        const [c, s] = [Math.cos(body.roll), Math.sin(body.roll)];
        const [d, t] = [Math.cos(body.pitch), Math.sin(body.pitch)];
        const [px, py] = [(x - centre.x) / body.size, (centre.y - y) / body.size];
        let near = 1;
        for (let i = 0; i < dots.length; i += 6 * 181) {
            const x0 = dots[i] * flip;
            const [qx, qy, qz] = [(a * x0 + b * dots[i + 2]) * scale, dots[i + 1] * scale, (a * dots[i + 2] - b * x0) * scale];
            const dx = c * qx - s * d * qy + s * t * qz - px;
            const dy = s * qx + c * d * qy - c * t * qz - py;
            near = Math.min(near, dx * dx + dy * dy);
        }
        return between((0.085 - Math.sqrt(near)) / 0.05, 0, 1);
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
            body.pitching = between(body.pitching + sy * hold * 0.35, -1, 1);
            body.now.spin = between(body.now.spin + sx * hold, -1.5, 1.5);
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
})();
