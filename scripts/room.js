/* Draws the Studio: a lit wall, the names painted on it, and garments taken apart along their seams.
   Sizes on screen are in CSS px. A garment's own measures are in pixels of its picture. */
(() => {
    'use strict';

    const HEAD = `#version 300 es
        precision highp float;
        uniform vec2 uView;
        vec4 onScreen(vec2 p) { return vec4(p.x / uView.x * 2. - 1., 1. - p.y / uView.y * 2., 0., 1.); }`;

    const FLAT_VERTEX = `${HEAD}
        in vec2 aSpot; uniform vec4 uFrame; out vec2 vSpot, vAt;
        void main() { vSpot = aSpot; vAt = uFrame.xy + aSpot * uFrame.zw; gl_Position = onScreen(vAt); }`;

    // Paint has its own colour near the light and falls into a second one away from it.
    const PAINT = `
        uniform vec2 uLight; uniform sampler2D uGrain;      // cloud, threads across, threads down, dust
        vec3 wall(vec2 p, vec3 paint, vec3 shade) {
            float d = distance(p, uLight) / max(uView.x, uView.y), light = 1. / (1. + d * d * 5.5);
            vec4 fine = texture(uGrain, p / 300.);
            float grain = (texture(uGrain, p / 1400.).r - .5) * .09 + (fine.g + fine.b - 1.) * .04 + (texture(uGrain, p / 256.).a - .5) * .016;
            return mix(paint, shade, (1. - light) * .28) * (.985 + .05 * light + grain);
        }`;

    const WALL = `${HEAD}${PAINT}
        in vec2 vSpot, vAt; uniform vec3 uPaint, uShade; out vec4 colour;
        void main() { colour = vec4(wall(vAt, uPaint, uShade), 1.); }`;

    const WORD = `${HEAD}${PAINT}
        in vec2 vSpot, vAt; uniform sampler2D uWord; uniform vec3 uPaint, uShade; out vec4 colour;
        void main() { float a = texture(uWord, vSpot).r; colour = vec4(wall(vAt, uPaint, uShade) * a, a); }`;

    const CUT_VERTEX = `${HEAD}
        // A point of the outline: which way is in, which panel is across the seam (0: none), and which line it belongs to:
        // 0 the cut, 1 just outside it, faded, 2 the cut again and 3 a little further in, for the thickness of the fabric.
        in vec2 aSpot; in vec4 aEdge;
        uniform vec2 uSize, uMove, uSun; uniform vec4 uTurn; uniform float uGap, uSoft, uThick, uOpen[8];       // how open the seam with each panel is
        out vec2 vSpot; out float vCover, vThick, vLit; flat out int vBand;
        vec2 turned(vec2 p) { return vec2(uTurn.x * p.x + uTurn.y * p.y, uTurn.z * p.x + uTurn.w * p.y); }
        void main() {
            float faded = float(aEdge.w == 1.), inner = float(aEdge.w == 3.), seam = min(aEdge.z, 1.), open = uOpen[int(aEdge.z + .5)];
            // A closed seam overlaps by a pixel, so that nothing of it can be seen.
            vec2 p = aSpot + aEdge.xy * seam * (mix(-1.2 * uSoft, uGap, open) + (.5 - faded) * uSoft + inner * uThick * open);
            vSpot = p / uSize; vCover = 1. - faded * seam;
            vBand = int(aEdge.w > 1.5); vThick = (1. - inner) * seam; vLit = dot(normalize(turned(aEdge.xy)), uSun);
            gl_Position = onScreen(uMove + turned(p));
        }`;

    const FABRIC = `${HEAD}
        in vec2 vSpot; in float vCover, vThick, vLit; flat in int vBand; uniform sampler2D uPicture; uniform float uBright; out vec4 colour;
        void main() {
            vec4 c = texture(uPicture, vSpot);
            if (c.a * vCover < .01) discard;
            if (vBand == 0) { colour = vec4(c.rgb * uBright, c.a) * vCover; return; }
            float a = vThick * c.a * (vLit > 0. ? vLit * .34 : -vLit * .5);
            colour = vec4(vec3(vLit > 0. ? a : 0.), a);
        }`;

    const CAST_VERTEX = `${HEAD}
        in vec2 aSpot; uniform vec4 uFrame, uTurn; uniform vec2 uMove; out vec2 vSpot;
        void main() { vSpot = aSpot; vec2 p = uFrame.xy + aSpot * uFrame.zw; gl_Position = onScreen(uMove + vec2(uTurn.x * p.x + uTurn.y * p.y, uTurn.z * p.x + uTurn.w * p.y)); }`;

    const CAST = `${HEAD}
        in vec2 vSpot; uniform sampler2D uCast; uniform vec3 uPaint; uniform float uHigh, uStrong; out vec4 colour;
        void main() { vec2 s = texture(uCast, vSpot).rg; float a = mix(s.r, s.g, uHigh) * uStrong; colour = vec4(uPaint * a, a); }`;

    // Soft patterns that repeat without a seam, for the canvas of the wall.
    const grain = () => {
        const n = 256, out = new Uint8Array(n * n * 4);
        const layer = (across, down) => {
            const v = Float32Array.from({ length: across * down }, Math.random), soft = (k) => k * k * (3 - 2 * k);
            return (x, y) => {
                const fx = x / n * across, fy = y / n * down, i = Math.floor(fx), j = Math.floor(fy), a = soft(fx - i), b = soft(fy - j);
                const at = (p, q) => v[(q % down) * across + (p % across)];
                return (at(i, j) * (1 - a) + at(i + 1, j) * a) * (1 - b) + (at(i, j + 1) * (1 - a) + at(i + 1, j + 1) * a) * b;
            };
        };
        const cloud = [[4, 0.5], [8, 0.27], [16, 0.15], [32, 0.08]].map(([k, w]) => [layer(k, k), w]);
        const across = [layer(5, 128), layer(17, 128)], down = [layer(128, 5), layer(128, 17)];
        for (let y = 0, i = 0; y < n; y++) for (let x = 0; x < n; x++, i += 4) {
            out[i] = 255 * cloud.reduce((sum, [f, w]) => sum + f(x, y) * w, 0);
            out[i + 1] = 255 * (across[0](x, y) * 0.65 + across[1](x, y) * 0.35);
            out[i + 2] = 255 * (down[0](x, y) * 0.65 + down[1](x, y) * 0.35);
            out[i + 3] = 255 * Math.random();
        }
        return [n, out];
    };

    /** Splits an outline into triangles by cutting off one corner after another. */
    const triangles = (xy) => {
        const left = Array.from({ length: xy.length / 2 }, (_, i) => i), out = [];
        const side = (a, b, c) => (xy[b * 2] - xy[a * 2]) * (xy[c * 2 + 1] - xy[a * 2 + 1]) - (xy[b * 2 + 1] - xy[a * 2 + 1]) * (xy[c * 2] - xy[a * 2]);
        while (left.length > 3) {
            const n = left.length;
            let best = -1;
            for (let i = 0; i < n && best < 0; i++) {
                const a = left[(i + n - 1) % n], b = left[i], c = left[(i + 1) % n];
                if (side(a, b, c) <= 0) continue;
                if (!left.some((p) => p !== a && p !== b && p !== c && side(a, b, p) >= 0 && side(b, c, p) >= 0 && side(c, a, p) >= 0)) best = i;
            }
            if (best < 0) best = 0;
            out.push(left[(best + n - 1) % n], left[best], left[(best + 1) % n]);
            left.splice(best, 1);
        }
        return [...out, ...left];
    };

    /** Blurs in place: a box, three times over, is as soft as it gets. */
    const blur = (v, w, h, r) => {
        const line = new Float32Array(Math.max(w, h));
        for (let pass = 0; pass < 3; pass++) for (const [n, m, step, jump] of [[w, h, 1, w], [h, w, w, 1]]) for (let j = 0; j < m; j++) {
            const from = j * jump;
            let sum = 0;
            for (let i = 0; i < n; i++) line[i] = v[from + i * step];
            for (let i = -r; i < n; i++) {
                sum += (i + r < n ? line[i + r] : 0) - (i - r - 1 >= 0 ? line[i - r - 1] : 0);
                if (i >= 0) v[from + i * step] = sum / (r * 2 + 1);
            }
        }
        return v;
    };

    class Room {
        constructor(canvas) {
            const gl = this.gl = canvas.getContext('webgl2', { antialias: true, alpha: false, stencil: true, powerPreference: 'high-performance' });
            if (!gl) throw new Error('No WebGL 2');
            this.canvas = canvas;
            // All are started before any is waited for, so they can be prepared side by side.
            const started = Object.entries({ wall: [FLAT_VERTEX, WALL], word: [FLAT_VERTEX, WORD], fabric: [CUT_VERTEX, FABRIC], cast: [CAST_VERTEX, CAST] }).map(([name, sources]) => [name, this.begin(...sources)]);
            this.programs = Object.fromEntries(started.map(([name, p]) => [name, this.finish(p)]));
            this.square = this.shape(new Float32Array([0, 0, 1, 0, 0, 1, 1, 1]), [[0, 2, 0]], 8);
            const [n, data] = grain();
            this.grain = this.texture(gl.LINEAR_MIPMAP_LINEAR, gl.REPEAT);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA8, n, n, 0, gl.RGBA, gl.UNSIGNED_BYTE, data);
            gl.generateMipmap(gl.TEXTURE_2D);
        }

        begin(vertex, fragment) {
            const gl = this.gl, p = gl.createProgram();
            for (const [type, source] of [[gl.VERTEX_SHADER, vertex], [gl.FRAGMENT_SHADER, fragment]]) {
                const s = gl.createShader(type);
                gl.shaderSource(s, source); gl.compileShader(s); gl.attachShader(p, s);
            }
            ['aSpot', 'aEdge'].forEach((name, i) => gl.bindAttribLocation(p, i, name));
            gl.linkProgram(p);
            return p;
        }

        finish(p) {
            const gl = this.gl, at = {};
            if (!gl.getProgramParameter(p, gl.LINK_STATUS)) throw new Error([gl.getProgramInfoLog(p), ...gl.getAttachedShaders(p).map((s) => gl.getShaderInfoLog(s))].join('\n'));
            for (let i = 0; i < gl.getProgramParameter(p, gl.ACTIVE_UNIFORMS); i++) { const { name } = gl.getActiveUniform(p, i); at[name.replace('[0]', '')] = gl.getUniformLocation(p, name); }
            return { p, at };
        }

        shape(points, parts, stride, faces) {
            const gl = this.gl, array = gl.createVertexArray();
            gl.bindVertexArray(array);
            gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
            gl.bufferData(gl.ARRAY_BUFFER, points, gl.STATIC_DRAW);
            for (const [i, count, at] of parts) { gl.enableVertexAttribArray(i); gl.vertexAttribPointer(i, count, gl.FLOAT, false, stride, at); }
            if (faces) { gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, gl.createBuffer()); gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, faces, gl.STATIC_DRAW); }
            gl.bindVertexArray(null);
            return array;
        }

        texture(small = this.gl.LINEAR, wrap = this.gl.CLAMP_TO_EDGE) {
            const gl = this.gl, t = gl.createTexture();
            gl.activeTexture(gl.TEXTURE0);
            gl.bindTexture(gl.TEXTURE_2D, t);
            for (const [k, v] of [[gl.TEXTURE_MIN_FILTER, small], [gl.TEXTURE_MAG_FILTER, gl.LINEAR], [gl.TEXTURE_WRAP_S, wrap], [gl.TEXTURE_WRAP_T, wrap]]) gl.texParameteri(gl.TEXTURE_2D, k, v);
            return t;
        }

        /** A picture and its panels, ready to be drawn. cut is its entry in data/cuts.json. */
        garment(picture, cut) {
            const gl = this.gl, panels = cut.panels.map((p) => this.panel(picture, cut, p)), texture = this.texture(gl.LINEAR_MIPMAP_LINEAR);
            gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA8, gl.RGBA, gl.UNSIGNED_BYTE, picture);
            gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
            gl.generateMipmap(gl.TEXTURE_2D);
            return { texture, panels, size: cut.size };
        }

        panel(picture, cut, { at, seam }) {
            const gl = this.gl, n = at.length / 2, xy = at.map((v) => v / 2), points = new Float32Array(n * 24), faces = triangles(xy);
            for (let i = 0; i < n; i++) {
                const [a, b, c] = [(i + n - 1) % n, i, (i + 1) % n], way = (p, q) => { const x = xy[q * 2] - xy[p * 2], y = xy[q * 2 + 1] - xy[p * 2 + 1], l = Math.hypot(x, y) || 1; return [-y / l, x / l]; };
                const [ax, ay] = way(a, b), [bx, by] = way(b, c), l = Math.hypot(ax + bx, ay + by) || 1, nx = (ax + bx) / l, ny = (ay + by) / l, k = 1 / Math.max(0.5, nx * ax + ny * ay);
                for (const line of [0, 1, 2, 3]) points.set([xy[i * 2], xy[i * 2 + 1], nx * k, ny * k, +seam[i], line], (i + line * n) * 6);
                faces.push(b, c, c + n, b, c + n, b + n);
            }
            for (let b = 0; b < n; b++) { const c = (b + 1) % n; if (+seam[b] && +seam[c]) faces.push(b + 2 * n, c + 2 * n, c + 3 * n, b + 2 * n, c + 3 * n, b + 3 * n); }
            // its shadow, once close behind it and once far behind it
            const S = 6, pad = 21, xs = xy.filter((_, i) => !(i % 2)), ys = xy.filter((_, i) => i % 2), x0 = Math.min(...xs), y0 = Math.min(...ys), w = Math.ceil((Math.max(...xs) - x0) / S) + pad * 2, h = Math.ceil((Math.max(...ys) - y0) / S) + pad * 2;
            const paper = Object.assign(document.createElement('canvas'), { width: w, height: h }), pen = paper.getContext('2d', { willReadFrequently: true });
            pen.setTransform(1 / S, 0, 0, 1 / S, pad - x0 / S, pad - y0 / S);
            for (let i = 0; i < n; i++) pen[i ? 'lineTo' : 'moveTo'](xy[i * 2], xy[i * 2 + 1]);
            pen.closePath();
            pen.lineWidth = 24;                     // a little under its neighbours, or a closed garment would throw a shadow with cracks in it
            pen.stroke();
            pen.fill();
            pen.globalCompositeOperation = 'source-in';
            pen.drawImage(picture, 0, 0, ...cut.size);
            const ink = pen.getImageData(0, 0, w, h).data, solid = Float32Array.from({ length: w * h }, (_, i) => ink[i * 4 + 3]), near = blur(solid.slice(), w, h, 1), far = blur(solid, w, h, 5), out = new Uint8Array(w * h * 2);
            for (let i = 0; i < w * h; i++) { out[i * 2] = near[i]; out[i * 2 + 1] = far[i]; }
            const cast = this.texture();
            gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.RG8, w, h, 0, gl.RG, gl.UNSIGNED_BYTE, out);
            return { array: this.shape(points, [[0, 2, 0], [1, 4, 8]], 24, new Uint16Array(faces)), count: faces.length, cast, frame: [x0 - pad * S, y0 - pad * S, w * S, h * S] };
        }

        /** One name: how much ink there is at every pixel. */
        word(old, w, h, data) {
            const gl = this.gl, t = old || this.texture();
            gl.activeTexture(gl.TEXTURE0);
            gl.bindTexture(gl.TEXTURE_2D, t);
            gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.R8, w, h, 0, gl.RED, gl.UNSIGNED_BYTE, data);
            return t;
        }

        size(w, h, ratio) { this.canvas.width = Math.round(w * ratio); this.canvas.height = Math.round(h * ratio); this.view = [w, h]; }

        use(name, values, pictures) {
            const gl = this.gl, { p, at } = this.programs[name];
            gl.useProgram(p);
            for (const [k, v] of Object.entries({ uView: this.view, ...values })) if (at[k]) { if (typeof v === 'number') gl.uniform1f(at[k], v); else gl[`uniform${v.length > 4 ? 1 : v.length}fv`](at[k], v); }
            let unit = 0;
            for (const [k, t] of Object.entries(pictures)) { gl.activeTexture(gl.TEXTURE0 + unit); gl.bindTexture(gl.TEXTURE_2D, t); gl.uniform1i(at[k], unit++); }
        }

        flat() { this.gl.bindVertexArray(this.square); this.gl.drawArrays(this.gl.TRIANGLE_STRIP, 0, 4); }

        draw({ paint, far, shade, light, sun, words, parts }) {
            const gl = this.gl, { width, height } = this.canvas, pixel = this.view[0] / width;
            gl.viewport(0, 0, width, height);
            gl.disable(gl.STENCIL_TEST);
            gl.clear(gl.STENCIL_BUFFER_BIT);
            gl.disable(gl.BLEND);
            this.use('wall', { uFrame: [0, 0, ...this.view], uLight: light, uPaint: paint, uShade: far }, { uGrain: this.grain });
            this.flat();
            gl.enable(gl.BLEND);
            gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
            for (const w of words) { this.use('word', { uFrame: w.frame, uLight: light, uPaint: w.paint, uShade: w.paint }, { uWord: w.texture, uGrain: this.grain }); this.flat(); }
            const cast = (p, by, values) => { this.use('cast', { uFrame: p.panel.frame, uTurn: p.turn, uMove: [p.move[0] + by[0], p.move[1] + by[1]], uHigh: p.high, ...values }, { uCast: p.panel.cast }); this.flat(); };
            for (const p of parts) cast(p, p.fall, { uPaint: shade.map((v) => v * 0.9), uStrong: p.strong });
            // every panel darkens the ones it hangs in front of, but not where they still are one piece
            gl.enable(gl.STENCIL_TEST);
            const below = new Set();
            for (const p of parts) {
                const under = new Map();
                for (const role of below) if (p.open[role] > 0.01) under.set(p.open[role], under.get(p.open[role]) | 1 << (role - 1));
                gl.stencilOp(gl.KEEP, gl.KEEP, gl.KEEP);
                for (const [open, roles] of under) { gl.stencilFunc(gl.NOTEQUAL, 0, roles); cast(p, p.fall.map((v) => v * 0.5), { uPaint: [0, 0, 0], uStrong: 0.34 * open }); }
                gl.stencilFunc(gl.ALWAYS, 1 << (p.role - 1), 255); gl.stencilOp(gl.KEEP, gl.KEEP, gl.REPLACE);
                below.add(p.role);
                this.use('fabric', { uSize: p.look.size, uTurn: p.turn, uMove: p.move, uSun: sun, uSoft: pixel / p.scale, uGap: p.gap / p.scale, uThick: p.thick / p.scale, uOpen: p.open, uBright: p.bright }, { uPicture: p.look.texture });
                gl.bindVertexArray(p.panel.array);
                gl.drawElements(gl.TRIANGLES, p.panel.count, gl.UNSIGNED_SHORT, 0);
            }
        }
    }

    window.Room = Room;
})();
