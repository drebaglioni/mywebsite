// The liquid foil behind the library shelf.
(() => {
    const canvas = document.getElementById('foil-canvas');
    const gl = canvas.getContext('webgl', { alpha: false, antialias: false, depth: false });
    if (!gl) return;

    // The foil is soft and slow, so it is drawn small, at 24 frames a second, and stretched to fit.
    const SCALE = 0.75;
    const FRAME_MS = 1000 / 24;
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');

    const vertexShader = `
        attribute vec2 a_position;
        void main() {
          gl_Position = vec4(a_position, 0.0, 1.0);
        }
    `;

    const fragmentShader = `
        precision highp float;
        uniform vec2 u_resolution;
        uniform float u_time;
        uniform float u_scroll;
        float hash(vec2 p) {
          p = fract(p * vec2(123.34, 456.21));
          p += dot(p, p + 45.32);
          return fract(p.x * p.y);
        }
        float noise(vec2 p) {
          vec2 i = floor(p);
          vec2 f = fract(p);
          vec2 u = f * f * (3.0 - 2.0 * f);
          return mix(mix(hash(i), hash(i + vec2(1.0, 0.0)), u.x), mix(hash(i + vec2(0.0, 1.0)), hash(i + vec2(1.0, 1.0)), u.x), u.y);
        }
        float fbm(vec2 p) {
          float v = 0.0;
          float a = 0.5;
          for (int i = 0; i < 5; i++) {
            v += a * noise(p);
            p = mat2(1.62, 1.18, -1.18, 1.62) * p;
            a *= 0.52;
          }
          return v;
        }
        float ridge(float x) {
          return 1.0 - abs(2.0 * x - 1.0);
        }
        vec2 rotate2(vec2 p, float a) {
          float c = cos(a);
          float s = sin(a);
          return mat2(c, -s, s, c) * p;
        }
        float heightField(vec2 p, float t, float s) {
          vec2 q = p;
          float swirl = fbm(q * 0.86 + vec2(t * 0.42, -s * 0.28));
          q = rotate2(q, (swirl - 0.5) * 1.55);
          vec2 warp = vec2(
            fbm(q * 1.36 + vec2(t * 0.78, -s * 0.36)),
            fbm(q * 1.08 + vec2(-t * 0.62, s * 0.42))
          ) - 0.5;
          q += warp * 0.72;
          q += vec2(sin(q.y * 4.8 + t * 2.2), cos(q.x * 4.1 - t * 1.75)) * 0.055;
          float broad = fbm(q * 1.62 + warp * 1.75);
          float crinkle = fbm(q * 6.4 + warp * 3.2 + vec2(t * 1.6, -t));
          float foldA = ridge(fract((q.x * 1.72 - q.y * 0.88 + broad * 1.28 + s * 0.7) * 1.55));
          float foldB = ridge(fract((q.x * -0.74 + q.y * 1.92 + crinkle * 0.72 - s * 0.46) * 1.32));
          float foldC = ridge(fract((length(q + warp * 0.34) * 2.85 + broad * 0.78 - t * 0.64)));
          return broad * 0.58 + crinkle * 0.12 + pow(foldA, 8.0) * 0.18 + pow(foldB, 9.0) * 0.13 + pow(foldC, 7.0) * 0.1;
        }
        float band(vec2 q, vec2 dir, float offset, float width) {
          dir = normalize(dir);
          float d = dot(q, dir) - offset;
          return 1.0 - smoothstep(width, width * 2.6, abs(d));
        }
        void main() {
          vec2 uv = gl_FragCoord.xy / u_resolution.xy;
          vec2 p = uv - 0.5;
          p.x *= u_resolution.x / u_resolution.y;
          float t = u_time * 0.052;
          float s = u_scroll * 0.001;
          float eps = 0.0028;
          float h = heightField(p, t, s);
          float hx = 2.0 * (heightField(p + vec2(eps, 0.0), t, s) - h);
          float hy = 2.0 * (heightField(p + vec2(0.0, eps), t, s) - h);
          vec3 normal = normalize(vec3(-hx * 19.0, -hy * 19.0, 1.0));
          vec2 refl = p + normal.xy * 1.05 + vec2(t * 0.34, -s * 0.34);
          refl = rotate2(refl, (h - 0.5) * 0.5);
          float white = 0.0;
          white += band(refl, vec2(0.92, -0.26), -0.48, 0.072) * 1.05;
          white += band(refl, vec2(0.76, 0.64), 0.02, 0.092) * 1.18;
          white += band(refl, vec2(-0.46, 0.89), 0.46, 0.066) * 0.98;
          white += band(refl + normal.xy * 0.34, vec2(0.99, 0.13), 0.24, 0.038) * 1.2;
          white += smoothstep(0.82, 1.0, ridge(fract((refl.x * 2.4 + refl.y * 0.7 + h * 1.45) * 1.2))) * 0.22;
          float black = 0.0;
          black += band(refl, vec2(0.72, 0.7), -0.18, 0.096) * 1.0;
          black += band(refl, vec2(-0.4, 0.92), 0.31, 0.07) * 0.84;
          black += smoothstep(0.78, 1.0, ridge(fract((refl.x * -1.2 + refl.y * 2.15 - h * 1.1) * 1.1))) * 0.22;
          vec3 lightA = normalize(vec3(-0.42, -0.38, 0.82));
          vec3 lightB = normalize(vec3(0.58, 0.22, 0.78));
          float specA = pow(max(0.0, dot(normal, lightA)), 68.0);
          float specB = pow(max(0.0, dot(normal, lightB)), 34.0);
          float crease = smoothstep(0.08, 0.32, abs(hx) + abs(hy));
          float fresnel = pow(1.0 - clamp(normal.z, 0.0, 1.0), 1.7);
          float value = 0.5 + white * 0.42 + specA * 0.62 + specB * 0.22 - black * 0.42 + (h - 0.5) * 0.18 + crease * 0.14 + fresnel * 0.16;
          value = clamp(value, 0.0, 1.0);
          vec3 low = vec3(0.018, 0.024, 0.033);
          vec3 mid = vec3(0.56, 0.61, 0.65);
          vec3 high = vec3(1.0, 1.0, 0.98);
          vec3 color = mix(low, mid, smoothstep(0.08, 0.64, value));
          color = mix(color, high, smoothstep(0.68, 0.9, value));
          color += white * vec3(0.07, 0.075, 0.08);
          color += specA * vec3(0.22);
          float skyReflect = smoothstep(0.18, 0.9, normal.y * 0.5 + 0.5);
          float warmReflect = smoothstep(0.54, 1.0, normal.x * 0.5 + 0.5);
          float shadowReflect = smoothstep(0.48, 1.08, black + fresnel * 0.42);
          float blueBand = band(refl + normal.xy * 0.16, vec2(0.64, 0.77), -0.08, 0.16);
          float amberBand = band(refl - normal.xy * 0.2, vec2(-0.72, 0.69), 0.34, 0.13);
          vec3 chromeTint = color;
          chromeTint = mix(chromeTint, vec3(0.33, 0.6, 0.95), max(skyReflect * 0.38, blueBand * 0.42));
          chromeTint = mix(chromeTint, vec3(0.95, 0.67, 0.32), max(warmReflect * 0.18, amberBand * 0.26));
          chromeTint = mix(chromeTint, vec3(0.006, 0.01, 0.018), shadowReflect * 0.26);
          float tintMask = smoothstep(0.18, 0.86, value) * (1.0 - smoothstep(0.92, 1.0, value));
          color = mix(color, chromeTint, tintMask);
          color = mix(color, vec3(dot(color, vec3(0.333))), 0.24);
          gl_FragColor = vec4(clamp(color, 0.0, 1.0), 1.0);
        }
    `;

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

    // One triangle large enough to cover the screen.
    gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
    gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 3, -1, -1, 3]), gl.STATIC_DRAW);
    const position = gl.getAttribLocation(program, 'a_position');
    gl.enableVertexAttribArray(position);
    gl.vertexAttribPointer(position, 2, gl.FLOAT, false, 0, 0);

    const uResolution = gl.getUniformLocation(program, 'u_resolution');
    const uTime = gl.getUniformLocation(program, 'u_time');
    const uScroll = gl.getUniformLocation(program, 'u_scroll');
    const start = performance.now();
    let last = 0;

    function draw(time) {
        gl.uniform1f(uTime, time);
        gl.uniform1f(uScroll, scrollY);
        gl.drawArrays(gl.TRIANGLES, 0, 3);
    }

    function animate(now) {
        if (reducedMotion.matches) {
            draw(0);
            return;
        }
        requestAnimationFrame(animate);
        if (now - last < FRAME_MS - 2) return;
        last = now;
        draw((now - start) / 1000);
    }

    function resize() {
        canvas.width = Math.max(1, Math.round(canvas.clientWidth * SCALE));
        canvas.height = Math.max(1, Math.round(canvas.clientHeight * SCALE));
        gl.viewport(0, 0, canvas.width, canvas.height);
        gl.uniform2f(uResolution, canvas.width, canvas.height);
        if (reducedMotion.matches) draw(0);
    }

    addEventListener('resize', resize, { passive: true });
    reducedMotion.addEventListener('change', () => requestAnimationFrame(animate));
    resize();
    requestAnimationFrame(animate);
})();
