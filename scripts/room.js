/* Draws the Studio: a lit wall that gives, the names painted on it, the O's that open in it,
   and the garments with their shadows. Sizes are in CSS px and the wall is at z = 0. */
(() => {
    'use strict';

    const PUFF = 0.088;     // how far the fullest part of a garment stands out, in garment heights
    const GAP = 16;         // empty px between a garment's front and back in one texture

    const SHARED = `#version 300 es
        precision highp float;
        precision highp int;
        uniform vec2 uView;
        uniform vec3 uEye, uLight;
        uniform vec4 uWave;         // new colour spreading: middle, reach, softness
        uniform sampler2D uGrain;   // cloud, threads across, threads down, dust
        float hash(vec2 p) { p = fract(p * vec2(123.34, 456.21)); p += dot(p, p + 45.32); return fract(p.x * p.y); }
        float noise(vec2 p) {
            vec2 i = floor(p), f = fract(p); f = f * f * (3. - 2. * f);
            return mix(mix(hash(i), hash(i + vec2(1, 0)), f.x), mix(hash(i + vec2(0, 1)), hash(i + vec2(1, 1)), f.x), f.y);
        }
        // 0 before the new colour arrives, 1 after. It creeps along the threads, like dye.
        float soaked(vec2 p) {
            vec4 fine = texture(uGrain, p / 330.);
            float d = distance(p, uWave.xy) + (texture(uGrain, p / 1150.).r - .5) * 300. + (fine.g + fine.b - 1.) * 46.;
            return smoothstep(uWave.z, uWave.z - uWave.w, d);
        }
        vec2 seen(vec3 p) { return uEye.xy + (p.xy - uEye.xy) * uEye.z / max(uEye.z - p.z, 40.); }
        vec4 onScreen(vec2 p, float z) { return vec4(p.x / uView.x * 2. - 1., 1. - p.y / uView.y * 2., clamp(-z / 3000., -.99, .99), 1.); }`;

    const CLOTH_VERTEX = `${SHARED}
        in vec2 aSpot;
        uniform sampler2D uNodes, uSpots, uPull, uReliefA, uReliefB;
        uniform float uSize, uPuff, uDyeing, uCast, uNear;
        uniform vec3 uSun;
        out vec3 vAt, vN, vT, vB, vAcross; out vec4 vFront, vBack; out vec3 vPull; out float vDye;
        vec4 node(ivec2 p) { return texelFetch(uNodes, clamp(p, ivec2(0), textureSize(uNodes, 0) - 1), 0); }
        vec4 blend(sampler2D t, ivec2 c, vec2 f, int down) {
            ivec2 s = textureSize(uNodes, 0) - 1, o = ivec2(0, down * (s.y + 1));
            return mix(mix(texelFetch(t, min(c, s) + o, 0), texelFetch(t, min(c + ivec2(1, 0), s) + o, 0), f.x),
                       mix(texelFetch(t, min(c + ivec2(0, 1), s) + o, 0), texelFetch(t, min(c + 1, s) + o, 0), f.x), f.y);
        }
        void main() {
            ivec2 c = ivec2(floor(aSpot)), s = textureSize(uNodes, 0) - 1; vec2 f = aSpot - vec2(c);
            // a smooth curved surface through the threads
            vec2 g = 1. - f, f2 = f * f, f3 = f2 * f, w[4], d[4];
            w[0] = g * g * g / 6.; w[1] = (3. * f3 - 6. * f2 + 4.) / 6.; w[2] = (-3. * f3 + 3. * f2 + 3. * f + 1.) / 6.; w[3] = f3 / 6.;
            d[0] = -g * g * .5; d[1] = (3. * f2 - 4. * f) * .5; d[2] = (-3. * f2 + 2. * f + 1.) * .5; d[3] = f2 * .5;
            vec3 P = vec3(0), U = vec3(0), V = vec3(0); float G = 0.;
            for (int j = 0; j < 4; j++) for (int i = 0; i < 4; i++) {
                vec4 q = node(c + ivec2(i - 1, j - 1));
                P += q.xyz * w[i].x * w[j].y; U += q.xyz * d[i].x * w[j].y; V += q.xyz * w[i].x * d[j].y; G += q.w * w[i].x * w[j].y;
            }
            vec3 over = cross(U, V), N = normalize(over);
            vFront = blend(uSpots, c, f, 0); vBack = blend(uSpots, c, f, 1);
            vec2 pull = blend(uPull, c, f, 0).xy;
            vPull = vec3(pull.x * pull.y, pull.y, G);
            // which way is "across the gathers" on the cloth as it lies now
            vec2 px = texelFetch(uPull, min(c + ivec2(1, 0), s), 0).xy - texelFetch(uPull, min(c, s), 0).xy;
            vec2 py = texelFetch(uPull, min(c + ivec2(0, 1), s), 0).xy - texelFetch(uPull, min(c, s), 0).xy;
            vAcross = (cross(V, N) * (px.x * pull.y + px.y * pull.x) + cross(N, U) * (py.x * pull.y + py.y * pull.x)) / max(dot(over, N), 1e-3);
            vDye = uDyeing > .5 ? soaked(seen(P)) : 0.;
            // the garment's own roundness, on whichever side faces the viewer
            float side = dot(N, normalize(vec3(uEye.xy, uEye.z) - P));
            vec4 spot = side >= 0. ? vFront : vBack;
            float h = mix(textureLod(uReliefA, spot.xy, 0.).r, textureLod(uReliefB, spot.zw, 0.).r, vDye);
            // less so where it is seen from the side or bunched up, which keeps the outline clean
            float open = smoothstep(.12, 1., abs(side)) * smoothstep(.15, .6, length(over) / pow(uSize / 38., 2.));
            P += N * sign(side) * h * uPuff * uSize * open * (1. - .85 * G);
            vN = N; vT = normalize(U); vB = normalize(V); vAt = P;
            if (uCast > .5) { float k = uSun.z / max(uSun.z - max(P.z, 0.), 60.); gl_Position = onScreen(uSun.xy + (P.xy - uSun.xy) * k, 0.); }
            else gl_Position = onScreen(seen(P), P.z + uNear);
        }`;

    const CLOTH = `${SHARED}
        in vec3 vAt, vN, vT, vB, vAcross; in vec4 vFront, vBack; in vec3 vPull; in float vDye;
        uniform sampler2D uColourA, uColourB, uReliefA, uReliefB;
        uniform float uSize, uDyeing, uShine, uLining, uPart, uFade;
        uniform vec3 uPointer;
        out vec4 colour;
        // many fine gathers running towards the hand, no two alike
        float folds(vec2 q) {
            float wander = noise(vec2(q.x * 7., q.y * 3.1)) * 2.6 + noise(vec2(q.x * 19. + 4., q.y * 5.)) * 1.1;
            float a = sin(q.x * 52. + wander * 2.2), b = sin(q.x * 97. + wander * 3.1 + 1.7);
            return (1. - sqrt(a * a + .012)) * (.45 + noise(vec2(q.x * 9. + 11., q.y * 2.))) + (1. - sqrt(b * b + .03)) * .3;
        }
        float bright(vec4 c) { return dot(c.rgb, vec3(.3, .59, .11)); }
        void main() {
            bool front = gl_FrontFacing;
            vec4 spot = front ? vFront : vBack;
            float dye = uDyeing > .5 ? soaked(seen(vAt)) : 0.;
            vec4 c = texture(uColourA, spot.xy);
            vec3 r = texture(uReliefA, spot.xy).rgb;
            if (uDyeing > .5) { c = mix(c, texture(uColourB, spot.zw), dye); r = mix(r, texture(uReliefB, spot.zw).rgb, dye); }
            float cover = c.a;
            if (cover < .04 || (uPart > 1.5 ? cover >= .5 : uPart > .5 && cover < .5)) discard;
            if (uPart > .5 && uPart < 1.5) cover = 1.;
            vec3 pale = c.rgb / max(c.a, .004);
            float l = dot(pale, vec3(.3, .59, .11));
            vec2 step1 = 1. / vec2(textureSize(uColourA, 0));
            vec2 weave = vec2(bright(texture(uColourA, spot.xy + vec2(step1.x, 0))) - bright(texture(uColourA, spot.xy - vec2(step1.x, 0))),
                              bright(texture(uColourA, spot.xy + vec2(0, step1.y))) - bright(texture(uColourA, spot.xy - vec2(0, step1.y)))) / (l + .12);
            float face = front ? 1. : -1.;
            vec2 slope = (r.gb * (1. - .8 * vPull.z) - weave * .16 * (1. - uShine)) * vec2(face, 1.);
            vec3 N = normalize(vN) * face, M = N - normalize(vT) * slope.x - normalize(vB) * slope.y;
            float deep = 1.;
            if (vPull.z > .004) {
                float e = .0035, tall = .021 * vPull.z * uSize, here = folds(vPull.xy);
                float rate = (folds(vPull.xy + vec2(e, 0)) - folds(vPull.xy - vec2(e, 0))) / (2. * e) * tall;
                M -= vAcross * clamp(rate, -700., 700.) * face;
                deep = mix(1., .5 + .5 * smoothstep(-.1, .55, face > 0. ? here : .6 - here), vPull.z);
            }
            M = normalize(M);
            vec3 toLight = uLight - vAt, toEye = normalize(vec3(uEye.xy, uEye.z) - vAt);
            float far = length(toLight); vec3 D = toLight / far;
            float lit = max(dot(M, D) * .78 + .22, 0.), straight = max(D.z * .78 + .22, .05);
            float reach = 1.32 / (1. + pow(far / (uEye.z * .62), 2.) * .9);
            float shade = mix(.50, lit / straight, .74) * mix(.62, 1.12, clamp(reach, 0., 1.)) * deep;
            vec3 base = pale;
            if (!front && uLining > .5) base = mix(vec3(l), pale, .85) * .62;
            vec3 o = base * shade;
            float rim = pow(1. - max(dot(M, toEye), 0.), 3.2);
            o += (base * .55 * lit + .035) * rim * (1. - uShine);
            float sheen = pow(max(dot(M, normalize(D + toEye)), 0.), 26.);
            o += vec3(.92, .96, 1.) * sheen * uShine * .20;
            // printed lines that throw light back when it is close
            float line = smoothstep(.30, .62, l) * uShine, close = exp(-pow(distance(vAt.xy, uPointer.xy) / 150., 2.)) * uPointer.z;
            o += line * (close * 1.1 + sheen * .35) * vec3(.93, 1., .98);
            colour = vec4(o * cover, cover) * uFade;
        }`;

    const SHADOW = `${SHARED}
        in vec3 vAt, vN, vT, vB, vAcross; in vec4 vFront, vBack; in vec3 vPull; in float vDye;
        uniform sampler2D uColourA, uColourB;
        out vec4 colour;
        void main() {
            vec4 spot = gl_FrontFacing ? vFront : vBack;
            if (mix(texture(uColourA, spot.xy).a, texture(uColourB, spot.zw).a, vDye) < .5 || vAt.z < -2.) discard;
            colour = vec4(1);
        }`;

    // The wall gives. An O that is pulled open pushes everything around it aside, and what passes behind the wall bulges it.
    const GIVE = `
        uniform vec4 uRings[RINGS]; // every O: its middle, its radius at rest, its radius now
        uniform vec4 uForms[RINGS]; // how far it is pulled aside, and how oval it is
        uniform vec4 uGulp;         // the bulge: where, how wide, how high
        float rim(vec2 v, vec4 form, float h) { vec2 n = v / (length(v) + 1e-4); return h + form.z * (n.x * n.x - n.y * n.y) + form.w * 2. * n.x * n.y; }`;

    const FLIGHT_VERTEX = `${SHARED}
        in vec4 aAt, aFace, aSpots; in vec3 aDim;
        uniform vec3 uSun; uniform float uCast, uClear;
        out vec3 vAt, vN; out vec4 vSpots; out vec2 vLight;
        void main() {
            vAt = aAt.xyz; vN = aFace.xyz; vSpots = aSpots + vec4(aDim.yz * uClear, 0., 0.); vLight = vec2(aAt.w, aDim.x);
            if (uCast > .5) { float k = uSun.z / max(uSun.z - max(vAt.z, 0.), 60.); gl_Position = onScreen(uSun.xy + (vAt.xy - uSun.xy) * k, 0.); }
            else gl_Position = onScreen(seen(vAt), vAt.z);
        }`;

    const FLIGHT = `${SHARED}${GIVE}
        in vec3 vAt, vN; in vec4 vSpots; in vec2 vLight;
        uniform sampler2D uColourA;
        uniform vec3 uPaint, uPointer; uniform float uSize, uFree, uShine, uSeen, uSpun; uniform int uWhich;
        out vec4 colour;
        const vec3 LUM = vec3(.3, .59, .11);
        float bright(vec4 c) { return dot(c.rgb, LUM); }
        void main() {
            float cover = 1.;
            if (vAt.z < 0.) {       // behind the wall, so only what lies in the opening can be seen
                vec4 form = uForms[uWhich]; vec2 v = seen(vAt) - uRings[uWhich].xy - form.xy;
                cover = smoothstep(.6, -.6, length(v) - rim(v, form, uRings[uWhich].w));
                if (cover < .02) discard;
            }
            bool out_ = gl_FrontFacing; float face = out_ ? 1. : -1.;
            vec2 spot = out_ ? vSpots.xy : vSpots.zw, texel = 1. / vec2(textureSize(uColourA, 0));
            // the inside of the fabric has the colour of the outside, without its print
            vec4 c = out_ || uSeen > .5 ? texture(uColourA, spot) : textureLod(uColourA, spot, 4.);
            float whole = smoothstep(.8, 1., c.a);
            // past the edge of the photo the fabric goes on in the colour next to it
            for (float k = 2.; k < 9.; k += 2.) c += textureLod(uColourA, spot, k) * (1. - c.a);
            vec3 pale = c.rgb / max(c.a, .02), N = normalize(vN) * face;
            float l = dot(pale, LUM);
            // the photo was lit from its own side: in the air that light is evened out, and the room lights it instead
            vec4 low = textureLod(uColourA, spot, 5.), all = textureLod(uColourA, spot, 12.);
            float mean = bright(all) / max(all.a, .02), dark = (1. - smoothstep(.10, .34, mean)) * (1. - uShine) * uFree;
            float even = min(1.45 + dark, mean / max(bright(low) / max(low.a, .02), .02));
            vec3 base = pale * mix(1., mix(even, 1., uShine * .8) * (out_ ? 1. : .8), uFree);
            // the weave
            vec2 weave = vec2(bright(texture(uColourA, spot + vec2(texel.x, 0))) - bright(texture(uColourA, spot - vec2(texel.x, 0))),
                              bright(texture(uColourA, spot + vec2(0, texel.y))) - bright(texture(uColourA, spot - vec2(0, texel.y)))) / (l + .12) * .16 * (1. - uShine) * whole;
            vec3 px = dFdx(vAt), py = dFdy(vAt); vec2 sx = dFdx(spot), sy = dFdy(spot);
            vec3 T = cross(py, N) * sx.x + cross(N, px) * sy.x, B = cross(py, N) * sx.y + cross(N, px) * sy.y;
            float big = max(dot(T, T), dot(B, B));
            vec3 M = big > 0. && (out_ || uSeen > .5) ? normalize(N - (T * weave.x + B * weave.y) * inversesqrt(big) * face) : N;
            vec3 toLight = uLight - vAt, toEye = normalize(vec3(uEye.xy, uEye.z) - vAt);
            float far = length(toLight); vec3 D = toLight / far;
            float lit = max(dot(M, D) * .78 + .22, 0.), straight = max(D.z * .78 + .22, .05), reach = clamp(1.32 / (1. + pow(far / (uEye.z * .62), 2.) * .9), 0., 1.);
            lit = mix(lit, .42 + .58 * lit, uSpun);     // the walls light it from all sides while it spins
            float open = .22 + .95 * clamp(out_ ? vLight.x : vLight.y, 0., 1.);
            float shade = mix(mix(.50, lit / straight, .74) * mix(.62, 1.12, reach), (.28 + .98 * lit) * open * (.62 + .5 * reach), uFree);
            // dark wool keeps its folds in the shade, pale wool keeps them in the light
            float peak = max(base.r, max(base.g, base.b)), top = 1.02 / max(peak, .05), knee = top * .62;
            float light = smoothstep(.45, .85, mean) * (1. - uShine) * uFree, bold = max(light, smoothstep(.6, .95, peak) * (1. - uShine) * uFree);
            shade = mix(shade, pow(shade, .5) * .90, dark * .85) * (1. - .22 * light);
            if (shade > knee) shade = mix(shade, knee + (top - knee) * (1. - exp((knee - shade) / (top - knee))), bold);
            vec3 o = base * shade;
            float edge = pow(1. - max(dot(M, toEye), 0.), 3.2) * mix(1., .5 * open, uFree);
            o += (base * .55 * lit + .035 + .05 * dark * lit) * edge * (1. - uShine);
            o += uPaint * base * .45 * max(0., .25 - M.z * .6) * open * uFree;      // colour thrown back by the wall
            float sheen = pow(max(dot(M, normalize(D + toEye)), 0.), 26.);
            o += vec3(.92, .96, 1.) * sheen * uShine * .20;
            float line = smoothstep(.30, .62, l) * uShine, close = exp(-pow(distance(vAt.xy, uPointer.xy) / 150., 2.)) * uPointer.z;
            o += line * (close * 1.1 + sheen * .35) * vec3(.93, 1., .98);
            if (vAt.z < 0.) o *= exp(vAt.z / (.06 * uSize));
            colour = vec4(o * cover, cover);
        }`;

    const FLIGHT_SHADOW = `${SHARED}
        in vec3 vAt, vN; in vec4 vSpots; in vec2 vLight; out vec4 colour;
        void main() { if (vAt.z < 0.) discard; colour = vec4(1); }`;

    const FLAT_VERTEX = `${SHARED}
        in vec2 aSpot; uniform vec4 uFrame; out vec2 vSpot, vAt;
        void main() { vSpot = aSpot; vAt = uFrame.xy + aSpot * uFrame.zw; gl_Position = onScreen(vAt, 0.); }`;

    const BLUR = `${SHARED}
        in vec2 vSpot, vAt; uniform sampler2D uPicture; uniform vec2 uAlong; out vec4 colour;
        void main() {
            vec2 at = vec2(vSpot.x, 1. - vSpot.y); float s = 0., w = 0.;
            for (int i = -7; i <= 7; i++) { float g = exp(-float(i * i) / 22.); s += texture(uPicture, at + uAlong * float(i)).r * g; w += g; }
            colour = vec4(s / w);
        }`;

    const PAINT = `${GIVE}
        uniform sampler2D uShadow;
        // where a point of the wall was before it gave
        vec2 before(vec2 p) {
            vec2 q = p;
            for (int i = 0; i < RINGS; i++) {
                float r = uRings[i].z;
                vec2 v = p - uRings[i].xy - uForms[i].xy; float d = length(v) + 1e-3, h = rim(v, uForms[i], uRings[i].w), keep = 1.;
                // next to another open O, that one decides
                for (int k = 0; k < RINGS; k++) if (k != i) keep *= mix(1., smoothstep(.9, 2., distance(p, uRings[k].xy + uForms[k].xy) / uRings[k].w), smoothstep(0., 4., abs(uRings[k].w - uRings[k].z)));
                q += (v * (sqrt(max(d * d - h * h + r * r, 0.)) / d - 1.) - uForms[i].xy * exp(-max(d - h, 0.) / (2. * r))) * keep;
            }
            vec2 g = p - uGulp.xy;
            return q - g * .5 * uGulp.w / uGulp.z * exp(-dot(g, g) / (uGulp.z * uGulp.z));
        }
        // how much brighter a slope of the wall is than the flat of it
        float turned(vec3 N, vec2 p) { vec3 D = normalize(uLight - vec3(p, 0.)); return (max(dot(N, D), 0.) * .85 + .15) / (D.z * .85 + .15); }
        uniform vec3 uRoomA, uRoomB, uShadeA, uShadeB, uQuietA, uQuietB, uInkA, uInkB;
        // paint is its colour in the light, shade the one it falls into away from the light and in a shadow
        vec3 wall(vec2 p, vec3 paint, vec3 shade) {
            float d = distance(p, uLight.xy) / max(uView.x, uView.y);
            vec4 fine = texture(uGrain, p / 300.);
            float grain = (texture(uGrain, p / 1400.).r - .5) * .09 + (fine.g + fine.b - 1.) * .04 + (texture(uGrain, p / 256.).a - .5) * .016;
            float light = 1. / (1. + d * d * 5.5);
            vec3 c = mix(paint, shade, (1. - light) * .28) * (.985 + .05 * light + grain);
            float s = texture(uShadow, vec2(p.x / uView.x, 1. - p.y / uView.y)).r;
            vec2 g = p - uGulp.xy;
            if (uGulp.w > .01) c *= turned(normalize(vec3(g * 2. * uGulp.w / (uGulp.z * uGulp.z) * exp(-dot(g, g) / (uGulp.z * uGulp.z)), 1.)), p);
            return mix(c, shade * (.80 + grain), s * .88);
        }`;

    const WALL = `${SHARED}${PAINT}
        in vec2 vSpot, vAt; out vec4 colour;
        void main() {
            float k = soaked(vAt), wet = k * (1. - k) * 4.;
            colour = vec4(wall(vAt, mix(uRoomA, uRoomB, k), mix(uShadeA, uShadeB, k)) * (1. - wet * .07), 1.);
        }`;

    const WORD = `${SHARED}${PAINT}
        in vec2 vSpot, vAt; out vec4 colour;
        uniform sampler2D uWord; uniform vec4 uFrame; uniform vec3 uVeil; uniform vec2 uOn; uniform float uOpen, uSunk; uniform int uWhich;
        // A round shaft through the wall. The piece of wall that closed the O sinks into it.
        vec3 shaft(vec2 v, vec2 c, float h, vec3 paint, vec3 shade) {
            v *= min(1., h * .985 / (length(v) + 1e-3));
            vec2 u = (c + v - uEye.xy) / uEye.z;
            float a = dot(u, u) + 1e-6, b = dot(v, u), side = (sqrt(max(b * b - a * (dot(v, v) - h * h), 0.)) - b) / a, deep = min(side, uSunk);
            vec2 q = v + u * deep; vec3 toLight = uLight - vec3(c + q, -deep);
            // light falls in at an angle, so the upper edge throws a shadow
            float soft = .22 + .5 * deep / h, open = 1. - smoothstep(1. - soft, 1. + soft, length(q + toLight.xy * deep / toLight.z) / h);
            vec3 floor_ = wall(c + q, paint, shade) * mix(.30, 1., open), wall_ = paint * (.20 + .86 * open * max(dot(vec3(-q / h, 0.), normalize(toLight)), 0.));
            return (side < uSunk ? wall_ : floor_) * exp(-deep / (h * 1.15));
        }
        void main() {
            vec2 t = texture(uWord, (before(vAt) - uFrame.xy) / uFrame.zw).rg;
            float k = soaked(vAt), on = mix(uOn.x, uOn.y, k);
            vec3 paint = mix(uRoomA, uRoomB, k), shade = mix(uShadeA, uShadeB, k), ink = mix(uInkA, uInkB, k);
            vec3 quiet = mix(uQuietA, uQuietB, k);
            // on its way to being chosen a name first takes the full colour of the shade, never a mud of the two
            vec3 tone = mix(mix(quiet, shade, min(on * 2.2, 1.)), ink, smoothstep(.5, 1., on));
            vec3 face = wall(vAt, tone, mix(shade, ink * .55, on)), hole = vec3(0);
            float a = t.r, g = 0.;
            if (uOpen > .002) {
                vec4 ring = uRings[uWhich], form = uForms[uWhich]; vec2 v = vAt - ring.xy - form.xy; float d = length(v) + 1e-3, h = rim(v, form, ring.w);
                // its edge is round, like a lip
                float bend = clamp(1. - (d - h) / (ring.z * .40), 0., 1.) * uOpen;
                if (d < h + ring.z) face *= turned(normalize(vec3(-v / d * bend, sqrt(max(1. - bend * bend, .03)))), vAt);
                g = t.g; hole = shaft(v, ring.xy + form.xy, h, paint, shade);
            }
            vec3 o = (hole * g + face * a) / max(a + g, 1e-4);
            float c = clamp(a + g, 0., 1.) * mix(1., smoothstep(uVeil.z - 60., uVeil.z, distance(vAt, uVeil.xy)), 1. - on);
            colour = vec4(o * c, c);
        }`;

    // Soft patterns that repeat without a seam: used for the canvas of the wall and the edge of the dye.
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

    class Room {
        /** rings is how many O's there are. */
        constructor(canvas, rings) {
            this.rings = rings;
            const gl = this.gl = canvas.getContext('webgl2', { antialias: true, alpha: false, powerPreference: 'high-performance' });
            if (!gl) throw new Error('No WebGL 2');
            this.canvas = canvas;
            // All are started before any is waited for, so they can be prepared side by side.
            const started = Object.entries({ cloth: [CLOTH_VERTEX, CLOTH], shadow: [CLOTH_VERTEX, SHADOW], flight: [FLIGHT_VERTEX, FLIGHT], flightShadow: [FLIGHT_VERTEX, FLIGHT_SHADOW], blur: [FLAT_VERTEX, BLUR], wall: [FLAT_VERTEX, WALL], word: [FLAT_VERTEX, WORD] })
                .map(([name, sources]) => [name, this.begin(...sources)]);
            this.programs = Object.fromEntries(started.map(([name, p]) => [name, this.finish(p)]));
            this.square = gl.createVertexArray();
            gl.bindVertexArray(this.square);
            this.points(new Float32Array([0, 0, 1, 0, 0, 1, 1, 1]));
            const [n, data] = grain();
            this.grain = this.texture(gl.LINEAR_MIPMAP_LINEAR, gl.LINEAR, gl.REPEAT);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA8, n, n, 0, gl.RGBA, gl.UNSIGNED_BYTE, data);
            gl.generateMipmap(gl.TEXTURE_2D);
        }

        begin(vertex, fragment) {
            const gl = this.gl, p = gl.createProgram();
            for (const [type, source] of [[gl.VERTEX_SHADER, vertex], [gl.FRAGMENT_SHADER, fragment]]) {
                const s = gl.createShader(type);
                gl.shaderSource(s, source.replace('precision', `#define RINGS ${this.rings}\n        precision`)); gl.compileShader(s); gl.attachShader(p, s);
            }
            ['aSpot', 'aAt', 'aFace', 'aSpots', 'aDim'].forEach((name, i) => gl.bindAttribLocation(p, i, name));
            gl.linkProgram(p);
            return p;
        }

        finish(p) {
            const gl = this.gl, at = {};
            if (!gl.getProgramParameter(p, gl.LINK_STATUS)) throw new Error([gl.getProgramInfoLog(p), ...gl.getAttachedShaders(p).map((s) => gl.getShaderInfoLog(s))].join('\n'));
            for (let i = 0; i < gl.getProgramParameter(p, gl.ACTIVE_UNIFORMS); i++) {
                const { name } = gl.getActiveUniform(p, i);
                at[name.replace('[0]', '')] = gl.getUniformLocation(p, name);
            }
            return { p, at };
        }

        points(data) {
            const gl = this.gl;
            gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
            gl.bufferData(gl.ARRAY_BUFFER, data, gl.STATIC_DRAW);
            gl.enableVertexAttribArray(0);
            gl.vertexAttribPointer(0, 2, gl.FLOAT, false, 0, 0);
        }

        texture(small = this.gl.LINEAR, large = small, wrap = this.gl.CLAMP_TO_EDGE) {
            const gl = this.gl, t = gl.createTexture();
            gl.activeTexture(gl.TEXTURE0);
            gl.bindTexture(gl.TEXTURE_2D, t);
            for (const [k, v] of [[gl.TEXTURE_MIN_FILTER, small], [gl.TEXTURE_MAG_FILTER, large], [gl.TEXTURE_WRAP_S, wrap], [gl.TEXTURE_WRAP_T, wrap]]) gl.texParameteri(gl.TEXTURE_2D, k, v);
            return t;
        }

        put(texture, w, h, data, kind = 'RGBA32F') {
            const gl = this.gl, format = { RGBA32F: gl.RGBA, RG32F: gl.RG }[kind];
            gl.activeTexture(gl.TEXTURE0);
            gl.bindTexture(gl.TEXTURE_2D, texture);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl[kind], w, h, 0, format, gl.FLOAT, data);
        }

        /** One colour of a garment, front and back side by side in one texture.
            sides is [{ picture, relief, tall }], tall being the garment's height in the picture. */
        look(sides) {
            const gl = this.gl, wide = sides.reduce((sum, s) => sum + s.picture.naturalWidth + GAP, -GAP), high = Math.max(...sides.map((s) => s.picture.naturalHeight));
            const colour = this.texture(gl.LINEAR_MIPMAP_LINEAR, gl.LINEAR);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA8, wide, high, 0, gl.RGBA, gl.UNSIGNED_BYTE, null);
            gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
            const w = Math.round(wide / 4), h = Math.round(high / 4), out = new Float32Array(w * h * 4);
            const paper = document.createElement('canvas'), pen = paper.getContext('2d', { willReadFrequently: true });
            paper.width = w; paper.height = h;
            let left = 0;
            const spots = sides.map(({ picture, relief, tall }) => {
                gl.texSubImage2D(gl.TEXTURE_2D, 0, left, 0, gl.RGBA, gl.UNSIGNED_BYTE, picture);
                pen.drawImage(relief, left / wide * w, 0, picture.naturalWidth / wide * w, picture.naturalHeight / high * h);
                const spot = { x: left / wide, w: picture.naturalWidth / wide, h: picture.naturalHeight / high, tall };
                left += picture.naturalWidth + GAP;
                return spot;
            });
            gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
            gl.generateMipmap(gl.TEXTURE_2D);

            const raw = pen.getImageData(0, 0, w, h).data, soften = (from, r) => {
                const g = Array.from({ length: r * 4 + 1 }, (_, i) => Math.exp(-((i - r * 2) ** 2) / (r * r))), sum = g.reduce((a, b) => a + b);
                let v = from;
                for (const [dx, dy] of [[1, 0], [0, 1]]) {
                    const to = new Float32Array(v.length);
                    for (let y = 0, i = 0; y < h; y++) for (let x = 0; x < w; x++, i++) {
                        let t = 0;
                        for (let k = 0; k < g.length; k++) t += v[Math.min(h - 1, Math.max(0, y + (k - r * 2) * dy)) * w + Math.min(w - 1, Math.max(0, x + (k - r * 2) * dx))] * g[k];
                        to[i] = t / sum;
                    }
                    v = to;
                }
                return v;
            };
            const fine = soften(Float32Array.from({ length: w * h }, (_, i) => raw[i * 4] / 255), 1), broad = soften(fine, 2);
            for (let y = 0, i = 0; y < h; y++) for (let x = 0; x < w; x++, i++) {
                const side = spots[spots.length > 1 && x / w >= spots[1].x - GAP / wide / 2 ? 1 : 0], steep = PUFF * side.tall * w / wide;
                out[i * 4] = broad[i];
                out[i * 4 + 1] = (fine[y * w + Math.min(w - 1, x + 1)] - fine[y * w + Math.max(0, x - 1)]) / 2 * steep;
                out[i * 4 + 2] = (fine[Math.min(h - 1, y + 1) * w + x] - fine[Math.max(0, y - 1) * w + x]) / 2 * steep;
                out[i * 4 + 3] = 1;
            }
            const relief = this.texture();
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA16F, w, h, 0, gl.RGBA, gl.FLOAT, out);
            return { colour, relief, spots };
        }

        /** What a cloth needs on the graphics side. */
        sew(cloth) {
            const gl = this.gl, sewn = { array: gl.createVertexArray(), nodes: this.texture(gl.NEAREST), spots: this.texture(gl.NEAREST), pull: this.texture(gl.NEAREST), count: cloth.faces.length };
            this.put(sewn.pull, cloth.nx, cloth.ny, cloth.pull, 'RG32F');
            gl.bindVertexArray(sewn.array);
            this.points(cloth.grid);
            gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, gl.createBuffer());
            gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, cloth.faces, gl.STATIC_DRAW);
            gl.bindVertexArray(null);
            return sewn;
        }

        /** The same for a garment on its way. */
        cut(flight) {
            const gl = this.gl, { shape } = flight, made = { array: gl.createVertexArray(), points: gl.createBuffer(), spots: gl.createBuffer(), counts: shape.counts.map((c) => c * 12) };
            gl.bindVertexArray(made.array);
            gl.bindBuffer(gl.ARRAY_BUFFER, made.points);
            gl.bufferData(gl.ARRAY_BUFFER, flight.points.byteLength, gl.DYNAMIC_DRAW);
            for (const [i, count, at] of [[1, 4, 0], [2, 4, 16]]) { gl.enableVertexAttribArray(i); gl.vertexAttribPointer(i, count, gl.FLOAT, false, 32, at); }
            gl.bindBuffer(gl.ARRAY_BUFFER, made.spots);
            for (const [i, count, at] of [[3, 4, 0], [4, 3, 16]]) { gl.enableVertexAttribArray(i); gl.vertexAttribPointer(i, count, gl.FLOAT, false, 32, at); }
            gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, gl.createBuffer());
            gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, shape.faces, gl.STATIC_DRAW);
            gl.bindVertexArray(null);
            return made;
        }

        /** Which places of the photo a garment on its way shows. */
        print(made, spots) {
            const gl = this.gl;
            gl.bindBuffer(gl.ARRAY_BUFFER, made.spots);
            gl.bufferData(gl.ARRAY_BUFFER, spots, gl.STATIC_DRAW);
        }

        size(w, h, ratio) {
            const gl = this.gl, sw = Math.ceil(w / 5), sh = Math.ceil(h / 5);
            this.canvas.width = Math.round(w * ratio);
            this.canvas.height = Math.round(h * ratio);
            this.view = [w, h];
            for (const old of this.shades || []) { gl.deleteTexture(old.texture); gl.deleteFramebuffer(old.frame); }
            this.shades = [0, 1].map(() => {
                const texture = this.texture(), frame = gl.createFramebuffer();
                gl.texImage2D(gl.TEXTURE_2D, 0, gl.R8, sw, sh, 0, gl.RED, gl.UNSIGNED_BYTE, null);
                gl.bindFramebuffer(gl.FRAMEBUFFER, frame);
                gl.framebufferTexture2D(gl.FRAMEBUFFER, gl.COLOR_ATTACHMENT0, gl.TEXTURE_2D, texture, 0);
                return { texture, frame, w: sw, h: sh };
            });
            gl.bindFramebuffer(gl.FRAMEBUFFER, null);
        }

        /** One name: how much ink there is, and how much hole, at every pixel. */
        word(old, w, h, data) {
            const gl = this.gl, t = old || this.texture();
            gl.activeTexture(gl.TEXTURE0);
            gl.bindTexture(gl.TEXTURE_2D, t);
            gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
            gl.texImage2D(gl.TEXTURE_2D, 0, gl.RG8, w, h, 0, gl.RG, gl.UNSIGNED_BYTE, data);
            return t;
        }

        use(name, scene, values = {}, pictures = {}) {
            const gl = this.gl, { p, at } = this.programs[name];
            gl.useProgram(p);
            const all = { uView: this.view, uEye: scene.eye, uLight: scene.light, uWave: scene.wave, uRings: scene.rings, uForms: scene.forms, uGulp: scene.gulp, uFrame: [0, 0, ...this.view], ...values };
            for (const [k, v] of Object.entries(all)) {
                if (!at[k]) continue;
                if (k === 'uWhich') gl.uniform1i(at[k], v); else if (typeof v === 'number') gl.uniform1f(at[k], v); else gl[`uniform${Math.min(v.length, 4)}fv`](at[k], v);
            }
            let unit = 0;
            for (const [k, t] of Object.entries({ uGrain: this.grain, ...pictures })) {
                if (!at[k]) continue;
                gl.activeTexture(gl.TEXTURE0 + unit);
                gl.bindTexture(gl.TEXTURE_2D, t);
                gl.uniform1i(at[k], unit++);
            }
        }

        flat() { this.gl.bindVertexArray(this.square); this.gl.drawArrays(this.gl.TRIANGLE_STRIP, 0, 4); }

        /** part 0 is all of it; 1 is the solid fabric only and 2 its soft edge, for when layers cross. */
        garment(name, scene, g, part = 0) {
            const gl = this.gl, { sewn, from, to } = g;
            this.use(name, scene, {
                uPart: part, uSize: g.size, uPuff: PUFF, uDyeing: to ? 1 : 0, uCast: name === 'shadow' ? 1 : 0, uSun: scene.sun, uPointer: scene.pointer,
                uShine: g.shine, uLining: g.lining ? 1 : 0, uFade: g.fade, uNear: g.fade < 1 ? 14 : 0
            }, {
                uNodes: sewn.nodes, uSpots: sewn.spots, uPull: sewn.pull, uColourA: from.colour, uReliefA: from.relief,
                uColourB: (to || from).colour, uReliefB: (to || from).relief
            });
            gl.bindVertexArray(sewn.array);
            gl.drawElements(gl.TRIANGLES, sewn.count, gl.UNSIGNED_INT, 0);
        }

        /** A garment on its way: its front, its back, and the inside seen past an edge. */
        flight(name, scene, g) {
            const gl = this.gl, { made } = g.flight, [front, back, inside] = made.counts;
            this.use(name, scene, { uSize: g.size, uCast: name === 'flight' ? 0 : 1, uSun: scene.sun, uPointer: scene.pointer, uShine: g.shine, uFree: g.free, uClear: g.clear, uSpun: g.state === 'leaving' ? Math.abs(Math.sin(g.left)) : 0, uPaint: scene.roomB, uWhich: g.word, uSeen: 0 }, { uColourA: g.from.colour });
            gl.bindVertexArray(made.array);
            gl.drawElements(gl.TRIANGLES, front + back, gl.UNSIGNED_INT, 0);
            const { at } = this.programs[name];
            if (at.uSeen) gl.uniform1f(at.uSeen, 1);
            gl.drawElements(gl.TRIANGLES, inside, gl.UNSIGNED_INT, (front + back) * 4);
        }

        draw(scene) {
            const gl = this.gl, [one, two] = this.shades;
            for (const { flight } of scene.flights) { gl.bindBuffer(gl.ARRAY_BUFFER, flight.made.points); gl.bufferData(gl.ARRAY_BUFFER, flight.points, gl.DYNAMIC_DRAW); }
            for (const g of scene.garments) this.put(g.sewn.nodes, g.cloth.nx, g.cloth.ny, g.cloth.fill(g.size, g.at));
            gl.disable(gl.BLEND); gl.disable(gl.DEPTH_TEST); gl.frontFace(gl.CW);
            gl.bindFramebuffer(gl.FRAMEBUFFER, one.frame);
            gl.viewport(0, 0, one.w, one.h);
            gl.clearColor(0, 0, 0, 0); gl.clear(gl.COLOR_BUFFER_BIT);
            for (const g of scene.garments) if (g.fade === 1) this.garment('shadow', scene, g);
            for (const g of scene.flights) this.flight('flightShadow', scene, g);
            for (const k of [1.6, 1.6, 0.9, 0.9].map((v, i) => (i % 2 ? [0, v / one.h] : [v / one.w, 0]))) {
                const [from, to] = k[0] ? [one, two] : [two, one];
                gl.bindFramebuffer(gl.FRAMEBUFFER, to.frame);
                this.use('blur', scene, { uAlong: k }, { uPicture: from.texture });
                this.flat();
            }
            gl.bindFramebuffer(gl.FRAMEBUFFER, null);
            gl.viewport(0, 0, this.canvas.width, this.canvas.height);
            gl.clear(gl.DEPTH_BUFFER_BIT);
            const paint = { uRoomA: scene.roomA, uRoomB: scene.roomB, uShadeA: scene.shadeA, uShadeB: scene.shadeB, uQuietA: scene.quietA, uQuietB: scene.quietB, uInkA: scene.inkA, uInkB: scene.inkB }, shade = { uShadow: one.texture };
            this.use('wall', scene, paint, shade);
            this.flat();
            gl.enable(gl.BLEND); gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
            for (const w of [...scene.words].sort((a, b) => a.on + a.was - b.on - b.was)) {
                this.use('word', scene, { ...paint, uFrame: [w.frame[0], w.frame[1] + w.shift, w.frame[2], w.frame[3]], uWhich: scene.words.indexOf(w), uVeil: scene.veil, uOpen: w.open, uSunk: w.sunk, uOn: [w.was, w.on] }, { ...shade, uWord: w.texture });
                this.flat();
            }
            gl.enable(gl.DEPTH_TEST);
            for (const g of scene.flights) this.flight('flight', scene, g);
            for (const part of scene.crossing ? [1, 2] : [0]) {
                gl.depthMask(part < 2);
                for (const g of scene.garments) this.garment('cloth', scene, g, part);
            }
            gl.depthMask(true);
        }
    }

    window.Room = Room;
})();
