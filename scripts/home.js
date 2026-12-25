// The home sculpture: a dotted gyroid that crumbles onto the name. Dots leave its underside,
// fall, heap up on the letters, pour through the gaps between them and scatter when touched.
(() => {
    const canvas = document.getElementById('sculpture');
    const name = document.querySelector('.name');
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
    const isPhone = () => innerWidth <= 760;

    const LENS = Math.tan(Math.PI / 8); // half of a 45 degree view
    const CAMERA_Z = 22.5;
    const REST = { x: 0, y: 0.4, z: -0.62 };
    const FLOATS = 8; // per dot: position, normal, two random seeds

    // Outlines of the two lines of the name, in the font's own units, at the three widths home.css uses.
    // If the lettering in home.css changes, these need redrawing from assets/fonts/Anybody-latin.woff2.
    const EM = 2000;
    const BASELINE = (1590 - 480) / 2 / EM; // below the middle of a line
    const OUTLINES = {
        wide: [
            'M99 0H689L821 -264H1575L1705 0H2295L1567 -1352H829ZM968 -606 1198 -1072H1200L1430 -606ZM2458 0H3024V-962H3028L3748 0H4638V-1350H4072V-426H4071L3372 -1350H2458ZM4920 0H6050Q6412 0 6637 -161Q6862 -322 6862 -676Q6862 -1030 6638 -1190Q6414 -1350 6050 -1350H4920ZM5486 -362V-988H5920Q6110 -988 6203 -917Q6296 -846 6296 -676Q6296 -506 6203 -434Q6110 -362 5920 -362ZM7037 0H7603V-426H8251Q8543 -426 8717 -536Q8891 -646 8891 -888Q8891 -1132 8727 -1241Q8563 -1350 8291 -1350H7037ZM8304 0H8944L8308 -632H7732ZM7603 -766V-988H8129Q8231 -988 8278 -962Q8325 -936 8325 -876Q8325 -818 8279 -792Q8233 -766 8129 -766ZM9070 0H10728V-362H9636V-509H10626V-845H9636V-988H10728V-1350H9070ZM10840 0H11430L11562 -264H12316L12446 0H13036L12308 -1352H11570ZM11709 -606 11939 -1072H11941L12171 -606Z',
            'M140 0H1416Q1778 0 1905 -96Q2032 -192 2032 -370Q2032 -544 1894 -614Q1756 -684 1632 -690Q1758 -696 1860 -778Q1962 -860 1962 -1016Q1962 -1180 1829 -1265Q1696 -1350 1328 -1350H140ZM706 -362V-533H1310Q1416 -533 1441 -514Q1466 -496 1466 -450Q1466 -404 1441 -383Q1416 -362 1310 -362ZM706 -827V-988H1252Q1334 -988 1361 -969Q1388 -950 1388 -912Q1388 -872 1362 -850Q1336 -827 1250 -827ZM2113 0H2703L2835 -264H3589L3719 0H4309L3581 -1352H2843ZM2982 -606 3212 -1072H3214L3444 -606ZM5282 8Q5723 6 5877 -185L5930 0H6276V-776H5345V-478H5680L5678 -474Q5654 -422 5574 -387Q5493 -352 5306 -352Q5106 -352 4981 -437Q4856 -522 4856 -680Q4856 -838 4981 -921Q5106 -1004 5304 -1004Q5494 -1004 5590 -966Q5686 -929 5710 -872H6276Q6256 -1100 5977 -1232Q5698 -1364 5302 -1364Q4848 -1364 4566 -1191Q4284 -1018 4284 -680Q4284 -344 4556 -168Q4828 8 5282 8ZM6552 0H8006V-362H7118V-1350H6552ZM8282 0H8842V-1350H8282ZM10150 16Q10614 16 10906 -160Q11198 -336 11198 -674Q11198 -1014 10906 -1189Q10614 -1364 10150 -1364Q9686 -1364 9395 -1190Q9104 -1016 9104 -674Q9104 -336 9396 -160Q9688 16 10150 16ZM10150 -346Q9936 -346 9803 -429Q9670 -512 9670 -674Q9670 -838 9803 -920Q9936 -1002 10150 -1002Q10366 -1002 10499 -920Q10632 -838 10632 -674Q10632 -512 10499 -429Q10366 -346 10150 -346ZM11364 0H11930V-962H11934L12654 0H13544V-1350H12978V-426H12977L12278 -1350H11364ZM13904 0H14464V-1350H13904Z'
        ],
        upright: [
            'M54 0H524L593 -289H984L1052 0H1522L1109 -1351H466ZM666 -587 787 -1086H791L912 -587ZM1585 0H2039V-1029H2044L2426 0H3143V-1350H2688L2684 -345H2681L2309 -1350H1585ZM3269 0H4071Q4373 0 4486 -154Q4598 -309 4598 -676Q4598 -1043 4486 -1196Q4374 -1350 4071 -1350H3269ZM3725 -308V-1042H3946Q4049 -1042 4096 -994Q4142 -945 4142 -676Q4142 -406 4096 -357Q4049 -308 3946 -308ZM4671 0H5129V-503H5528Q5786 -503 5873 -622Q5960 -741 5960 -916Q5960 -1094 5878 -1222Q5796 -1350 5547 -1350H4671ZM5499 0H5994L5649 -637L5197 -622ZM5129 -780V-1042H5394Q5455 -1042 5478 -1010Q5502 -978 5502 -910Q5502 -843 5479 -812Q5456 -780 5394 -780ZM6036 0H7104V-308H6493V-532H7053V-825H6493V-1042H7104V-1350H6036ZM7144 0H7614L7683 -289H8074L8142 0H8612L8199 -1351H7556ZM7756 -587 7877 -1086H7881L8002 -587Z',
            'M76 0H956Q1254 0 1318 -114Q1381 -229 1381 -389Q1381 -526 1312 -618Q1243 -711 1110 -718Q1244 -722 1295 -815Q1346 -908 1346 -1020Q1346 -1133 1280 -1242Q1213 -1350 924 -1350H76ZM533 -308V-575H839Q900 -575 912 -542Q925 -510 925 -437Q925 -364 912 -336Q900 -308 840 -308ZM533 -848V-1044H810Q859 -1044 872 -1022Q886 -1001 886 -952Q886 -902 873 -875Q860 -848 809 -848ZM1402 0H1872L1941 -289H2332L2400 0H2870L2457 -1351H1814ZM2014 -587 2135 -1086H2139L2260 -587ZM3479 8Q3777 7 3879 -137L3931 0H4185V-739H3542V-473H3720L3719 -470Q3707 -364 3665 -332Q3623 -299 3523 -299Q3414 -299 3352 -367Q3289 -435 3289 -665Q3289 -950 3352 -1003Q3414 -1056 3519 -1056Q3620 -1056 3668 -1026Q3716 -995 3728 -859H4185Q4175 -1045 4036 -1204Q3896 -1363 3518 -1363Q3111 -1363 2970 -1184Q2829 -1004 2829 -680Q2829 -362 2965 -177Q3101 8 3479 8ZM4305 0H5273V-306H4762V-1350H4305ZM5393 0H5848V-1350H5393ZM6662 12Q7072 12 7218 -170Q7364 -351 7364 -675Q7364 -1000 7218 -1182Q7072 -1363 6662 -1363Q6252 -1363 6106 -1182Q5961 -1001 5961 -675Q5961 -351 6107 -170Q6253 12 6662 12ZM6662 -296Q6549 -296 6482 -350Q6416 -403 6416 -675Q6416 -953 6482 -1004Q6549 -1055 6662 -1055Q6776 -1055 6842 -1004Q6909 -953 6909 -675Q6909 -403 6842 -350Q6776 -296 6662 -296ZM7429 0H7883V-1029H7888L8270 0H8987V-1350H8532L8528 -345H8525L8153 -1350H7429ZM9149 0H9604V-1350H9149Z'
        ],
        phone: [
            'M21 0H399L421 -308H536L556 0H935L762 -1352H191ZM438 -573 475 -1097H481L519 -573ZM968 0H1336V-1081H1344L1467 0H2053V-1350H1682L1675 -283H1671L1547 -1350H968ZM2106 0H2660Q2915 0 2942 -150Q2969 -299 2969 -676Q2969 -1053 2943 -1201Q2917 -1350 2660 -1350H2106ZM2478 -267V-1083H2539Q2574 -1083 2585 -1052Q2596 -1020 2596 -676Q2596 -332 2585 -299Q2574 -267 2539 -267ZM3009 0H3385V-563H3596Q3828 -563 3848 -688Q3868 -813 3868 -937Q3868 -1065 3849 -1208Q3831 -1350 3599 -1350H3009ZM3504 0H3889L3765 -642L3407 -616ZM3385 -792V-1083H3453Q3481 -1083 3487 -1047Q3492 -1011 3492 -936Q3492 -864 3488 -828Q3483 -792 3453 -792ZM3912 0H4533V-267H4286V-550H4519V-811H4286V-1083H4533V-1350H3912ZM4561 0H4940L4962 -308H5076L5097 0H5476L5302 -1352H4732ZM4979 -573 5016 -1097H5022L5060 -573Z',
            'M27 0H608Q857 0 871 -129Q886 -258 886 -404Q886 -513 870 -622Q853 -732 715 -739Q855 -742 867 -844Q879 -946 879 -1025Q879 -1097 863 -1224Q847 -1350 617 -1350H27ZM402 -267V-608H481Q509 -608 512 -565Q514 -522 514 -429Q514 -335 512 -301Q509 -267 483 -267ZM402 -865V-1087H476Q498 -1087 502 -1063Q506 -1040 506 -984Q506 -926 503 -896Q500 -865 474 -865ZM915 0H1293L1315 -308H1430L1450 0H1829L1656 -1352H1085ZM1332 -573 1369 -1097H1375L1413 -573ZM2213 8Q2402 6 2464 -101L2515 0H2699V-712H2275V-471H2334L2334 -468Q2332 -321 2318 -290Q2305 -259 2272 -259Q2232 -259 2216 -314Q2201 -370 2201 -654Q2201 -1035 2217 -1066Q2233 -1097 2265 -1097Q2299 -1097 2311 -1072Q2322 -1047 2325 -849H2699Q2696 -1004 2663 -1184Q2630 -1364 2265 -1364Q1895 -1364 1860 -1179Q1826 -994 1826 -680Q1826 -376 1860 -184Q1893 8 2213 8ZM2751 0H3350V-263H3126V-1350H2751ZM3403 0H3779V-1350H3403ZM4267 9Q4636 9 4672 -177Q4708 -364 4708 -676Q4708 -989 4672 -1177Q4636 -1364 4267 -1364Q3898 -1364 3863 -1177Q3828 -991 3828 -676Q3828 -364 3864 -177Q3900 9 4267 9ZM4267 -258Q4232 -258 4216 -289Q4199 -320 4199 -676Q4199 -1042 4216 -1069Q4232 -1097 4267 -1097Q4303 -1097 4320 -1069Q4337 -1042 4337 -676Q4337 -320 4320 -289Q4303 -258 4267 -258ZM4745 0H5114V-1081H5122L5245 0H5831V-1350H5460L5453 -283H5449L5325 -1350H4745ZM5892 0H6268V-1350H5892Z'
        ],
    };

    const vertexShader = `
        uniform mat3 uRotation;
        uniform vec3 uOffset;
        uniform vec2 uLens;
        uniform vec2 uPointer;
        uniform float uTime;
        uniform float uIntro;
        uniform float uPixel;
        uniform float uEdge;
        uniform float uCrumble;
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
            // The underside thins out towards the name. Falling grains take over from these dots.
            float height = gl_Position.y / gl_Position.w - uEdge;
            if (height < uCrumble * (0.16 + 0.84 * pow(aSeed.x, 1.3))) gl_Position = vec4(2.0, 2.0, 2.0, 1.0);

            vSeed = aSeed.x;
            vDepth = clamp(depth / 7.0, 0.0, 1.0);
        }
    `;

    const grainShader = `
        uniform vec2 uView;
        uniform float uPixel;
        attribute vec4 aGrain; // x and y in pixels, size, seed
        varying float vSeed;
        varying float vDepth;

        void main() {
            gl_Position = vec4(aGrain.x / uView.x * 2.0 - 1.0, 1.0 - aGrain.y / uView.y * 2.0, 0.0, 1.0);
            gl_PointSize = aGrain.z * uPixel;
            vSeed = aGrain.w;
            vDepth = 0.24;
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

    const gl = canvas.getContext('webgl', { antialias: false, depth: false, powerPreference: 'high-performance' });
    if (!gl) return; // No 3D support: the name stands on its own.

    function link(vertexSource) {
        const program = gl.createProgram();
        [[gl.VERTEX_SHADER, vertexSource], [gl.FRAGMENT_SHADER, fragmentShader]].forEach(([type, source]) => {
            const shader = gl.createShader(type);
            gl.shaderSource(shader, source);
            gl.compileShader(shader);
            gl.attachShader(program, shader);
        });
        gl.linkProgram(program);
        return gl.getProgramParameter(program, gl.LINK_STATUS) ? program : null;
    }
    const program = link(vertexShader);
    const grainProgram = link(grainShader);
    if (!program || !grainProgram) return;

    const dots = buildDots(isPhone() ? 34000 : 85000);
    const dotBuffer = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, dotBuffer);
    gl.bufferData(gl.ARRAY_BUFFER, dots, gl.STATIC_DRAW);
    const dotAttributes = [['aPosition', 3, 0], ['aNormal', 3, 12], ['aSeed', 2, 24]]
        .map(([key, size, offset]) => [gl.getAttribLocation(program, key), size, offset]);
    const grainAttribute = gl.getAttribLocation(grainProgram, 'aGrain');
    const grainBuffer = gl.createBuffer();
    gl.enable(gl.BLEND);
    gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);

    const locate = (owner, names) => Object.fromEntries(names.map((key) => [key, gl.getUniformLocation(owner, key)]));
    const uniform = locate(program, ['uRotation', 'uOffset', 'uLens', 'uPointer', 'uTime', 'uIntro', 'uFade', 'uPixel', 'uEdge', 'uCrumble']);
    const grainUniform = locate(grainProgram, ['uView', 'uPixel', 'uFade']);

    const spin = { x: 0.1, y: 0.33, z: -0.08 };
    const pointer = { x: 0, y: 0 };
    const look = { x: 0, y: 0 };
    const pull = { x: 0, y: 0, toX: 0, toY: 0 };
    let drag = null;
    let frame = 0;
    let last = 0;
    let time = 0;
    let intro = 0; // 0 to 1 over the first 1.8 seconds
    let settle = 0;
    let owed = 0; // grain steps still to run, 60 a second

    const clamp = (value, limit) => Math.max(-limit, Math.min(limit, value));

    // --- Grains --------------------------------------------------------------
    // The page is a grid of small cells. A cell is empty, part of a letter, or holds a resting grain.

    const CELL = 3;
    const EMPTY = 0, LETTER = 1, SAND = 2;
    const FALLING = 1, RESTING = 2;
    const MOST = isPhone() ? 6000 : 14000;
    const SHED = isPhone() ? 6 : 15; // new grains each step
    const GRAVITY = 0.16;
    const grains = Array.from({ length: MOST }, () => ({ state: 0, x: 0, y: 0, vx: 0, vy: 0, age: 0, life: 0, seed: 0 }));
    const drawn = new Float32Array(MOST * 4);
    const brush = { x: 0, y: 0, dx: 0, dy: 0, force: 0 };
    let grid = new Uint8Array(0);
    let columns = 0;
    let rows = 0;
    let edge = 0;    // top of the name, in pixels
    let crumble = 0; // height of the zone where the sculpture comes apart
    let rotation = [];
    let offset = [];

    function layLetters() {
        columns = Math.ceil(innerWidth / CELL);
        rows = Math.ceil(innerHeight / CELL) + 4;
        grid = new Uint8Array(columns * rows);
        grains.forEach((grain) => { grain.state = 0; });

        const plan = document.createElement('canvas');
        plan.width = columns;
        plan.height = rows;
        const pen = plan.getContext('2d', { willReadFrequently: true });
        const outlines = OUTLINES[isPhone() ? 'phone' : innerWidth <= innerHeight ? 'upright' : 'wide'];
        [...name.children].forEach((line, i) => {
            const box = line.getBoundingClientRect();
            const size = parseFloat(getComputedStyle(line).fontSize);
            const scale = size / EM / CELL;
            pen.setTransform(scale, 0, 0, scale, box.left / CELL, (box.top + box.height / 2 + BASELINE * size) / CELL);
            pen.fill(new Path2D(outlines[i]));
        });
        const pixels = pen.getImageData(0, 0, columns, rows).data;
        let top = rows;
        for (let i = 0; i < grid.length; i += 1) {
            if (pixels[i * 4 + 3] < 110) continue;
            grid[i] = LETTER;
            top = Math.min(top, Math.floor(i / columns));
        }
        edge = top * CELL;
        crumble = Math.min(innerHeight * 0.28, 260);
    }

    // Pick dots at random. Any that the crumbling edge has just hidden starts to fall from where it was.
    function shed(count) {
        let next = 0;
        const zone = (crumble / innerHeight) * 2;
        const line = 1 - (edge / innerHeight) * 2;
        for (let tries = count * 14; tries > 0 && count > 0; tries -= 1) {
            const i = Math.floor(Math.random() * (dots.length / FLOATS)) * FLOATS;
            const x = dots[i], y = dots[i + 1], z = dots[i + 2];
            const depth = -(rotation[2] * x + rotation[5] * y + rotation[8] * z + offset[2]) * LENS;
            const up = (rotation[1] * x + rotation[4] * y + rotation[7] * z + offset[1]) / depth - line;
            if (up < zone * 0.1 || up > zone * (0.16 + 0.84 * dots[i + 6] ** 1.3)) continue;
            const across = (rotation[0] * x + rotation[3] * y + rotation[6] * z + offset[0]) / depth * innerHeight / innerWidth;
            if (Math.abs(across) > 1) continue;
            while (next < MOST && grains[next].state) next += 1;
            if (next === MOST) return;
            Object.assign(grains[next], {
                state: FALLING,
                x: (across + 1) / 2 * innerWidth,
                y: (1 - up - line) / 2 * innerHeight,
                vx: (Math.random() - 0.5) * 0.3,
                vy: 0,
                age: 0,
                life: 500 + Math.random() * 1300,
                seed: Math.random()
            });
            count -= 1;
        }
    }

    const cellAt = (x, y) => (x < 0 || x >= columns || y >= rows || y < 0 ? EMPTY : grid[y * columns + x]);

    // Which way a grain at this cell would slide: -2 to 2 cells across, or 0 to stay.
    // Loose grains also roll down gentler slopes, which rounds the heaps off.
    function slide(x, y, side, loose) {
        for (const way of [side, -side]) {
            if (cellAt(x + way, y) !== EMPTY) continue;
            if (cellAt(x + way, y + 1) === EMPTY) return way;
            if (loose && cellAt(x + way * 2, y) === EMPTY && cellAt(x + way * 2, y + 1) === EMPTY) return way * 2;
        }
        return 0;
    }

    function fall(grain) {
        grain.vy = Math.min(grain.vy + GRAVITY, 6.5);
        grain.vx *= 0.985;
        const steps = Math.ceil(Math.max(Math.abs(grain.vx), Math.abs(grain.vy)) / CELL) || 1;
        for (let i = 0; i < steps; i += 1) {
            const x = Math.floor(grain.x / CELL), y = Math.floor(grain.y / CELL);
            const toX = grain.x + grain.vx / steps, toY = grain.y + grain.vy / steps;
            const cx = Math.floor(toX / CELL), cy = Math.floor(toY / CELL);
            if (cy >= rows - 1 || cx < 0 || cx >= columns) { grain.state = 0; return; }
            if ((cx === x && cy === y) || cellAt(cx, cy) === EMPTY) {
                grain.x = toX;
                grain.y = toY;
                continue;
            }
            if (cx !== x && cellAt(x, cy) === EMPTY) { // a wall beside it
                grain.vx *= -0.3;
                continue;
            }
            if (cy < y) { grain.vy = 0; return; }
            const way = slide(x, y, grain.vx < 0 || (grain.vx === 0 && grain.seed < 0.5) ? -1 : 1, grain.seed % 0.1 < 0.045);
            if (way) {
                grain.x = (x + way + 0.5) * CELL;
                grain.y = (y + 1.2) * CELL;
                grain.vx = Math.sign(way) * (0.25 + Math.random() * 0.9);
                grain.vy *= 0.5;
                return;
            }
            let rest = y;
            while (rest > y - 6 && cellAt(x, rest) !== EMPTY) rest -= 1;
            if (cellAt(x, rest) !== EMPTY || rest < 0) { grain.state = 0; return; }
            grid[rest * columns + x] = SAND;
            Object.assign(grain, { state: RESTING, x: (x + 0.5) * CELL, y: (rest + 0.5) * CELL, vx: 0, vy: 0 });
            return;
        }
    }

    function lift(grain) {
        grid[Math.floor(grain.y / CELL) * columns + Math.floor(grain.x / CELL)] = EMPTY;
        grain.state = FALLING;
    }

    function moveGrains() {
        for (const grain of grains) {
            if (!grain.state) continue;
            if (brush.force) {
                const dx = grain.x - brush.x, dy = grain.y - brush.y;
                const near = 1 - Math.hypot(dx, dy) / 74;
                if (near > 0) {
                    if (grain.state === RESTING) lift(grain);
                    grain.vx += (brush.dx * 0.16 + dx * 0.05 * brush.force) * near + (Math.random() - 0.5) * brush.force;
                    grain.vy += (brush.dy * 0.1 - (1.2 + Math.random() * 2.4) * brush.force) * near;
                }
            }
            if (grain.state === RESTING) {
                grain.age += 1;
                const x = Math.floor(grain.x / CELL), y = Math.floor(grain.y / CELL);
                if (grain.age > grain.life) {
                    lift(grain);
                    grain.state = 0;
                } else if (cellAt(x, y + 1) === EMPTY || slide(x, y, grain.seed < 0.5 ? -1 : 1, false)) {
                    lift(grain);
                    grain.vy = 0.4;
                }
            }
            if (grain.state === FALLING) fall(grain);
        }
        brush.force = brush.dx = brush.dy = 0;
    }

    // --- Drawing -------------------------------------------------------------

    function drawGrains() {
        let count = 0;
        for (const grain of grains) {
            if (!grain.state) continue;
            const fade = Math.min(1, (grain.life - grain.age) / 60);
            drawn[count * 4] = grain.x + (grain.seed - 0.5) * CELL * 1.2;
            drawn[count * 4 + 1] = grain.y + ((grain.seed * 7.3) % 1 - 0.5) * CELL * 1.2;
            drawn[count * 4 + 2] = (1.3 + ((grain.seed * 13.7) % 1) * 3) * fade;
            drawn[count * 4 + 3] = grain.seed;
            count += 1;
        }
        gl.useProgram(grainProgram);
        gl.bindBuffer(gl.ARRAY_BUFFER, grainBuffer);
        gl.bufferData(gl.ARRAY_BUFFER, drawn.subarray(0, count * 4), gl.DYNAMIC_DRAW);
        gl.enableVertexAttribArray(grainAttribute);
        gl.vertexAttribPointer(grainAttribute, 4, gl.FLOAT, false, 16, 0);
        gl.uniform1f(grainUniform.uFade, 1);
        gl.drawArrays(gl.POINTS, 0, count);
    }

    function pose() {
        const a = Math.cos(spin.x), b = Math.sin(spin.x);
        const c = Math.cos(spin.y), d = Math.sin(spin.y);
        const e = Math.cos(spin.z), f = Math.sin(spin.z);
        rotation = [
            c * e, a * f + b * e * d, b * f - a * e * d,
            -c * f, a * e - b * f * d, b * e + a * f * d,
            d, -b * c, a * c
        ];
        offset = [REST.x + look.x * 0.46 + pull.x, REST.y + look.y * 0.24 + pull.y, REST.z - CAMERA_Z];
    }

    function render() {
        gl.clear(gl.COLOR_BUFFER_BIT);
        gl.useProgram(program);
        gl.bindBuffer(gl.ARRAY_BUFFER, dotBuffer);
        dotAttributes.forEach(([location, size, start]) => {
            gl.enableVertexAttribArray(location);
            gl.vertexAttribPointer(location, size, gl.FLOAT, false, FLOATS * 4, start);
        });
        gl.uniformMatrix3fv(uniform.uRotation, false, rotation);
        gl.uniform3fv(uniform.uOffset, offset);
        gl.uniform2f(uniform.uPointer, look.x, look.y);
        gl.uniform1f(uniform.uTime, time);
        gl.uniform1f(uniform.uIntro, intro);
        gl.uniform1f(uniform.uFade, intro);
        gl.drawArrays(gl.POINTS, 0, dots.length / FLOATS);
        drawGrains();
    }

    function drawStill() {
        Object.assign(spin, { x: -0.08, y: 0.36, z: -0.08 });
        intro = 1;
        pose();
        for (let i = 0; i < 700; i += 1) {
            shed(SHED);
            moveGrains();
        }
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
        pose();
        if (intro > 0.7) {
            for (owed = Math.min(owed + ticks, 4); owed >= 1; owed -= 1) {
                shed(SHED);
                moveGrains();
            }
        }
        render();
    }

    function resize() {
        const phone = isPhone();
        const ratio = Math.min(devicePixelRatio || 1, phone ? 2 : 1.75);
        canvas.width = Math.floor(innerWidth * ratio);
        canvas.height = Math.floor(innerHeight * ratio);
        gl.viewport(0, 0, canvas.width, canvas.height);
        layLetters();
        const pixel = phone ? 1.25 : Math.max(1, ratio * 0.8);
        gl.useProgram(program);
        gl.uniform2f(uniform.uLens, innerHeight / (innerWidth * LENS), 1 / LENS);
        gl.uniform1f(uniform.uPixel, pixel);
        gl.uniform1f(uniform.uEdge, 1 - (edge / innerHeight) * 2);
        gl.uniform1f(uniform.uCrumble, (crumble / innerHeight) * 2);
        gl.useProgram(grainProgram);
        gl.uniform2f(grainUniform.uView, innerWidth, innerHeight);
        gl.uniform1f(grainUniform.uPixel, pixel);
        if (reducedMotion.matches) {
            // Settling the grains takes a moment, so wait until the window stops changing size.
            clearTimeout(settle);
            settle = setTimeout(drawStill, 120);
        }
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
        brush.dx += event.clientX - (brush.x || event.clientX);
        brush.dy += event.clientY - (brush.y || event.clientY);
        brush.x = event.clientX;
        brush.y = event.clientY;
        brush.force = Math.min(1, Math.hypot(brush.dx, brush.dy) / 24);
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

    canvas.addEventListener('pointerdown', (event) => {
        Object.assign(brush, { x: event.clientX, y: event.clientY, dx: 0, dy: 0, force: 1.6 });
        if (!overSculpture(event)) return;
        drag = { id: event.pointerId, x: event.clientX, y: event.clientY, fromX: pull.toX, fromY: pull.toY };
        document.body.classList.add('is-dragging');
        canvas.setPointerCapture(event.pointerId);
    });
    canvas.addEventListener('pointerup', endDrag);
    canvas.addEventListener('pointercancel', endDrag);

    addEventListener('resize', resize, { passive: true });
    document.addEventListener('visibilitychange', updateMotion);
    reducedMotion.addEventListener('change', updateMotion);

    resize();
    updateMotion();
})();
