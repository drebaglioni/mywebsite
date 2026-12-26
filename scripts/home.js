// Home: one cloud of dots. It starts as the sculpture, which crumbles onto the name. Scrolling takes it
// apart and rebuilds it as something from each room, standing on that room's name.
(() => {
    const root = document.documentElement;
    const canvas = document.getElementById('sculpture');
    const stage = document.querySelector('.stage');
    const name = document.querySelector('.name');
    const nav = document.querySelector('.rooms');
    const themeColor = document.querySelector('meta[name="theme-color"]');
    const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
    const isPhone = () => innerWidth <= 760;

    const LENS = Math.tan(Math.PI / 8); // half of a 45 degree view
    const CAMERA_Z = 22.5;
    const REST = { x: 0, y: 0.4, z: -0.62 };
    const FLOATS = 8; // per dot: position, normal, two random seeds
    const TRAIL = 18; // how many recent pointer positions smear the dots

    // One entry per stop. "at" is where the shape stands along the name on a wide screen, 0 to 1.
    // Pictures are dot maps: red is the size of a dot, green makes it flicker, alpha is where dots go.
    const ROOMS = [
        { ground: '#f2f0e6', ink: '#0047ff', dark: false },
        { picture: 'about', at: 0.5, ground: '#0047ff', ink: '#f2f0e6', dark: true },
        { picture: 'projects', at: 0.7, ground: '#fffdf5', ink: '#0b0b10', dark: false },
        { picture: 'library', at: 0.32, ground: '#ff1f8e', ink: '#0b0b0c', dark: false },
        { picture: 'cinema', at: 0.64, ground: '#090908', ink: '#f2f0e6', dark: true },
        { picture: 'studio', at: 0.5, ground: '#ff4f00', ink: '#0b0b0c', dark: false }
    ];
    const rgb = (hex) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16));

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

    const CAP = 1350 / EM; // height of a capital letter

    const vertexShader = `
        uniform mat3 uRotation;
        uniform vec3 uOffset;
        uniform vec2 uLens;
        uniform vec2 uView;    // the canvas, in pixels
        uniform float uStage;  // height the page is laid out in, in pixels
        uniform vec2 uPointer;
        uniform float uTime;
        uniform float uIntro;
        uniform float uPixel;
        uniform float uRatio;
        uniform float uEdge;
        uniform float uCrumble;
        uniform float uTurn;      // 0 = the shape being left, 1 = the next one
        uniform float uSculpture; // 1 while the shape being left is the sculpture
        uniform float uSpread;    // size of the cloud in between, in pixels
        uniform vec3 uInkFrom;
        uniform vec3 uInkTo;
        uniform vec4 uTrail[${TRAIL}]; // x, y, strength, radius squared
        attribute vec3 aPosition;
        attribute vec3 aNormal;
        attribute vec2 aSeed;
        attribute vec4 aFrom; // x, y, size, kind: 0 plain, 1 flickers, 2 drifts off, 3 spare
        attribute vec4 aTo;
        varying vec3 vColor;
        varying float vAlpha;
        varying float vCrisp;
        varying float vSize;

        // A dot at rest in one of the pictures.
        vec3 rest(vec4 dot) {
            vec3 at = dot.xyz;
            if (dot.w < 0.5) {
                at.z *= 1.0 + 0.1 * sin(uTime * 1.3 + at.x * 0.017 - at.y * 0.023);
            } else if (dot.w < 1.5) {
                float tick = floor(mod(uTime, 60.0) * 13.0);
                float snow = fract(sin(at.x * 12.9898 + at.y * 78.233 + tick * 3.17) * 43758.5453);
                float bar = smoothstep(0.0, 26.0, abs(mod(at.y + uTime * 46.0, 230.0) - 26.0));
                at.z *= (0.12 + 0.95 * snow) * (0.55 + 0.45 * bar);
            } else if (dot.w < 2.5) {
                float life = fract(uTime * (0.03 + aSeed.x * 0.06) + aSeed.y * 9.0);
                at.xy += vec2(at.z * (0.15 + aSeed.x), aSeed.y * 0.9 - 0.8) * life * (0.07 + aSeed.y * 0.2) * uSpread;
                at.z = 2.0 * sin(life * 3.1416);
            } else {
                at.z = 0.0;
            }
            return at;
        }

        void main() {
            vec3 from;
            float depth = 5.0;
            vec3 sculptureInk = uInkFrom;
            if (uSculpture > 0.5) {
                float pulse = sin(uTime * 0.58 + aSeed.x * 6.2831 + aPosition.y * 0.08);
                float shimmer = cos(uTime * 0.81 + aSeed.x * 4.9 + aPosition.x * 0.05);
                // Dots drift in from a loose cloud and settle into the form.
                float gather = pow(1.0 - uIntro, 3.0) * (3.0 + aSeed.x * 9.0);
                vec3 at = aPosition + aNormal * (pulse * 0.07 + shimmer * 0.03 + gather);
                at.x += uPointer.x * (0.14 + aSeed.x * 0.12);
                at.y += uPointer.y * (0.11 + (1.0 - aSeed.x) * 0.10);
                vec3 view = uRotation * at + uOffset;
                depth = 36.0 / -view.z;
                float size = (0.68 + aSeed.y * 2.2 + sin(uTime * 1.08 + aSeed.x * 8.0) * 0.18) * depth;
                vec2 clip = view.xy * uLens / -view.z;
                // The underside thins out towards the name. Falling grains take over from these dots.
                float height = clip.y - uEdge;
                size = clamp(size, 0.65, 4.2) * uPixel / uRatio;
                if (height < uCrumble * (0.16 + 0.84 * pow(aSeed.x, 1.3))) size = 0.0;
                from = vec3((clip.x + 1.0) * 0.5 * uView.x, (1.0 - clip.y) * 0.5 * uStage, size);
                float blend = clamp(aSeed.x * 0.64 + clamp(depth / 7.0, 0.0, 1.0) * 0.58, 0.0, 1.0);
                sculptureInk = mix(vec3(0.0, 0.09, 0.42), vec3(0.0, 0.24, 0.86), blend);
            } else {
                from = rest(aFrom);
            }

            vec3 at = from;
            float k = 0.0;
            vec2 drift = vec2(sin(from.y * 0.012 + uTime * 0.55 + aSeed.x * 6.0), cos(from.x * 0.010 - uTime * 0.45 + aSeed.y * 6.0));
            if (uTurn > 0.0) {
                vec3 to = rest(aTo);
                // It comes apart in patches rather than all at once.
                float patch = 0.5 + 0.27 * sin(from.x * 0.0125 + from.y * 0.006 + 1.7) + 0.23 * sin(from.y * 0.016 - from.x * 0.009);
                float late = clamp(patch * 0.62 + aSeed.x * 0.38, 0.0, 1.0);
                k = clamp(uTurn * 1.75 - late * 0.75, 0.0, 1.0);
                float loose = sin(k * 3.1416);
                loose *= 0.35 + 0.65 * loose;
                float dust = 1.3 + aSeed.y * aSeed.y * 3.4;
                // Dots with no place in either picture only thicken the cloud a little.
                if (aFrom.w > 2.5 && aTo.w > 2.5 && aSeed.x > 0.45) dust = 0.0;
                at.xy = mix(from.xy, to.xy, smoothstep(0.0, 1.0, k));
                at.xy += loose * uSpread * (drift * 0.4 + (vec2(aSeed.x, aSeed.y) - 0.5) * vec2(0.8, 0.7) - vec2(0.0, 0.14));
                at.z = mix(mix(from.z, dust, smoothstep(0.0, 0.22, k)), to.z, smoothstep(0.74, 1.0, k));
            }
            if (uSculpture < 0.5) at.xy += (vec2(aSeed.y, aSeed.x) - 0.5) * pow(1.0 - uIntro, 3.0) * uSpread * 2.0;

            float smear = 0.0;
            for (int i = 0; i < ${TRAIL}; i += 1) {
                vec2 gap = at.xy - uTrail[i].xy;
                smear += uTrail[i].z * exp(-(gap.x * gap.x + gap.y * gap.y) / uTrail[i].w);
            }
            smear = min(smear, 1.0) * (1.0 - 0.55 * uSculpture * (1.0 - k));
            vec2 scatter = vec2(fract(aSeed.x * 17.31 + aSeed.y), fract(aSeed.y * 23.7 + aSeed.x)) - 0.5;
            at.xy += smear * (scatter * vec2(74.0, 62.0) + drift * 9.0 + vec2(0.0, 7.0));

            vCrisp = 1.0 - uSculpture * (1.0 - smoothstep(0.55, 1.0, k));
            vColor = mix(sculptureInk, uInkTo, smoothstep(0.42, 0.52, k));
            vAlpha = mix(0.72 + clamp(depth / 7.0, 0.0, 1.0) * 0.28, 1.0, vCrisp) * uIntro;
            vSize = at.z * uRatio;
            gl_PointSize = mix(vSize, vSize + 1.0, vCrisp);
            gl_Position = vec4(at.x / uView.x * 2.0 - 1.0, 1.0 - at.y / uView.y * 2.0, 0.0, 1.0);
            if (vSize < 0.3) gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
        }
    `;

    const fragmentShader = `
        precision mediump float;
        varying vec3 vColor;
        varying float vAlpha;
        varying float vCrisp;
        varying float vSize;

        void main() {
            float dist = length(gl_PointCoord - 0.5);
            float soft = 1.0 - smoothstep(0.12, 0.5, dist);
            float crisp = clamp(vSize * 0.5 - dist * (vSize + 1.0) + 0.5, 0.0, 1.0);
            float alpha = mix(soft, crisp, vCrisp) * vAlpha;
            gl_FragColor = vec4(vColor * alpha, alpha);
        }
    `;

    const grainShader = `
        uniform vec2 uView;
        uniform float uPixel;
        attribute vec4 aGrain; // x and y in pixels, size, seed
        varying float vSeed;

        void main() {
            gl_Position = vec4(aGrain.x / uView.x * 2.0 - 1.0, 1.0 - aGrain.y / uView.y * 2.0, 0.0, 1.0);
            gl_PointSize = aGrain.z * uPixel;
            vSeed = aGrain.w;
        }
    `;

    const grainFragment = `
        precision mediump float;
        uniform float uFade;
        varying float vSeed;

        void main() {
            float dist = length(gl_PointCoord - 0.5);
            if (dist > 0.5) discard;
            float blend = clamp(vSeed * 0.64 + 0.14, 0.0, 1.0);
            vec3 color = mix(vec3(0.0, 0.09, 0.42), vec3(0.0, 0.24, 0.86), blend);
            float alpha = (1.0 - smoothstep(0.12, 0.5, dist)) * 0.79 * uFade;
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
        const dots = new Float32Array((found.length / 7) * FLOATS); // runs left to right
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
    if (!gl) return; // No 3D support: the name stands on its own, and the page does not scroll.

    function link(vertexSource, fragmentSource) {
        const program = gl.createProgram();
        [[gl.VERTEX_SHADER, vertexSource], [gl.FRAGMENT_SHADER, fragmentSource]].forEach(([type, source]) => {
            const shader = gl.createShader(type);
            gl.shaderSource(shader, source);
            gl.compileShader(shader);
            gl.attachShader(program, shader);
        });
        gl.linkProgram(program);
        return gl.getProgramParameter(program, gl.LINK_STATUS) ? program : null;
    }
    const program = link(vertexShader, fragmentShader);
    const grainProgram = link(grainShader, grainFragment);
    if (!program || !grainProgram) return;

    const dots = buildDots(isPhone() ? 34000 : 85000);
    const COUNT = dots.length / FLOATS;
    const dotBuffer = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, dotBuffer);
    gl.bufferData(gl.ARRAY_BUFFER, dots, gl.STATIC_DRAW);
    const dotAttributes = [['aPosition', 3, 0], ['aNormal', 3, 12], ['aSeed', 2, 24]]
        .map(([key, size, offset]) => [gl.getAttribLocation(program, key), size, offset]);
    const fromAttribute = gl.getAttribLocation(program, 'aFrom');
    const toAttribute = gl.getAttribLocation(program, 'aTo');
    const grainAttribute = gl.getAttribLocation(grainProgram, 'aGrain');
    const grainBuffer = gl.createBuffer();
    gl.enable(gl.BLEND);
    gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);

    const locate = (owner, names) => Object.fromEntries(names.map((key) => [key, gl.getUniformLocation(owner, key)]));
    const uniform = locate(program, ['uRotation', 'uOffset', 'uLens', 'uView', 'uStage', 'uPointer', 'uTime', 'uIntro', 'uPixel', 'uRatio',
        'uEdge', 'uCrumble', 'uTurn', 'uSculpture', 'uSpread', 'uInkFrom', 'uInkTo', 'uTrail']);
    const grainUniform = locate(grainProgram, ['uView', 'uPixel', 'uFade']);

    const spin = { x: 0.1, y: 0.33, z: -0.08 };
    const pointer = { x: 0, y: 0 };
    const look = { x: 0, y: 0 };
    const pull = { x: 0, y: 0, toX: 0, toY: 0 };
    let width = 0;  // the page is laid out in the smallest height a phone's browser bar leaves,
    let height = 0; // so nothing jumps when that bar slides away
    let ratio = 1;
    let drag = null;
    let frame = 0;
    let last = 0;
    let time = 0;
    let intro = 0; // 0 to 1 over the first 1.8 seconds
    let settle = 0;
    let owed = 0; // grain steps still to run, 60 a second

    const clamp = (value, limit) => Math.max(-limit, Math.min(limit, value));
    const between = (value, a, b) => Math.max(0, Math.min(1, (value - a) / (b - a)));
    const smooth = (value) => value * value * (3 - 2 * value);

    // --- Rooms ---------------------------------------------------------------

    let place = 0;  // which stop we are at: 1.5 is halfway between the second and the third
    let step = 1;   // pixels of scrolling from one stop to the next
    let shown = -1; // the stop the menu and the dots on the right are set for
    let feet = 0;   // bottom of the lettering, in pixels
    let ground = '';
    const lines = [...name.children];
    const words = [...nav.querySelectorAll('a')];
    words.forEach((word) => {
        const text = word.textContent.trim();
        word.setAttribute('aria-label', text);
        word.replaceChildren(...[...text].map((letter) => {
            const span = document.createElement('span');
            span.textContent = letter;
            span.setAttribute('aria-hidden', 'true');
            return span;
        }));
    });

    const journey = document.createElement('div');
    journey.className = 'journey';
    journey.setAttribute('aria-hidden', 'true');
    journey.append(...ROOMS.map(() => document.createElement('i')));
    document.body.append(journey);
    const markers = [...nav.querySelectorAll('button')];
    markers.forEach((marker, i) => marker.addEventListener('click', () => {
        scrollTo({ top: i * step, behavior: reducedMotion.matches ? 'auto' : 'smooth' });
    }));
    nav.hidden = false;
    root.classList.add('has-rooms');

    // Each room's name fills the width of the screen, so its shape has something solid to stand on.
    function fitWords() {
        words.forEach((word, i) => {
            const letters = [...word.children];
            letters.forEach((letter) => { letter.style.transform = ''; });
            word.style.fontSize = '100px';
            const wide = letters.at(-1).getBoundingClientRect().right - letters[0].getBoundingClientRect().left;
            const first = getComputedStyle(letters[0]);
            const inked = wide + parseFloat(first.marginLeft) - parseFloat(first.letterSpacing);
            const size = Math.min((100 * (width - 2 * parseFloat(getComputedStyle(name).left))) / inked, height * 0.3);
            word.style.fontSize = `${size}px`;
            word.style.top = `${feet - (0.4 + BASELINE) * size}px`; // a line is 0.8 high
            ROOMS[i + 1].top = feet - CAP * size;
            ROOMS[i + 1].wide = (wide * size) / 100;
        });
    }

    // Turn a picture into a regular grid of dots, sized for this screen.
    function buildPicture(room) {
        const { data, w, h } = room.pixels;
        const margin = parseFloat(getComputedStyle(name).left);
        const free = room.top - 70;
        const scale = Math.min(free / h, (width - margin * 2) / w);
        const pitch = Math.max(2, Math.round(Math.max(2.6, Math.min(7, (h * scale) / 168)) * ratio)) / ratio;
        const columns = Math.floor((w * scale) / pitch), rows = Math.floor((h * scale) / pitch);
        const span = columns * pitch;
        const share = width > height ? room.at : 0.5;
        const left = Math.round((margin + Math.max(0, room.wide - span) * share) * ratio) / ratio;
        const top = Math.round((room.top - rows * pitch) * ratio) / ratio;
        room.box = { left, top, right: left + span, bottom: height };

        const cells = [];
        const rim = []; // the outermost dots of each row, where dust comes off
        for (let row = 0; row < rows; row += 1) {
            const start = cells.length;
            for (let column = 0; column < columns; column += 1) {
                const x0 = Math.floor((column / columns) * w), x1 = Math.max(x0 + 1, Math.floor(((column + 1) / columns) * w));
                const y0 = Math.floor((row / rows) * h), y1 = Math.max(y0 + 1, Math.floor(((row + 1) / rows) * h));
                let tone = 0, flicker = 0, solid = 0;
                for (let y = y0; y < y1; y += 1) {
                    for (let x = x0; x < x1; x += 1) {
                        const i = (y * w + x) * 4;
                        if (data[i + 3] < 128) continue;
                        solid += 1;
                        tone += data[i];
                        flicker += data[i + 1];
                    }
                }
                const area = (x1 - x0) * (y1 - y0) * 255;
                if (solid / ((x1 - x0) * (y1 - y0)) < 0.4 || tone / area < 0.05) continue;
                cells.push([left + (column + 0.5) * pitch, top + (row + 0.5) * pitch, pitch * 1.24 * (tone / area), flicker / area > 0.5 ? 1 : 0]);
            }
            if (cells.length > start) rim.push([start, -1], [cells.length - 1, 1]);
        }

        // The sculpture's dots run left to right. Keep the same rough order here, so dots drift across
        // to their new place instead of all crossing in the middle. Spare dots double up on a cell.
        const picked = new Uint32Array(COUNT).map((_, i) => (i < cells.length ? i : Math.floor(Math.random() * cells.length)));
        const order = new Float64Array(COUNT).map((_, i) => {
            const across = (cells[picked[i]][0] - left) / span + (Math.random() - 0.5) * 0.7 + 1;
            return Math.floor(across * 1e6) * COUNT + i;
        }).sort();
        const out = new Float32Array(COUNT * 4);
        order.forEach((code, n) => {
            const i = code % COUNT;
            let cell = cells[picked[i]];
            let kind = i < cells.length ? cell[3] : 3;
            let size = kind === 3 ? 0 : cell[2];
            if (kind === 3 && i - cells.length < COUNT * 0.003) {
                kind = 2;
                const [edgeCell, side] = rim[Math.floor(Math.random() * rim.length)];
                cell = cells[edgeCell];
                size = side; // dust has no size of its own, so this says which way it blows
            }
            out[n * 4] = cell[0];
            out[n * 4 + 1] = cell[1];
            out[n * 4 + 2] = size;
            out[n * 4 + 3] = kind;
        });
        room.buffer ||= gl.createBuffer();
        gl.bindBuffer(gl.ARRAY_BUFFER, room.buffer);
        gl.bufferData(gl.ARRAY_BUFFER, out, gl.STATIC_DRAW);
        room.built = true;
    }

    // Until a picture has arrived its dots stay a cloud.
    const spare = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, spare);
    gl.bufferData(gl.ARRAY_BUFFER, new Float32Array(COUNT * 4).map((_, i) => [width / 2, height / 2, 0, 3][i % 4]), gl.STATIC_DRAW);

    async function fetchPicture(room) {
        const image = new Image();
        image.src = `assets/images/home/${room.picture}.webp`;
        await image.decode();
        const pad = document.createElement('canvas');
        pad.width = image.naturalWidth;
        pad.height = image.naturalHeight;
        const pen = pad.getContext('2d', { willReadFrequently: true });
        pen.drawImage(image, 0, 0);
        room.pixels = { data: pen.getImageData(0, 0, pad.width, pad.height).data, w: pad.width, h: pad.height };
        if (reducedMotion.matches) drawStill();
    }

    // Building a picture takes a few milliseconds, so do one at a time, nearest first.
    function buildNext() {
        const waiting = ROOMS.map((room, i) => [Math.abs(i - place), room])
            .filter(([, room]) => room.pixels && !room.built)
            .sort((a, b) => a[0] - b[0]);
        // The first few seconds are busy enough, so only the next stop is built then.
        if (waiting.length && (waiting[0][0] <= 1 || intro === 1)) buildPicture(waiting[0][1]);
    }

    // Letters drop out of the bottom of the page and the next ones come up.
    function moveWords() {
        const depth = canvas.clientHeight;
        const move = (parts, away, top) => parts.forEach((part, i) => {
            const late = (parts.length > 1 ? i / (parts.length - 1) : 0) * 0.45;
            const k = smooth(between(away, late * 0.5, 0.55 + late));
            part.style.transform = k ? `translateY(${(k * (depth - top + 30)).toFixed(1)}px)` : '';
        });
        move(lines, between(place, 0.16, 0.5), edge);
        words.forEach((word, i) => {
            const gap = Math.abs(place - i - 1);
            word.style.visibility = gap < 0.5 ? 'visible' : 'hidden';
            if (gap < 0.5) move([...word.children], between(gap, 0.16, 0.5), ROOMS[i + 1].top);
        });
    }

    // Nothing is left half made: once scrolling stops between two stops, it carries on to the next one.
    let scrolled = scrollY;
    let heading = 1;
    let touching = false;
    let idle = 0;

    function carryOn() {
        const at = scrollY / step;
        if (touching || reducedMotion.matches || Math.abs(at - Math.round(at)) < 0.12) return;
        scrollTo({ top: (heading > 0 ? Math.ceil(at) : Math.floor(at)) * step, behavior: 'smooth' });
    }

    function onScroll() {
        if (scrollY !== scrolled) heading = scrollY - scrolled;
        scrolled = scrollY;
        clearTimeout(idle);
        idle = setTimeout(carryOn, 180);
        if (reducedMotion.matches && place !== Math.round(scrollY / step)) drawStill();
    }

    // How far the dots are from the shape at stop "from" to the next. They rest for a while around each stop.
    const turnAt = (from) => between(place - from, 0.14, 0.86);

    function paintRoom() {
        const from = Math.min(ROOMS.length - 2, Math.floor(place));
        const k = smooth(between(turnAt(from), 0.45, 0.55));
        const a = rgb(ROOMS[from].ground), b = rgb(ROOMS[from + 1].ground);
        const next = `rgb(${a.map((v, i) => Math.round(v + (b[i] - v) * k)).join(' ')})`;
        if (next !== ground) {
            ground = next;
            root.style.setProperty('--room', next);
        }
        const now = Math.round(place);
        if (now === shown) return;
        shown = now;
        root.style.setProperty('--header-ink', ROOMS[now].dark ? '#f2f0e6' : '#0b0b0c');
        themeColor.content = ROOMS[now].ground;
        markers.forEach((marker, i) => marker.toggleAttribute('aria-current', i === now));
    }

    // Shapes are doors too.
    function doorAt(event) {
        const now = Math.round(place);
        const box = ROOMS[now].box;
        if (!box || Math.abs(place - now) > 0.2) return null;
        const inside = event.clientX > box.left && event.clientX < box.right && event.clientY > box.top && event.clientY < box.bottom;
        return inside ? words[now - 1] : null;
    }

    // --- Smear ---------------------------------------------------------------

    const trail = Array.from({ length: TRAIL }, () => ({ x: 0, y: 0, age: 9 }));
    const trailData = new Float32Array(TRAIL * 4).fill(1);
    let trailAt = 0;
    let trailLast = null;

    function smearTo(x, y) {
        const from = trailLast || { x, y };
        const far = Math.hypot(x - from.x, y - from.y);
        if (trailLast && far < 14) return;
        const pieces = Math.min(6, Math.ceil(far / 34)) || 1;
        for (let i = 1; i <= pieces; i += 1) {
            trail[trailAt] = { x: from.x + ((x - from.x) * i) / pieces, y: from.y + ((y - from.y) * i) / pieces, age: 0 };
            trailAt = (trailAt + 1) % TRAIL;
        }
        trailLast = { x, y };
    }

    function ageTrail(seconds) {
        const radius = (isPhone() ? 34 : 46) ** 2;
        trail.forEach((mark, i) => {
            mark.age += seconds;
            const strength = mark.age < 0.12 ? mark.age / 0.12 : Math.exp(-(((mark.age - 0.12) / 1.25) ** 2));
            trailData.set([mark.x, mark.y, strength < 0.004 ? 0 : strength, radius], i * 4);
        });
    }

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
    let letters = null; // the same grid with only the name in it
    let standing = false;
    let columns = 0;
    let rows = 0;
    let edge = 0;    // top of the name, in pixels
    let crumble = 0; // height of the zone where the sculpture comes apart
    let rotation = [];
    let offset = [];

    function layLetters() {
        columns = Math.ceil(width / CELL);
        rows = Math.ceil(height / CELL) + 4;
        letters = new Uint8Array(columns * rows);
        grains.forEach((grain) => { grain.state = 0; });
        lines.forEach((line) => { line.style.transform = ''; });

        const plan = document.createElement('canvas');
        plan.width = columns;
        plan.height = rows;
        const pen = plan.getContext('2d', { willReadFrequently: true });
        const outlines = OUTLINES[isPhone() ? 'phone' : width <= height ? 'upright' : 'wide'];
        lines.forEach((line, i) => {
            const box = line.getBoundingClientRect();
            const size = parseFloat(getComputedStyle(line).fontSize);
            const scale = size / EM / CELL;
            feet = box.top + box.height / 2 + BASELINE * size;
            pen.setTransform(scale, 0, 0, scale, box.left / CELL, feet / CELL);
            pen.fill(new Path2D(outlines[i]));
        });
        const pixels = pen.getImageData(0, 0, columns, rows).data;
        let top = rows;
        for (let i = 0; i < letters.length; i += 1) {
            if (pixels[i * 4 + 3] < 110) continue;
            letters[i] = LETTER;
            top = Math.min(top, Math.floor(i / columns));
        }
        edge = top * CELL;
        crumble = Math.min(height * 0.28, 260);
        grid = letters.slice();
        standing = true;
    }

    // When the name leaves, whatever was resting on it falls.
    function standName(stand) {
        if (stand === standing) return;
        standing = stand;
        for (let i = 0; i < grid.length; i += 1) {
            if (letters[i]) grid[i] = stand ? LETTER : EMPTY;
        }
        if (stand) grains.forEach((grain) => {
            if (grain.state && letters[Math.floor(grain.y / CELL) * columns + Math.floor(grain.x / CELL)]) grain.state = 0;
        });
    }

    // Pick dots at random. Any that the crumbling edge has just hidden starts to fall from where it was.
    function shed(count) {
        let next = 0;
        const zone = (crumble / height) * 2;
        const line = 1 - (edge / height) * 2;
        for (let tries = count * 14; tries > 0 && count > 0; tries -= 1) {
            const i = Math.floor(Math.random() * (dots.length / FLOATS)) * FLOATS;
            const x = dots[i], y = dots[i + 1], z = dots[i + 2];
            const depth = -(rotation[2] * x + rotation[5] * y + rotation[8] * z + offset[2]) * LENS;
            const up = (rotation[1] * x + rotation[4] * y + rotation[7] * z + offset[1]) / depth - line;
            if (up < zone * 0.1 || up > zone * (0.16 + 0.84 * dots[i + 6] ** 1.3)) continue;
            const across = (rotation[0] * x + rotation[3] * y + rotation[6] * z + offset[0]) / depth * height / width;
            if (Math.abs(across) > 1) continue;
            while (next < MOST && grains[next].state) next += 1;
            if (next === MOST) return;
            Object.assign(grains[next], {
                state: FALLING,
                x: (across + 1) / 2 * width,
                y: (1 - up - line) / 2 * height,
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

    function drawGrains(fade) {
        let count = 0;
        for (const grain of grains) {
            if (!grain.state) continue;
            const left = Math.min(1, (grain.life - grain.age) / 60);
            drawn[count * 4] = grain.x + (grain.seed - 0.5) * CELL * 1.2;
            drawn[count * 4 + 1] = grain.y + ((grain.seed * 7.3) % 1 - 0.5) * CELL * 1.2;
            drawn[count * 4 + 2] = (1.3 + ((grain.seed * 13.7) % 1) * 3) * left;
            drawn[count * 4 + 3] = grain.seed;
            count += 1;
        }
        if (!count) return;
        gl.useProgram(grainProgram);
        gl.bindBuffer(gl.ARRAY_BUFFER, grainBuffer);
        gl.bufferData(gl.ARRAY_BUFFER, drawn.subarray(0, count * 4), gl.DYNAMIC_DRAW);
        gl.enableVertexAttribArray(grainAttribute);
        gl.vertexAttribPointer(grainAttribute, 4, gl.FLOAT, false, 16, 0);
        gl.uniform1f(grainUniform.uFade, fade);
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
        const from = Math.min(ROOMS.length - 2, Math.floor(place));
        const turn = turnAt(from);
        gl.clear(gl.COLOR_BUFFER_BIT);
        gl.useProgram(program);
        gl.bindBuffer(gl.ARRAY_BUFFER, dotBuffer);
        dotAttributes.forEach(([location, size, start]) => {
            gl.enableVertexAttribArray(location);
            gl.vertexAttribPointer(location, size, gl.FLOAT, false, FLOATS * 4, start);
        });
        [[fromAttribute, ROOMS[from]], [toAttribute, ROOMS[from + 1]]].forEach(([location, room]) => {
            gl.bindBuffer(gl.ARRAY_BUFFER, room.built ? room.buffer : spare);
            gl.enableVertexAttribArray(location);
            gl.vertexAttribPointer(location, 4, gl.FLOAT, false, 16, 0);
        });
        gl.uniformMatrix3fv(uniform.uRotation, false, rotation);
        gl.uniform3fv(uniform.uOffset, offset);
        gl.uniform2f(uniform.uPointer, look.x, look.y);
        gl.uniform1f(uniform.uTime, time);
        gl.uniform1f(uniform.uIntro, intro);
        gl.uniform1f(uniform.uTurn, turn);
        gl.uniform1f(uniform.uSculpture, from === 0 ? 1 : 0);
        gl.uniform3fv(uniform.uInkFrom, rgb(ROOMS[from].ink).map((v) => v / 255));
        gl.uniform3fv(uniform.uInkTo, rgb(ROOMS[from + 1].ink).map((v) => v / 255));
        gl.uniform4fv(uniform.uTrail, trailData);
        gl.drawArrays(gl.POINTS, 0, COUNT);
        dotAttributes.concat([[fromAttribute], [toAttribute]]).forEach(([location]) => gl.disableVertexAttribArray(location));
        if (from === 0) drawGrains(1 - between(turn, 0.2, 0.42));
    }

    // Without motion: each stop is a still picture.
    function drawStill() {
        Object.assign(spin, { x: -0.08, y: 0.36, z: -0.08 });
        intro = 1;
        place = Math.round(scrollY / step);
        ROOMS.forEach((room) => { if (room.pixels && !room.built) buildPicture(room); });
        pose();
        if (place === 0 && !grains.some((grain) => grain.state)) {
            for (let i = 0; i < 700; i += 1) {
                shed(SHED);
                moveGrains();
            }
        }
        moveWords();
        paintRoom();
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

        // Follow the scrolling, but never so fast that the dots skip the journey.
        const goal = Math.max(0, Math.min(ROOMS.length - 1, scrollY / step));
        const most = Math.max(0.95, Math.abs(goal - place) * 1.7) * (elapsed / 1000);
        place = intro < 0.06 ? goal : place + clamp((goal - place) * ease(0.11), most);
        if (Math.abs(goal - place) < 0.0004) place = goal;
        intro = Math.min(1, intro + elapsed / 1800);
        buildNext();
        ageTrail(elapsed / 1000);

        look.x += (pointer.x - look.x) * ease(0.03);
        look.y += (pointer.y - look.y) * ease(0.03);
        pull.x += (pull.toX - pull.x) * ease(drag ? 0.36 : 0.12);
        pull.y += (pull.toY - pull.y) * ease(drag ? 0.36 : 0.12);
        spin.x += (-0.08 + look.y * 0.34 - spin.x) * ease(0.048);
        spin.y += (0.36 + look.x * 0.52 - spin.y) * ease(0.048);
        spin.z += 0.0009 * ticks;
        pose();
        standName(place < 0.18);
        if (place >= 1) {
            grains.forEach((grain) => { if (grain.state === RESTING) lift(grain); grain.state = 0; });
        } else if (intro > 0.7) {
            for (owed = Math.min(owed + ticks, 4); owed >= 1; owed -= 1) {
                if (standing) shed(SHED);
                moveGrains();
            }
        }
        moveWords();
        paintRoom();
        render();
    }

    function resize() {
        // Phones resize the window whenever the browser bar slides, so only act on a real change.
        if (width === stage.clientWidth && height === stage.clientHeight && ratio === Math.min(devicePixelRatio || 1, 3)) return;
        const phone = isPhone();
        width = stage.clientWidth;
        height = stage.clientHeight;
        ratio = Math.min(devicePixelRatio || 1, 3);
        const before = step;
        step = journey.firstElementChild.offsetHeight;
        if (before > 1 && before !== step) { // stay at the same stop when the window changes shape
            place = Math.round(place);
            scrollTo({ top: place * step, behavior: 'instant' });
        }
        canvas.width = Math.round(width * ratio);
        canvas.height = Math.round(canvas.clientHeight * ratio);
        gl.viewport(0, 0, canvas.width, canvas.height);
        layLetters();
        fitWords();
        ROOMS.forEach((room) => { room.built = false; });
        const pixel = phone ? 0.625 * ratio : Math.max(1, ratio * 0.8);
        gl.useProgram(program);
        gl.uniform2f(uniform.uLens, height / (width * LENS), 1 / LENS);
        gl.uniform2f(uniform.uView, width, canvas.clientHeight);
        gl.uniform1f(uniform.uStage, height);
        gl.uniform1f(uniform.uSpread, Math.min(width * 0.62, height * 0.5));
        gl.uniform1f(uniform.uPixel, pixel);
        gl.uniform1f(uniform.uRatio, ratio);
        gl.uniform1f(uniform.uEdge, 1 - (edge / height) * 2);
        gl.uniform1f(uniform.uCrumble, (crumble / height) * 2);
        gl.useProgram(grainProgram);
        gl.uniform2f(grainUniform.uView, width, canvas.clientHeight);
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
        if (place > 0.2) return false;
        const dx = (event.clientX / width - 0.5) / 0.4;
        const dy = (event.clientY / height - 0.5) / 0.46;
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
        pointer.x = (event.clientX / width - 0.5) * 2;
        pointer.y = (event.clientY / height - 0.5) * 2;
        if (event.pointerId === drag?.id) {
            const unit = (2 * LENS * CAMERA_Z) / height;
            pull.toX = clamp(drag.fromX + (event.clientX - drag.x) * unit, 5.8);
            pull.toY = clamp(drag.fromY + (drag.y - event.clientY) * unit, 3.8);
        } else {
            smearTo(event.clientX, event.clientY);
            document.body.classList.toggle('is-grabbable', overSculpture(event));
            canvas.classList.toggle('is-door', Boolean(doorAt(event)));
        }
    }, { passive: true });

    canvas.addEventListener('pointerdown', (event) => {
        Object.assign(brush, { x: event.clientX, y: event.clientY, dx: 0, dy: 0, force: 1.6 });
        trailLast = null;
        smearTo(event.clientX, event.clientY);
        if (!overSculpture(event)) return;
        drag = { id: event.pointerId, x: event.clientX, y: event.clientY, fromX: pull.toX, fromY: pull.toY };
        document.body.classList.add('is-dragging');
        canvas.setPointerCapture(event.pointerId);
    });
    canvas.addEventListener('pointerup', endDrag);
    canvas.addEventListener('pointercancel', endDrag);
    canvas.addEventListener('click', (event) => doorAt(event)?.click());

    addEventListener('resize', resize, { passive: true });
    addEventListener('scroll', onScroll, { passive: true });
    addEventListener('touchstart', () => { touching = true; }, { passive: true });
    ['touchend', 'touchcancel'].forEach((type) => addEventListener(type, (event) => {
        touching = event.touches.length > 0;
        onScroll();
    }, { passive: true }));
    document.addEventListener('visibilitychange', updateMotion);
    reducedMotion.addEventListener('change', updateMotion);

    resize();
    updateMotion();
    // The words are measured, so do it again once their typeface is in.
    document.fonts.load('900 100px "Anybody"').then(() => {
        width = 0;
        resize();
    }).catch(() => { /* keep the size for the stand-in typeface */ });
    const fetchAll = () => ROOMS.slice(1).forEach((room) => fetchPicture(room).catch(() => { /* stays a cloud */ }));
    if (document.readyState === 'complete') fetchAll();
    else addEventListener('load', fetchAll, { once: true });
})();
