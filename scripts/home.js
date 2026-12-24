// The home sculpture: a dotted gyroid drawn twice each frame. The near half goes on a
// canvas above the name and the whole form goes below it, so the letters sit inside it.
(() => {
    const back = document.getElementById('sculpture-back');
    const front = document.getElementById('sculpture-front');
    const reducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)');
    if (!back || !front || !window.THREE) return;

    const THREE = window.THREE;
    const isPhone = () => window.innerWidth <= 760;
    const restX = () => (window.innerWidth / window.innerHeight > 1.2 ? 2.3 : 0);
    const clamp = (value, min, max) => Math.max(min, Math.min(max, value));

    function buildSculpture(THREE, targetPointCount) {
        const k = 1.18;
        const iso = 0.0;
        const band = 0.092;
        const nx = 120;
        const ny = 98;
        const nz = 86;
        const minX = -7.4;
        const maxX = 7.4;
        const minY = -6.0;
        const maxY = 6.0;
        const minZ = -5.3;
        const maxZ = 5.3;
        const rangeX = maxX - minX;
        const rangeY = maxY - minY;
        const rangeZ = maxZ - minZ;
        const stepX = rangeX / (nx - 1);
        const stepY = rangeY / (ny - 1);
        const stepZ = rangeZ / (nz - 1);
        const phaseScale = 0.72;
        const phases = [
            [0.0, 0.0, 0.0],
            [0.5, 0.25, 0.75],
            [0.25, 0.75, 0.5],
            [0.75, 0.5, 0.25],
            [0.33, 0.66, 0.11]
        ];

        function gyroidValue(x, y, z) {
            const kx = k * x;
            const ky = k * y;
            const kz = k * z;
            return Math.sin(kx) * Math.cos(ky)
                + Math.sin(ky) * Math.cos(kz)
                + Math.sin(kz) * Math.cos(kx);
        }

        function inFragmentClip(x, y, z) {
            if (Math.abs(x) > 5.5 || Math.abs(y) > 4.4 || Math.abs(z) > 3.9) {
                return false;
            }
            return (Math.abs(x) * 0.58 + Math.abs(y) * 0.78 + Math.abs(z) * 0.92) <= 7.05;
        }

        function sampleHash(i, j, l, p) {
            let h = (i * 73856093) ^ (j * 19349663) ^ (l * 83492791) ^ (p * 2654435761);
            h = (h ^ (h >>> 13)) >>> 0;
            return h / 4294967295;
        }

        let candidateCount = 0;
        for (let i = 0; i < nx; i += 1) {
            const baseX = minX + (i / (nx - 1)) * rangeX;
            for (let j = 0; j < ny; j += 1) {
                const baseY = minY + (j / (ny - 1)) * rangeY;
                for (let l = 0; l < nz; l += 1) {
                    const baseZ = minZ + (l / (nz - 1)) * rangeZ;
                    for (let p = 0; p < phases.length; p += 1) {
                        const phase = phases[p];
                        const x = baseX + (phase[0] - 0.5) * stepX * phaseScale;
                        const y = baseY + (phase[1] - 0.5) * stepY * phaseScale;
                        const z = baseZ + (phase[2] - 0.5) * stepZ * phaseScale;
                        if (!inFragmentClip(x, y, z)) {
                            continue;
                        }
                        if (Math.abs(gyroidValue(x, y, z) - iso) <= band) {
                            candidateCount += 1;
                        }
                    }
                }
            }
        }

        const keepThreshold = candidateCount > targetPointCount
            ? targetPointCount / candidateCount
            : 1;
        const positionsList = [];
        const normalsList = [];

        for (let i = 0; i < nx; i += 1) {
            const baseX = minX + (i / (nx - 1)) * rangeX;
            for (let j = 0; j < ny; j += 1) {
                const baseY = minY + (j / (ny - 1)) * rangeY;
                for (let l = 0; l < nz; l += 1) {
                    const baseZ = minZ + (l / (nz - 1)) * rangeZ;
                    for (let p = 0; p < phases.length; p += 1) {
                        const phase = phases[p];
                        const x = baseX + (phase[0] - 0.5) * stepX * phaseScale;
                        const y = baseY + (phase[1] - 0.5) * stepY * phaseScale;
                        const z = baseZ + (phase[2] - 0.5) * stepZ * phaseScale;
                        if (!inFragmentClip(x, y, z)) {
                            continue;
                        }
                        if (sampleHash(i, j, l, p) > keepThreshold) {
                            continue;
                        }

                        const kx = k * x;
                        const ky = k * y;
                        const kz = k * z;
                        const value = Math.sin(kx) * Math.cos(ky)
                            + Math.sin(ky) * Math.cos(kz)
                            + Math.sin(kz) * Math.cos(kx);
                        if (Math.abs(value - iso) > band) {
                            continue;
                        }

                        const dgdx = k * (Math.cos(kx) * Math.cos(ky) - Math.sin(kz) * Math.sin(kx));
                        const dgdy = k * (-Math.sin(kx) * Math.sin(ky) + Math.cos(ky) * Math.cos(kz));
                        const dgdz = k * (Math.cos(kz) * Math.cos(kx) - Math.sin(ky) * Math.sin(kz));
                        const gradLength = Math.hypot(dgdx, dgdy, dgdz);
                        if (gradLength < 1e-6) {
                            continue;
                        }

                        positionsList.push(x, y, z);
                        normalsList.push(dgdx / gradLength, dgdy / gradLength, dgdz / gradLength);
                    }
                }
            }
        }

        const geometry = new THREE.BufferGeometry();
        geometry.setAttribute('position', new THREE.BufferAttribute(new Float32Array(positionsList), 3));
        geometry.setAttribute('normal', new THREE.BufferAttribute(new Float32Array(normalsList), 3));
        geometry.scale(1.74, 1.9, 1.24);
        return geometry;
    }

    const material = new THREE.ShaderMaterial({
        uniforms: {
            uTime: { value: 0 },
            uIntro: { value: 0 },
            uFrontOnly: { value: 0 },
            uPlane: { value: -23 },
            uPixel: { value: 1 },
            uPointer: { value: new THREE.Vector2(0, 0) }
        },
        vertexShader: `
            uniform float uTime;
            uniform float uIntro;
            uniform float uFrontOnly;
            uniform float uPlane;
            uniform float uPixel;
            uniform vec2 uPointer;
            attribute float aSeed;
            attribute float aSizeSeed;
            varying float vSeed;
            varying float vDepth;

            void main() {
                vec3 displaced = position;
                float pulse = sin((uTime * 0.58) + aSeed * 6.2831 + position.y * 0.08);
                float shimmer = cos((uTime * 0.81) + aSeed * 4.9 + position.x * 0.05);
                displaced += normal * (pulse * 0.07 + shimmer * 0.03);
                displaced.x += uPointer.x * (0.14 + aSeed * 0.12);
                displaced.y += uPointer.y * (0.11 + (1.0 - aSeed) * 0.10);

                // Dots drift in from a loose cloud and settle into the form.
                float gather = pow(1.0 - uIntro, 3.0);
                displaced += normal * gather * (3.0 + aSeed * 9.0);

                vec4 mvPosition = modelViewMatrix * vec4(displaced, 1.0);
                float depthScale = 36.0 / -mvPosition.z;
                float size = (0.68 + aSizeSeed * 2.2 + sin(uTime * 1.08 + aSeed * 8.0) * 0.18) * depthScale;
                gl_PointSize = clamp(size, 0.65, 4.2) * uPixel;
                gl_Position = projectionMatrix * mvPosition;
                if (uFrontOnly > 0.5 && mvPosition.z < uPlane) {
                    gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
                }

                vSeed = aSeed;
                vDepth = clamp(depthScale / 7.0, 0.0, 1.0);
            }
        `,
        fragmentShader: `
            uniform float uIntro;
            varying float vSeed;
            varying float vDepth;

            void main() {
                float dist = length(gl_PointCoord.xy - vec2(0.5));
                if (dist > 0.5) discard;
                vec3 color = mix(vec3(0.0, 0.09, 0.42), vec3(0.0, 0.24, 0.86), clamp(vSeed * 0.64 + vDepth * 0.58, 0.0, 1.0));
                float alpha = smoothstep(0.5, 0.12, dist) * (0.72 + vDepth * 0.28) * uIntro;
                gl_FragColor = vec4(color, alpha);
            }
        `,
        transparent: true,
        depthWrite: false
    });

    let renderer;
    try {
        renderer = new THREE.WebGLRenderer({ canvas: back, alpha: true, antialias: true, powerPreference: 'high-performance' });
    } catch (error) {
        return; // No 3D support: the name stands on its own.
    }

    const frontContext = front.getContext('2d');
    const scene = new THREE.Scene();
    const camera = new THREE.PerspectiveCamera(45, 1, 0.1, 160);
    camera.position.set(0, 0, 22.5);

    const geometry = buildSculpture(THREE, isPhone() ? 34000 : 85000);
    const count = geometry.attributes.position.count;
    geometry.setAttribute('aSeed', new THREE.BufferAttribute(Float32Array.from({ length: count }, Math.random), 1));
    geometry.setAttribute('aSizeSeed', new THREE.BufferAttribute(Float32Array.from({ length: count }, Math.random), 1));
    geometry.computeBoundingSphere();

    const cloud = new THREE.Points(geometry, material);
    cloud.rotation.set(0.1, 0.33, -0.08);
    scene.add(cloud);

    const pointer = { x: 0, y: 0, currentX: 0, currentY: 0 };
    const drag = { id: null, startX: 0, startY: 0, fromX: 0, fromY: 0, x: 0, y: 0, targetX: 0, targetY: 0 };
    let frameId = null;
    let introStart = null;

    function resize() {
        const ratio = Math.min(window.devicePixelRatio || 1, isPhone() ? 2 : 1.75);
        const width = window.innerWidth;
        const height = window.innerHeight;
        camera.aspect = width / height;
        camera.updateProjectionMatrix();
        renderer.setPixelRatio(ratio);
        renderer.setSize(width, height, false);
        front.width = back.width;
        front.height = back.height;
        material.uniforms.uPixel.value = isPhone() ? 1.25 : Math.max(1, ratio * 0.8);
        if (reducedMotion.matches) drawStill();
    }

    function render() {
        material.uniforms.uPlane.value = -(camera.position.z - cloud.position.z) + 0.6;
        material.uniforms.uFrontOnly.value = 1;
        renderer.render(scene, camera);
        frontContext.clearRect(0, 0, front.width, front.height);
        frontContext.drawImage(back, 0, 0);
        material.uniforms.uFrontOnly.value = 0;
        renderer.render(scene, camera);
    }

    function drawStill() {
        cloud.rotation.set(-0.08, 0.36, -0.08);
        cloud.position.set(restX(), 0.4, -0.62);
        material.uniforms.uIntro.value = 1;
        render();
    }

    function animate(now) {
        if (introStart === null) introStart = now;
        pointer.currentX += (pointer.x - pointer.currentX) * 0.03;
        pointer.currentY += (pointer.y - pointer.currentY) * 0.03;
        const ease = drag.id === null ? 0.12 : 0.36;
        drag.x += (drag.targetX - drag.x) * ease;
        drag.y += (drag.targetY - drag.y) * ease;

        cloud.rotation.y += (0.36 + pointer.currentX * 0.52 - cloud.rotation.y) * 0.048;
        cloud.rotation.x += (-0.08 + pointer.currentY * 0.34 - cloud.rotation.x) * 0.048;
        cloud.rotation.z += 0.0009;
        cloud.position.set(restX() + pointer.currentX * 0.46 + drag.x, 0.4 + pointer.currentY * 0.24 + drag.y, -0.62);

        material.uniforms.uTime.value = now * 0.001;
        material.uniforms.uIntro.value = Math.min(1, (now - introStart) / 1800);
        material.uniforms.uPointer.value.set(pointer.currentX, pointer.currentY);
        render();
        frameId = requestAnimationFrame(animate);
    }

    function updateMotion() {
        const run = !reducedMotion.matches && !document.hidden;
        if (run && frameId === null) frameId = requestAnimationFrame(animate);
        if (!run && frameId !== null) {
            cancelAnimationFrame(frameId);
            frameId = null;
        }
        if (reducedMotion.matches) drawStill();
    }

    function overSculpture(event) {
        const dx = (event.clientX / window.innerWidth - 0.5) / 0.4;
        const dy = (event.clientY / window.innerHeight - 0.5) / 0.46;
        return dx * dx + dy * dy <= 1;
    }

    document.addEventListener('pointermove', (event) => {
        pointer.x = (event.clientX / window.innerWidth - 0.5) * 2;
        pointer.y = (event.clientY / window.innerHeight - 0.5) * 2;
        if (event.pointerId === drag.id) {
            const unit = (2 * Math.tan(THREE.MathUtils.degToRad(camera.fov / 2)) * camera.position.z) / window.innerHeight;
            drag.targetX = clamp(drag.fromX + (event.clientX - drag.startX) * unit, -5.8, 5.8);
            drag.targetY = clamp(drag.fromY + (drag.startY - event.clientY) * unit, -3.8, 3.8);
        } else {
            document.body.classList.toggle('is-grabbable', overSculpture(event));
        }
    }, { passive: true });

    back.addEventListener('pointerdown', (event) => {
        if (!overSculpture(event)) return;
        Object.assign(drag, { id: event.pointerId, startX: event.clientX, startY: event.clientY, fromX: drag.targetX, fromY: drag.targetY });
        document.body.classList.add('is-dragging');
        back.setPointerCapture(event.pointerId);
    });

    const endDrag = (event) => {
        if (event.pointerId !== drag.id) return;
        drag.id = null;
        document.body.classList.remove('is-dragging');
    };
    back.addEventListener('pointerup', endDrag);
    back.addEventListener('pointercancel', endDrag);

    window.addEventListener('resize', resize, { passive: true });
    document.addEventListener('visibilitychange', updateMotion);
    reducedMotion.addEventListener('change', updateMotion);

    resize();
    updateMotion();
})();
