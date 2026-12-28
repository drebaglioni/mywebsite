/* A garment as a sheet of threads. It hangs, sways, can be tugged and spun round,
   and can be drawn through a ring. Lengths are in garment heights: 1 is collar to cuff.
   x runs right, y down, z towards the viewer, all measured from the garment's middle. */
(() => {
    'use strict';

    const ROWS = 38;        // threads from top to bottom
    const FINE = 5;         // how finely the square between four threads is drawn
    const TAU = Math.PI * 2;
    const PIVOT = -0.34;    // it hangs from the shoulders

    const clamp = (v, a = 0, b = 1) => Math.min(b, Math.max(a, v));
    const lerp = (a, b, k) => a + (b - a) * k;
    const smooth = (a, b, v) => { const k = clamp((v - a) / (b - a)); return k * k * (3 - 2 * k); };
    const halfTurn = (a) => (a > Math.PI ? a - TAU : a < -Math.PI ? a + TAU : a);

    class Cloth {
        /** solid(x, y) says how much fabric there is at a point, 0 to 1. */
        constructor([x0, y0, x1, y1], solid) {
            const cell = this.cell = (y1 - y0) / ROWS;
            this.nx = Math.ceil((x1 - x0) / cell) + 1;
            this.ny = ROWS + 1;
            this.n = this.nx * this.ny;
            for (const name of ['restX', 'restY', 'x', 'y', 'z', 'vx', 'vy', 'vz', 'px', 'py', 'pz', 'tx', 'ty', 'tz', 'hold', 'far', 'arc', 'gather']) {
                this[name] = new Float32Array(this.n);
            }
            for (let j = 0, i = 0; j < this.ny; j++) for (let q = 0; q < this.nx; q++, i++) {
                this.restX[i] = x0 + q * cell;
                this.restY[i] = y0 + j * cell;
            }
            this.x.set(this.restX);
            this.y.set(this.restY);
            this.weave((q, j) => solid(x0 + q * cell, y0 + j * cell));
            this.nodes = new Float32Array(this.n * 4);
            this.pull = new Float32Array(this.n * 2);
            this.ride = null;
        }

        /** Finds which threads are really fabric, ties them together, and lists what to draw. */
        weave(solid) {
            const { nx, ny, n } = this, real = this.real = new Uint8Array(n), ties = [];
            for (let j = 0, i = 0; j < ny; j++) for (let q = 0; q < nx; q++, i++) {
                real[i] = Math.max(solid(q, j), solid(q + 0.4, j), solid(q - 0.4, j), solid(q, j + 0.4), solid(q, j - 0.4)) > 0.35 ? 1 : 0;
            }
            const tie = (q, j, a, b, firm, across) => {
                if (q + a < 0 || q + a >= nx || j + b >= ny) return;
                const i = j * nx + q, k = (j + b) * nx + q + a;
                if (!real[i] || !real[k]) return;
                if (across ? !real[(j + b / 2) * nx + q + a / 2] : solid(q + a / 2, j + b / 2) < 0.3) return;
                ties.push(i, k, Math.hypot(this.restX[i] - this.restX[k], this.restY[i] - this.restY[k]), firm);
            };
            for (let j = 0; j < ny; j++) for (let q = 0; q < nx; q++) {
                tie(q, j, 1, 0, 0.75); tie(q, j, 0, 1, 0.75);
                tie(q, j, 1, 1, 0.3); tie(q, j, -1, 1, 0.3);
                tie(q, j, 2, 0, 0.34, true); tie(q, j, 0, 2, 0.34, true);      // these keep it from crumpling
                tie(q, j, 4, 0, 0.12, true); tie(q, j, 0, 4, 0.12, true);
            }
            this.ties = new Float32Array(ties);
            this.list = [];
            for (let i = 0; i < n; i++) if (real[i]) this.list.push(i);

            // Threads just outside the fabric carry its edge smoothly outwards.
            const known = Uint8Array.from(real);
            this.fringe = [];
            for (let pass = 0; pass < 3; pass++) {
                const found = [];
                for (let j = 0, i = 0; j < ny; j++) for (let q = 0; q < nx; q++, i++) {
                    if (known[i]) continue;
                    const from = [];
                    for (let b = -1; b <= 1; b++) for (let a = -1; a <= 1; a++) {
                        if ((!a && !b) || q + a < 0 || q + a >= nx || j + b < 0 || j + b >= ny) continue;
                        const near = (j + b) * nx + q + a;
                        if (!known[near]) continue;
                        const q2 = q + 2 * a, j2 = j + 2 * b, next = j2 * nx + q2;
                        from.push(near, q2 >= 0 && q2 < nx && j2 >= 0 && j2 < ny && known[next] ? next : -1, a && b ? 0.5 : 1);
                    }
                    if (from.length) found.push([i, from]);
                }
                for (const [i] of found) known[i] = 1;
                this.fringe.push(...found);
            }

            const grid = [], faces = [];
            for (let j = 0; j < ny - 1; j++) for (let q = 0; q < nx - 1; q++) {
                let most = 0;
                for (let b = 0; b <= 2; b++) for (let a = 0; a <= 2; a++) most = Math.max(most, solid(q + a / 2, j + b / 2));
                if (most < 0.02) continue;
                const base = grid.length / 2, m = FINE + 1;
                for (let b = 0; b <= FINE; b++) for (let a = 0; a <= FINE; a++) grid.push(q + a / FINE, j + b / FINE);
                for (let b = 0; b < FINE; b++) for (let a = 0; a < FINE; a++) {
                    const c = base + b * m + a;
                    faces.push(c, c + 1, c + m, c + 1, c + m + 1, c + m);
                }
            }
            this.grid = new Float32Array(grid);
            this.faces = new Uint32Array(faces);

            // The shoulders are held; sleeves and hem hang free.
            for (let i = 0; i < n; i++) this.hold[i] = lerp(230, 34, smooth(-0.42, 0.3, this.restY[i] + Math.abs(this.restX[i]) * 0.35));
        }

        /** Where every thread would be if the garment were stiff: turned, tipped and moved as one. */
        pose({ yaw = 0, pitch = 0, roll = 0, x = 0, y = 0, z = 0 }) {
            const cy = Math.cos(yaw), sy = Math.sin(yaw), cp = Math.cos(pitch), sp = Math.sin(pitch), cr = Math.cos(roll), sr = Math.sin(roll);
            for (let i = 0; i < this.n; i++) {
                const rx = this.restX[i], ry = this.restY[i] - PIVOT;
                const xr = rx * cr - ry * sr, yr = rx * sr + ry * cr, zr = -xr * sy;
                this.tx[i] = xr * cy + x;
                this.ty[i] = yr * cp - zr * sp + PIVOT + y;
                this.tz[i] = yr * sp + zr * cp + z;
            }
        }

        settle() {
            this.x.set(this.tx); this.y.set(this.ty); this.z.set(this.tz);
            this.vx.fill(0); this.vy.fill(0); this.vz.fill(0);
        }

        /** Spins it about its own middle. Sleeves follow a little late and fly outwards. */
        spin(angle, depth) {
            const { x, z, vx, vz, restX } = this;
            for (const i of this.list) {
                const a = angle * (1 - 0.3 * smooth(0.12, 0.46, Math.abs(restX[i]))), c = Math.cos(a), s = Math.sin(a), dz = z[i] - depth;
                const nx = x[i] * c + dz * s, nz = dz * c - x[i] * s;
                x[i] = nx; z[i] = nz + depth;
                const wx = vx[i] * c + vz[i] * s;
                vz[i] = vz[i] * c - vx[i] * s; vx[i] = wx;
            }
        }

        /** Lets it move for a moment. wind is a passing pointer; hand is a grip on one thread. */
        step(dt, time, { weight = 1, wind = null, hand = null, whirl = 0 }) {
            const { list, x, y, z, vx, vy, vz, px, py, pz, tx, ty, tz, hold, ties, restX, restY } = this;
            for (const i of list) {
                const k = hold[i] / weight, drag = Math.sqrt(k) * 0.62 + 0.45 + weight * 0.42;
                const breeze = Math.sin(time * 1.7 + restX[i] * 7 + restY[i] * 4) + Math.sin(time * 2.9 - restY[i] * 9 + restX[i] * 3) * 0.6;
                let ax = k * (tx[i] - x[i]) - drag * vx[i] + whirl * x[i];
                let ay = k * (ty[i] - y[i]) - drag * vy[i] - whirl * 0.35 * Math.max(0, restY[i]) * Math.abs(restX[i]) * 2;
                let az = k * (tz[i] - z[i]) - drag * vz[i] + breeze * 0.42 / weight;
                if (wind) {
                    const ex = x[i] - wind.x, ey = y[i] - wind.y, near = Math.exp(-(ex * ex + ey * ey) / 0.016);
                    if (near > 0.01) {
                        ax += near * wind.vx * 9;
                        ay += near * wind.vy * 9;
                        az -= near * (1.2 + Math.hypot(wind.vx, wind.vy) * 5);
                    }
                }
                vx[i] += ax * dt; vy[i] += ay * dt; vz[i] += az * dt;
                px[i] = x[i]; py[i] = y[i]; pz[i] = z[i];
                x[i] += vx[i] * dt; y[i] += vy[i] * dt; z[i] += vz[i] * dt;
            }
            for (let pass = 0; pass < 4; pass++) {
                if (hand) {
                    for (const [i, grip] of hand.threads) {
                        x[i] += (hand.x + restX[i] - restX[hand.i] - x[i]) * grip;
                        y[i] += (hand.y + restY[i] - restY[hand.i] - y[i]) * grip;
                        z[i] += (hand.z - z[i]) * grip;
                    }
                }
                for (let t = 0; t < ties.length; t += 4) {
                    const a = ties[t], b = ties[t + 1], ex = x[b] - x[a], ey = y[b] - y[a], ez = z[b] - z[a];
                    const d = Math.sqrt(ex * ex + ey * ey + ez * ez) + 1e-9, f = (d - ties[t + 2]) / d * 0.5 * ties[t + 3];
                    x[a] += ex * f; y[a] += ey * f; z[a] += ez * f;
                    x[b] -= ex * f; y[b] -= ey * f; z[b] -= ez * f;
                }
            }
            for (const i of list) {
                vx[i] = (x[i] - px[i]) / dt; vy[i] = (y[i] - py[i]) / dt; vz[i] = (z[i] - pz[i]) / dt;
            }
            // threads rub against each other, which takes the shiver out
            for (let t = 0; t < ties.length; t += 4) {
                const a = ties[t], b = ties[t + 1], f = 0.07;
                const dx = (vx[b] - vx[a]) * f, dy = (vy[b] - vy[a]) * f, dz = (vz[b] - vz[a]) * f;
                vx[a] += dx; vy[a] += dy; vz[a] += dz;
                vx[b] -= dx; vy[b] -= dy; vz[b] -= dz;
            }
            for (let i = 0; i < this.n; i++) this.gather[i] *= Math.exp(-dt * 9);
            if (hand) {
                const tug = smooth(0.02, 0.3, Math.hypot(hand.dx, hand.dy));
                list.forEach((i, k) => { this.gather[i] = Math.max(this.gather[i], hand.folds[k] * tug); });
            }
        }

        /** A grip on the thread nearest to a point, or null if there is no fabric there. */
        grip(x, y, solidNow) {
            let best = -1, least = (this.cell * 1.6) ** 2;
            for (const i of this.list) {
                const d = (this.x[i] - x) ** 2 + (this.y[i] - y) ** 2;
                if (d < least && solidNow(this.restX[i], this.restY[i])) { least = d; best = i; }
            }
            if (best < 0) return null;
            const threads = [];
            for (const i of this.list) {
                const d = (this.restX[i] - this.restX[best]) ** 2 + (this.restY[i] - this.restY[best]) ** 2, hold = 0.4 * Math.exp(-d / 0.008);
                if (hold > 0.02) threads.push([i, hold]);
            }
            return { i: best, threads, x, y, z: this.z[best] };
        }

        /** Starts folds running from a grip towards the shoulders. */
        pinch(hand) {
            const { list, far, arc, gather, restX, restY } = this, at = { x: restX[hand.i], y: restY[hand.i] };
            this.converge(at, restX, restY, Math.atan2(PIVOT - at.y, -at.x));
            hand.folds = list.map((i) => Math.exp(-far[i] / 0.3) * smooth(-0.1, 0.8, Math.cos(arc[i])) * 0.75);
            gather.fill(0);
        }

        /** Folds run towards a point: works out how far from it, and how far round it, every thread lies. */
        converge(point, X, Y, axis = null) {
            const { list, far, arc, restX, restY } = this;
            let near = Infinity, most = 0, mx = 0, my = 0;
            for (const i of list) {
                const ex = X[i] - point.x, ey = Y[i] - point.y, d = Math.hypot(ex, ey) + 1e-6;
                far[i] = d; arc[i] = Math.atan2(ey, ex);
                near = Math.min(near, d); most = Math.max(most, d); mx += ex; my += ey;
            }
            axis ??= Math.atan2(my, mx);
            for (const i of list) arc[i] = halfTurn(arc[i] - axis);
            for (const [i, around] of this.fringe) {
                const k = around[0], ex = restX[i] + X[k] - restX[k] - point.x, ey = restY[i] + Y[k] - restY[k] - point.y;
                far[i] = Math.hypot(ex, ey); arc[i] = halfTurn(Math.atan2(ey, ex) - axis);
            }
            for (let i = 0; i < this.n; i++) { this.pull[i * 2] = arc[i]; this.pull[i * 2 + 1] = far[i]; }
            return { near, far: most, axis };
        }

        /** Gets ready to pass through a ring, from where it is now or from where it is about to hang. */
        aim(ring, [X, Y, Z]) {
            this.ride = { ring, ...this.converge(ring, X, Y), x: Float32Array.from(X), y: Float32Array.from(Y), z: Float32Array.from(Z), fresh: true };
        }

        /** Draws it through the ring: 0 is untouched, 1 + late is gone.
            puff bunches it up, so that what shows looks like a pocket square. */
        through(gone, dt, time, { swirl, late, puff = 0 }) {
            const { list, x, y, z, vx, vy, vz, far, arc, gather, ride } = this, { ring, axis } = ride, hole = ring.r;
            for (const i of list) {
                const after = late * (far[i] - ride.near) / (ride.far - ride.near);    // the far side follows a moment later
                const s = lerp(far[i], ride.far, puff * 0.72) - (ride.far + 0.24) * clamp(gone - after * (1 - puff));
                const flat = clamp(s / far[i]), loose = 1 - flat, fold = Math.sqrt(1 - flat * flat), reach = Math.max(s, 0);
                const width = arc[i] * far[i], bundle = smooth(hole * 2.4, 0, s);
                const angle = axis + arc[i] * (1 - 0.35 * loose * loose + puff * 0.9) + swirl * Math.pow(loose, 1.6) * (0.75 + 0.25 * arc[i]);
                const ripple = Math.sin(s * 15 + time * 17) * 0.022 * fold * (1 - bundle);
                const pleat = Math.sin(width * 21 + Math.sin(far[i] * 4 + 1.3) * 1.1) * 0.03 * fold;
                const lift = Math.sin(Math.PI * flat) * 0.16 * smooth(0, 0.25, loose);
                const level = ride.z[i] * smooth(0, 0.5, flat) + lift + (pleat + 0.045 * fold) * (1 - bundle * 0.6) + ripple;
                const wx = ring.x + Math.cos(angle) * reach + Math.cos(width * 26 + 0.4) * hole * 0.6 * bundle;
                const wy = ring.y + Math.sin(angle) * reach + Math.sin(width * 26 + 0.4) * hole * 0.6 * bundle + ripple * 0.5;
                const wz = s >= 0 ? level * (1 - Math.exp(-s / 0.17)) + 0.012 * (1 - bundle) : s * 0.9;
                const join = smooth(0, 0.06, loose);
                const nx = lerp(ride.x[i], wx, join), ny = lerp(ride.y[i], wy, join), nz = lerp(ride.z[i], wz, join);
                if (ride.fresh) { vx[i] = vy[i] = vz[i] = 0; } else if (dt) { vx[i] = (nx - x[i]) / dt; vy[i] = (ny - y[i]) / dt; vz[i] = (nz - z[i]) / dt; }
                x[i] = nx; y[i] = ny; z[i] = nz;
                gather[i] = smooth(0.02, 0.5, loose);
            }
            ride.fresh = false;
        }

        /** Everything the drawing needs to know about where the threads are, in screen px. */
        fill(size, at) {
            const { x, y, z, gather, nodes, restX, restY } = this;
            for (const [i, around] of this.fringe) {
                let sx = 0, sy = 0, sz = 0, sum = 0;
                for (let f = 0; f < around.length; f += 3) {
                    const a = around[f], b = around[f + 1], w = around[f + 2] * (b < 0 ? 0.3 : 1);
                    if (b < 0) { sx += (x[a] + restX[i] - restX[a]) * w; sy += (y[a] + restY[i] - restY[a]) * w; sz += z[a] * w; }
                    else { sx += (2 * x[a] - x[b]) * w; sy += (2 * y[a] - y[b]) * w; sz += (2 * z[a] - z[b]) * w; }
                    sum += w;
                }
                x[i] = sx / sum; y[i] = sy / sum; z[i] = sz / sum; gather[i] = gather[around[0]];
            }
            for (let i = 0, k = 0; i < this.n; i++, k += 4) {
                nodes[k] = x[i] * size + at.x; nodes[k + 1] = y[i] * size + at.y; nodes[k + 2] = z[i] * size; nodes[k + 3] = gather[i];
            }
            return nodes;
        }
    }

    window.Cloth = Cloth;
})();
