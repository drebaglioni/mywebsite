"""Draws the big shapes on Home as bundles of lines and stores each one in assets/shapes/<name>.bin.

scripts/home.js hangs the dots along these lines. Every shape is about one unit across, faces out of the page
(+z) and stands upright (+y).

    python3 scripts/make_shapes.py <name> <folder with the sources> <where to write>

Needs numpy, scipy, scikit-image and pillow, plus mujoco for the fly and nibabel for the brain. The sources and
their licences are listed in assets/shapes/CREDITS.txt.
"""
import gzip
import json
import struct
import subprocess
import sys
from pathlib import Path

import numpy as np

UNIT = 30000  # whole steps in one unit of length
STEP = 10     # and the size of one step between two bends


# ---- lines -------------------------------------------------------------------------------------------------------

def unit(v):
    return v / np.maximum(np.linalg.norm(v, axis=-1, keepdims=True), 1e-12)


def length(points):
    return np.linalg.norm(np.diff(points, axis=0), axis=1).sum()


def even(points, facing, step=.01):
    """The same line with bends at even distances."""
    far = np.r_[0, np.cumsum(np.linalg.norm(np.diff(points, axis=0), axis=1))]
    t = np.linspace(0, far[-1], max(2, int(round(far[-1] / step)) + 1))
    along = lambda a: np.stack([np.interp(t, far, a[:, i]) for i in range(3)], 1)
    return along(points), unit(along(facing))


def simplify(points, facing, slack=.0006, reach=.04):
    """Drops the bends a line can do without."""
    keep, at, last = [0], 0, len(points) - 1
    while at < last:
        good = at + 1
        for to in range(at + 2, last + 1):
            chord = points[to] - points[at]
            far = np.linalg.norm(chord)
            if np.abs(chord).max() > reach or facing[at] @ facing[to] < .955:
                break
            between = points[at + 1:to] - points[at]
            on = np.clip(between @ chord / max(far * far, 1e-12), 0, 1)[:, None] * chord
            if np.linalg.norm(between - on, axis=1).max() > slack:
                break
            good = to
        keep.append(good)
        at = good
    return points[keep], facing[keep]


class Lines:
    def __init__(self):
        self.all = []  # points, which way they face, and whether both sides show (paper, ribbon, hair)

    def add(self, points, facing, both=False, least=.012):
        points = np.asarray(points, float)
        facing = np.broadcast_to(np.asarray(facing, float), points.shape)
        if len(points) > 1 and length(points) >= least:
            self.all.append((*even(points, facing), both))

    def change(self, move):
        self.all = [(*move(p, n), both) for p, n, both in self.all]

    def total(self):
        return sum(length(p) for p, _, _ in self.all)

    def centre(self, scale=None, axes=(0, 1, 2)):
        p = np.concatenate([p for p, _, _ in self.all])
        middle = (p.min(0) + p.max(0)) / 2 * np.isin(np.arange(3), axes)
        size = scale or 1.
        self.change(lambda q, n: ((q - middle) * size, n))

    def write(self, path):
        # From foot to crown, so the dots travel as little as they can when one shape becomes the next.
        lines = sorted(((*simplify(p, n), both) for p, n, both in self.all), key=lambda line: line[0][:, 1].mean())
        counts, starts, steps, facings = [], [], [], []
        for points, facing, both in lines:
            at = np.round(points[0] * UNIT).astype(int)
            starts.append(at.copy())
            bends = 1
            sides = [facing[0]]
            for p, n in zip(points[1:], facing[1:]):
                gap = p * UNIT - at
                for k in range(pieces := int(np.ceil(np.abs(gap).max() / (127 * STEP))) or 1):
                    move = np.clip(np.round((p * UNIT - at) / (pieces - k) / STEP), -127, 127).astype(int)
                    at += move * STEP
                    steps.append(move)
                    sides.append(n)
                    bends += 1
            counts.append(bends | (0x8000 if both else 0))
            n = np.array(sides)
            n = n / np.abs(n).sum(1, keepdims=True)
            fold = (1 - np.abs(n[:, [1, 0]])) * np.where(n[:, :2] >= 0, 1, -1)
            facings.append(np.where(n[:, 2:] < 0, fold, n[:, :2]))
        with open(path, 'wb') as f:
            f.write(struct.pack('<II', len(lines), len(np.concatenate(facings))))
            f.write(np.array(counts, '<u2').tobytes())
            f.write(np.array(starts).astype('<i2').tobytes())
            f.write(np.array(steps).astype('i1').tobytes())
            f.write(np.round(np.concatenate(facings) * 127).astype('i1').tobytes())
        return len(lines), len(np.concatenate(facings))


# ---- surfaces cut into lines ---------------------------------------------------------------------------------------

def weld(points, faces, slack=1e-6):
    """Joins the corners that sit on top of each other, so a line can run on from one face to the next."""
    grid = np.round(points / (np.ptp(points, axis=0).max() * slack)).astype(np.int64)
    _, first, where = np.unique(grid, axis=0, return_index=True, return_inverse=True)
    faces = where.reshape(-1)[faces]
    faces = faces[(faces[:, 0] != faces[:, 1]) & (faces[:, 1] != faces[:, 2]) & (faces[:, 0] != faces[:, 2])]
    return points[first].astype(float), faces


def outward(points, faces):
    normal = np.cross(points[faces[:, 1]] - points[faces[:, 0]], points[faces[:, 2]] - points[faces[:, 0]])
    total = np.zeros_like(points)
    for i in range(3):
        np.add.at(total, faces[:, i], normal)
    return unit(total)


def islands(count, faces):
    from scipy.sparse import coo_matrix
    from scipy.sparse.csgraph import connected_components
    a, b = np.r_[faces[:, 0], faces[:, 1], faces[:, 2]], np.r_[faces[:, 1], faces[:, 2], faces[:, 0]]
    return connected_components(coo_matrix((np.ones(len(a)), (a, b)), shape=(count, count)), directed=False)[1]


def cut(points, facing, faces, field, levels):
    """Where a field that is known at every corner crosses each level, joined into runs."""
    low, high = field[faces].min(1), field[faces].max(1)
    for level in levels:
        some = faces[(low < level) & (high >= level)]
        if not len(some):
            continue
        side = field[some] >= level
        key = []
        for a, b in ((0, 1), (1, 2), (2, 0)):
            i, j = some[:, a], some[:, b]
            key.append(np.where(side[:, a] != side[:, b], np.minimum(i, j) * len(points) + np.maximum(i, j), -1))
        key = np.stack(key, 1)
        links = {}
        for a, b in np.take_along_axis(key, np.argsort(key < 0, axis=1, kind='stable'), 1)[:, :2]:
            links.setdefault(a, []).append(b)
            links.setdefault(b, []).append(a)
        edges = np.array(list(links))
        i, j = edges // len(points), edges % len(points)
        t = ((field[i] - level) / (field[i] - field[j]))[:, None]
        p, n = points[i] * (1 - t) + points[j] * t, facing[i] * (1 - t) + facing[j] * t
        place = {edge: k for k, edge in enumerate(edges)}
        seen = set()
        for start in [e for e in links if len(links[e]) == 1] + list(links):
            if start in seen:
                continue
            run, now = [start], start
            seen.add(start)
            while ahead := [e for e in links[now] if e not in seen]:
                now = ahead[0]
                seen.add(now)
                run.append(now)
            if len(run) > 2 and start in links[now]:
                run.append(start)
            if len(run) > 1:
                at = [place[e] for e in run]
                yield p[at], n[at]


def long_way(points):
    some = points[::max(1, len(points) // 3000)]
    return np.linalg.svd(some - some.mean(0), full_matrices=False)[2][0]


def slices(lines, points, faces, gap, axis=None, least=.02, both=False, facing=None):
    facing = outward(points, faces) if facing is None else facing
    axis = long_way(points) if axis is None else unit(np.asarray(axis, float))
    field = points @ axis
    for p, n in cut(points, facing, faces, field, np.arange(field.min() + gap / 2, field.max(), gap)):
        lines.add(p, n, both, least)


# ---- the man in the feathered hat, from a drawing ------------------------------------------------------------------

def man(source):
    """Every stroke of the drawing, laid over a figure blown up from its outline. The back mirrors the front."""
    from PIL import Image, ImageDraw
    from scipy import ndimage
    from skimage import measure
    Image.MAX_IMAGE_PIXELS = None
    fine, W, H = 2, 1774, 2072
    ink = Image.open(source / 'drawing.jpg').convert('L').resize((W * fine, H * fine), Image.LANCZOS)
    drawn = np.asarray(ink.resize((W, H), Image.LANCZOS), float) > 128
    ink = np.asarray(ink, np.float32) / 255
    left, top, right, foot = 342, 325, 1276, 1915
    tall, middle = foot - top, ((left + right) / 2, (top + foot) / 2)

    # The outline: close the gaps between strokes, then flood from outside and from the gap under the pipe.
    parts = ndimage.label(ndimage.distance_transform_edt(~drawn) >= 9)[0]
    outside = np.isin(parts, [parts[y, x] for x, y in ((2, 2), (760, 985), (980, 1130), (900, 1060)) if parts[y, x]])
    body = ndimage.binary_opening(ndimage.distance_transform_edt(~outside) >= 9) | drawn

    def area(*corners):
        sheet = Image.new('1', (W, H))
        ImageDraw.Draw(sheet).polygon(corners, fill=1)
        return np.asarray(sheet) & body

    def pillow(mask, reach, deep, soft=0):
        k = np.minimum(ndimage.distance_transform_edt(mask) / reach, 1)
        puffed = deep * np.sqrt(np.clip(1 - (1 - k) ** 2, 0, 1))
        return ndimage.gaussian_filter(puffed, soft) if soft else puffed

    down, across = np.arange(H)[:, None], np.arange(W)[None]
    hat = area((360, 300), (640, 300), (660, 560), (640, 606), (360, 612))
    head = body & (down > 560) & (down < 1075) & (across < 700)
    bowl = area((1095, 940), (1225, 940), (1225, 1090), (1175, 1190), (1125, 1160), (1095, 1040))
    pipe = area((520, 830), (640, 825), (900, 900), (1190, 1130), (1170, 1200), (1120, 1170), (880, 985), (640, 905), (540, 890)) & ~bowl & (across > 640)
    hands = area((925, 1330), (1040, 1210), (1160, 1165), (1300, 1150), (1300, 1530), (1080, 1520), (930, 1440))
    sleeve = area((470, 1128), (420, 1170), (396, 1270), (420, 1370), (485, 1450), (912, 1492), (903, 1284), (668, 1298), (590, 1205))
    hair = area((395, 590), (468, 590), (478, 760), (470, 935), (385, 840), (372, 700))
    shoe = area((640, 1835), (1110, 1870), (1110, 1925), (640, 1910))
    torso = body & (down > 985) & ~pipe & ~bowl

    high = np.maximum.reduce([pillow(torso, 210, .125), pillow(head, 115, .092), pillow(hat, 125, .105)])
    high = ndimage.gaussian_filter(high, 5) * body
    high += pillow(hair, 34, .018, 3) + pillow(sleeve, 110, .05, 4) + pillow(hands, 70, .03, 4) + pillow(shoe, 40, .015, 2)
    high = np.where(pipe, pillow(pipe, 16, .014), np.where(bowl, pillow(bowl, 48, .036), high))
    high = ndimage.gaussian_filter(high, 1.6)
    slope_y, slope_x = np.gradient(ndimage.gaussian_filter(high, 4) * tall)
    lines = Lines()

    def lay(x, y, up=0.):
        look = lambda sheet: ndimage.map_coordinates(sheet, [y, x], order=1)
        n = unit(np.stack([-look(slope_x), look(slope_y), np.ones(len(x))], 1))
        p = np.stack([(x - middle[0]) / tall, (middle[1] - y) / tall, look(high) + .006], 1) + n * up
        lines.add(p, n)
        lines.add(p * [1, 1, -1], n * [1, 1, -1])

    # Lines run along each stroke: its edge, then further in where it is thick.
    deep = ndimage.distance_transform_edt(ink > .5) - ndimage.distance_transform_edt(ink <= .5)
    deep = ndimage.gaussian_filter(deep, .8)
    for level in (1.6, 6.4, 11.2, 16):
        for run in measure.find_contours(deep, level):
            x, y = run[:, 1] / fine, run[:, 0] / fine
            far = np.r_[0, np.cumsum(np.hypot(np.diff(x), np.diff(y)))]
            if far[-1] >= 12:
                t = np.linspace(0, far[-1], max(4, int(far[-1] / 7)))
                lay(np.interp(t, far, x), np.interp(t, far, y), .003)
    # Faint level lines carry the volume between the strokes.
    calm = body & (ndimage.distance_transform_edt(~drawn) > 4.5)
    for y in np.arange(top + 7, foot - 3, 12.5):
        edge = np.flatnonzero(np.diff(np.r_[0, calm[int(round(y))].astype(int), 0]))
        for a, b in zip(edge[::2], edge[1::2]):
            if b - a >= 14:
                x = np.linspace(a, b - 1, max(2, int((b - a) / 12) + 1))
                lay(x, np.full(len(x), y))
    return lines


# ---- a football ----------------------------------------------------------------------------------------------------

def ball(_):
    """Thirty-two stitched panels, each drawn as rings: close together on the dark ones."""
    g = (1 + 5 ** .5) / 2
    corners = np.array([p for a in (-1, 1) for b in (-g, g) for p in ((0, a, b), (a, b, 0), (b, 0, a))], float)
    near = np.abs(np.linalg.norm(corners[:, None] - corners[None], axis=2) - 2) < 1e-6
    third = lambda i, j: (corners[i] * 2 + corners[j]) / 3
    panels = []
    for i in range(12):
        c = unit(corners[i])
        a = unit(np.cross(c, (.3, .9, .1)))
        around = sorted(np.flatnonzero(near[i]), key=lambda j: np.arctan2((corners[j] - corners[i]) @ np.cross(c, a), (corners[j] - corners[i]) @ a))
        panels.append((c, [third(i, j) for j in around]))
        for j in range(i + 1, 12):
            for k in range(j + 1, 12):
                if near[i, j] and near[j, k] and near[i, k]:
                    panels.append((unit(corners[i] + corners[j] + corners[k]), [third(i, j), third(j, i), third(j, k), third(k, j), third(k, i), third(i, k)]))
    lines = Lines()
    for c, corner in panels:
        dark = len(corner) == 5
        for t in np.arange(.992, .02, -.034) if dark else np.r_[.992, .962, np.arange(.90, .04, -.075)]:
            n = max(3, int(t * .3 / .012))
            ring = np.concatenate([a + (b - a) * np.linspace(0, 1, n, endpoint=False)[:, None] for a, b in zip(corner, corner[1:] + corner[:1])] + [np.array(corner[:1])])

            def leather(k):
                u = unit(ring)
                flat = u / (u @ c)[:, None]
                rise = 1 + .016 * (1 - k ** 3) - .022 * np.clip((k - .93) / .07, 0, 1) ** 2
                return unit(c + (flat - c) * k) * rise * .5
            p = leather(t)
            n = unit(np.cross(np.gradient(p, axis=0), leather(min(1, t + .012)) - leather(max(.001, t - .012))))
            lines.add(p, n * np.sign((n * p).sum(1, keepdims=True)))
    return lines


# ---- a fruit fly ---------------------------------------------------------------------------------------------------

def fly(source):
    """The FlyBody model the fly in Fly's Gambit is built on, standing mid-step."""
    import mujoco
    from scipy.interpolate import LinearNDInterpolator
    model = mujoco.MjModel.from_xml_path(str(source / 'flybody/flybody/fruitfly/assets/fruitfly.xml'))
    data = mujoco.MjData(model)
    joint = lambda name: model.jnt_qposadr[model.joint(name).id]
    for j in range(model.njnt):
        if model.jnt(j).name.startswith(('wing', 'rostrum', 'haustellum')):
            data.qpos[model.jnt_qposadr[j]] = model.qpos_spring[model.jnt_qposadr[j]]
    pose = dict(coxa_T1_left=.55, femur_T1_left=.35, tibia_T1_left=-.35, coxa_T1_right=.15, femur_T1_right=.15, tibia_T1_right=.05,
                coxa_abduct_T1_left=.1, coxa_abduct_T1_right=.1, coxa_T2_left=.05, femur_T2_left=.1, coxa_T2_right=.3, femur_T2_right=.25,
                coxa_T3_left=.35, femur_T3_left=.2, coxa_T3_right=.05, femur_T3_right=-.05,
                wing_yaw_left=1.3, wing_yaw_right=1.36, wing_roll_left=.62, wing_roll_right=.62)
    for name, angle in pose.items():
        data.qpos[joint(name)] = angle
    mujoco.mj_forward(model, data)
    parts = {}
    for g in range(model.ngeom):
        if model.geom_type[g] == mujoco.mjtGeom.mjGEOM_MESH:
            i = model.geom_dataid[g]
            v = model.mesh_vert[model.mesh_vertadr[i]:][:model.mesh_vertnum[i]] @ data.geom_xmat[g].reshape(3, 3).T + data.geom_xpos[g]
            parts[model.mesh(i).name] = (v, model.mesh_face[model.mesh_faceadr[i]:][:model.mesh_facenum[i]].astype(np.int64))
    solid = np.concatenate([v for name, (v, _) in parts.items() if 'wing' not in name])
    middle, size = (solid.min(0) + solid.max(0)) / 2, 1 / np.ptp(solid[:, 0])
    face_us = np.array([[0, 1, 0], [0, 0, 1], [1, 0, 0]], float)
    parts = {name: weld(((v - middle) * size) @ face_us.T, f) for name, (v, f) in parts.items()}

    lines = Lines()
    part = lambda name, gap, axis=None, least=.02: slices(lines, *parts[name], gap, axis, least)
    part('thorax', .0085, (0, 0, 1))
    part('head', .0085, (0, 1, 0))
    for name in parts:
        if name.startswith('abdomen'):
            part(name, .0085, (0, .32, 1))
    for name in ('rostrum', 'haustellum', 'labrum_left_lower', 'labrum_right_lower'):
        part(name, .009, (0, 1, 0))
    for side in ('left', 'right'):
        part(f'antenna_{side}', .007)
        part(f'haltere_{side}', .009)
        for leg in ('T1', 'T2', 'T3'):
            for name in ('coxa', 'femur', 'tibia'):
                part(f'{name}_{leg}_{side}', .0095)
            for i in range(1, 5):
                part(f'tarsus_{leg}_{i}_{side}', .0085)
            part(f'tarsal_claw_{leg}_{side}_brown', .008, None, .01)

    # The eyes are honeycombs.
    v, f = parts['head_red']
    normal = outward(v, f)
    for side in (1, -1):
        eye = v[:, 0] * side > 0
        p, n = v[eye], normal[eye]
        c = p.mean(0)
        out = unit(n.mean(0))
        c = c - out * .05
        a = unit(np.cross(out, (0, 1, 0)))
        b = np.cross(out, a)
        ray = unit(p - c)
        angle = np.arccos(np.clip(ray @ out, -1, 1))
        flat = np.stack([ray @ a, ray @ b], 1)
        flat = unit(flat) * angle[:, None] * .1
        find = LinearNDInterpolator(flat, np.c_[p, n])
        gap, r = .0118, .0053
        grid = [(gap * (i + (j % 2) / 2), gap * j * 3 ** .5 / 2) for j in range(-24, 25) for i in range(-24, 25)]
        turn = np.arange(7) * np.pi / 3 + np.pi / 6
        for x, y in grid:
            ring = find(np.stack([x + r * np.cos(turn), y + r * np.sin(turn)], 1))
            if np.isfinite(ring).all():
                lines.add(ring[:, :3] + unit(ring[:, 3:]) * .001, ring[:, 3:])

    # Every hair is a line from root to tip.
    for name in ('thorax_black', 'head_black', 'antenna_left_black', 'antenna_right_black'):
        v, f = parts[name]
        island = islands(len(v), f)
        for i in range(island.max() + 1):
            p = v[island == i]
            if len(p) < 6:
                continue
            o, axis = p.mean(0), long_way(p)
            t = (p - o) @ axis
            if np.ptp(t) < .018:
                continue
            bins = np.linspace(t.min(), t.max(), 6)
            some = [(t >= a) & (t <= b) for a, b in zip(bins, bins[1:])]
            hair = np.array([p[s].mean(0) if s.any() else o + axis * (a + b) / 2 for s, a, b in zip(some, bins, bins[1:])])
            away = unit(np.cross(axis, np.cross(hair - [0, 0, hair[:, 2].mean()], axis)))
            lines.add(hair, away, True)
            lines.add(hair + away * .0018, away, True)

    # The wings are veins with a faint weave between them.
    for side in ('left', 'right'):
        for name, gap in (('brown', None), ('membrane', .02)):
            v, f = parts[f'wing_{side}_{name}']
            o = v.mean(0)
            along, _, up = np.linalg.svd(v - o, full_matrices=False)[2]
            normal = np.repeat(up[None] * np.sign(up[1]), len(v), 0)
            field = (v - o) @ (along if gap else up)
            for p, n in cut(v, normal, f, field, np.arange(field.min() + .01, field.max(), gap) if gap else [0.]):
                lines.add(p, n, True)
    return lines


# ---- a running shoe ------------------------------------------------------------------------------------------------

def shoe(source):
    """A sole in level lines, an upper in ribs, and laces wound like rope."""
    raw = (source / 'shoe/MaterialsVariantsShoe.bin').read_bytes()
    points = np.frombuffer(raw, '<f4', 13540 * 3, 162480).reshape(-1, 3) / 2
    faces = np.frombuffer(raw, '<u4', 68100, 433280).reshape(-1, 3).astype(np.int64)
    points, faces = weld(points.astype(float), faces, 1e-5)
    island = islands(len(points), faces)
    lines = Lines()
    for i in range(island.max() + 1):
        some = np.flatnonzero(island == i)
        where = np.full(len(points), -1)
        where[some] = np.arange(len(some))
        p, f = points[some], where[faces[(island[faces] == i).all(1)]]
        size = np.ptp(p, axis=0)
        if len(p) < 60:
            continue
        if size[0] > .9 and p[:, 1].min() < -.24:  # the sole
            slices(lines, p, f, .0078, (0, 1, 0))
        elif size[0] > .9:  # the upper
            slices(lines, p, f, .0088, (1, .32, 0))
        elif len(p) in (345,):  # the straps on either side
            slices(lines, p, f, .0048, (1, .32, 0), .01)
        elif size[2] > .14 and size[0] < .13:  # the laces
            slices(lines, p, f, .0052, None, .008)
        elif len(p) in (869, 1400):  # the tongue and its loop
            slices(lines, p, f, .0078, (1, -.6, 0) if len(p) == 869 else None, .012)
        else:
            slices(lines, p, f, .0055, None, .008)
    return lines


# ---- a chess knight ------------------------------------------------------------------------------------------------

def knight(source):
    """The knight drawn in code for the first chess Home (commit b1a4d8f), its lines running from foot to nose."""
    rows, count = 260, 130
    code = (source / 'pieces.js').read_text() + f"\nprocess.stdout.write(Buffer.from(chessPieces.build('knight',{rows},{count}).buffer))"
    dots = np.frombuffer(subprocess.run(['node', '-e', code], capture_output=True, check=True).stdout, '<f4').reshape(-1, 6).astype(float)
    ear = round(rows * .04)
    main = rows - ear * 2
    lines = Lines()
    grid = dots[:main * count].reshape(main, count, 6)
    for i in range(count):
        lines.add(grid[:, i, :3], grid[:, i, 3:])
    round_ = round((ear * count * .32) ** .5)
    up = ear * count // round_
    for side in range(2):
        grid = dots[(main + ear * side) * count:][:up * round_].reshape(up, round_, 6)
        for i in range(0, round_, 2):
            lines.add(grid[:, i, :3], grid[:, i, 3:])
    return lines


# ---- a book standing open --------------------------------------------------------------------------------------------

def book(_):
    """It stands on end with its pages fanned out, so its top edge opens like a flower."""
    rng = np.random.default_rng(11)
    tall, wide = .84, .5
    lines = Lines()

    def leaf(angle, bend, w=wide, start=.4):
        """A page seen from above: it leaves the spine nearly straight and swings out to its own angle."""
        u = np.linspace(0, 1, 60)
        a = angle * (start + (1.1 - start) * u ** .8) + bend * np.sin(np.pi * u)
        run = lambda f: np.r_[0, np.cumsum(f(a[:-1]) * w / 59)]
        return u, run(np.sin), run(np.cos), a

    def on(page, us, v, out=0.):
        u, x, z, a = page
        a = np.interp(us, u, a)
        n = np.stack([np.cos(a), 0 * a, -np.sin(a)], 1)
        return np.stack([np.interp(us, u, x), np.broadcast_to(v * tall, a.shape), np.interp(us, u, z)], 1) + n * out, n

    def upright(page, u, reach=.5, out=0.):
        p, n = on(page, np.full(30, u), np.linspace(-reach, reach, 30), out)
        return p, n

    def words(page):
        left, first = rng.integers(5, 9), True
        for v in np.linspace(.43, -.43, 38):
            left -= 1
            end = .93 if left else .3 + .63 * rng.uniform(.3, .75)
            at, first = .36 if first else .3, not left
            left = left or rng.integers(5, 10)
            while at < end - .015:
                to = min(end, at + rng.uniform(.06, .22))
                lines.add(*on(page, np.linspace(at, to, 6), v), both=True)
                at = to + .017

    for i, angle in enumerate(np.linspace(-1.5, 1.5, 17)):
        page = leaf(angle + rng.uniform(-.03, .03), rng.uniform(-.1, .1))
        words(page)
        for inset in (0, .004, .008):
            for v in (.5 - inset, inset - .5):
                lines.add(*on(page, np.linspace(0, 1, 40), v), both=True)
        for inset in (0, .008):
            lines.add(*upright(page, 1 - inset), both=True)
    for side in (1, -1):  # the boards, bound in cloth, a little larger than the pages
        board = leaf(1.72 * side, 0, wide * 1.06, .8)
        for out in (-.007, 0, .007):
            for v in (.525, -.525):
                lines.add(on(board, np.linspace(0, 1, 40), v, out)[0], (0, np.sign(v), 0))
            p, n = upright(board, 1, .525, out)
            lines.add(p, np.cross(n, (0, side, 0)) * -1)
        for face in (1, -1):
            for u in np.linspace(.02, .99, 34) if face * side < 0 else np.linspace(.02, .99, 18):
                p, n = upright(board, u, .525, .007 * face)
                lines.add(p, n * face)
    for t in np.linspace(-np.pi / 2, np.pi / 2, 16):  # the spine
        x, z = .045 * np.sin(t), -.03 * np.cos(t)
        lines.add(np.stack([np.full(30, x), np.linspace(-.525, .525, 30) * tall, np.full(30, z)], 1), (np.sin(t), 0, -np.cos(t)))
    lines.centre(1)
    return lines


# ---- a brain -------------------------------------------------------------------------------------------------------

def brain(source):
    """The folded surface of a real brain, averaged from forty people, drawn like a map of hills."""
    import nibabel
    from scipy import ndimage
    points, faces = np.zeros((0, 3)), np.zeros((0, 3), np.int64)
    for side in ('left', 'right'):
        half = nibabel.GiftiImage.from_bytes(gzip.decompress((source / f'brain/pial_{side}.gii.gz').read_bytes()))
        faces = np.r_[faces, half.darrays[1].data + len(points)]
        points = np.r_[points, half.darrays[0].data]
    # How far below the outside each point lies. The walls deep in the folds are left out, so the folds stay clear.
    cell = 1.5
    low = points.min(0) - 24
    grid = np.zeros(np.ceil((np.ptp(points, axis=0) + 48) / cell).astype(int), bool)
    a, b, c = (points[faces[:, i]] for i in range(3))
    for u in np.linspace(0, 1, 7):
        for v in np.linspace(0, 1 - u, 7):
            grid[tuple(((a + (b - a) * u + (c - a) * v - low) / cell).astype(int).T)] = True
    ball_ = np.linalg.norm(np.mgrid[-7:8, -7:8, -7:8], axis=0) <= 7
    solid = ndimage.binary_closing(ndimage.binary_fill_holes(grid), ball_)
    deep = ndimage.map_coordinates(ndimage.distance_transform_edt(solid) * cell, ((points - low) / cell).T, order=1)
    facing = outward(points, faces)
    lines = Lines()
    middle, size = (points.min(0) + points.max(0)) / 2, 1 / np.ptp(points[:, 1])
    turn = lambda p: np.stack([-p[:, 0], p[:, 2], p[:, 1]], 1)
    shown = np.c_[points, deep]
    gap = .0092 / size
    for p, n in cut(shown, facing, faces, points[:, 0], np.arange(points[:, 0].min() + gap / 2, points[:, 0].max(), gap)):
        edge = np.flatnonzero(np.diff(np.r_[0, (p[:, 3] < 9).astype(int), 0]))
        for i, j in zip(edge[::2], edge[1::2]):
            lines.add(turn((p[i:j, :3] - middle) * size), turn(n[i:j]), least=.03)
    return lines


# ---- a video tape with its ribbon out --------------------------------------------------------------------------------

def tape(_):
    from scipy.interpolate import splev, splprep
    lines = Lines()
    w, h, d = .47, .2575, .0625
    left_window, right_window, label = (-.34, -.115, -.13, .135), (.13, -.115, .34, .135), (-.115, -.17, .115, .19)

    def box(x0, y0, x1, y1, z, facing):
        lines.add([(x0, y0, z), (x1, y0, z), (x1, y1, z), (x0, y1, z), (x0, y0, z)], (0, 0, facing))

    def ring(x, y, r, z, facing, inside=None):
        t = np.linspace(0, 2 * np.pi, 160)
        p = np.stack([x + r * np.cos(t), y + r * np.sin(t), np.full(160, z)], 1)
        keep = np.ones(160, bool) if inside is None else (p[:, 0] > inside[0] + .004) & (p[:, 0] < inside[2] - .004) & (p[:, 1] > inside[1] + .004) & (p[:, 1] < inside[3] - .004)
        edge = np.flatnonzero(np.diff(np.r_[0, keep.astype(int), 0]))
        for i, j in zip(edge[::2], edge[1::2]):
            lines.add(p[i:j], (0, 0, facing))

    def level(y, z, facing, gaps):
        x = -w + .01
        for a, b in sorted(gaps) + [(w - .01, None)]:
            if a - x > .012:
                lines.add([(x, y, z), (a, y, z)], (0, 0, facing))
            x = b

    # The front: two windows over the reels, and a label between them.
    for y in np.arange(-h + .008, h - .004, .0105):
        level(y, d, 1, [(a - .012, c + .012) for a, b, c, e in (left_window, label, right_window) if b - .012 < y < e + .012])
    for a, b, c, e in (left_window, right_window, label):
        for g in (0, .006):
            box(a - g, b - g, c + g, e + g, d, 1)
    for y in np.linspace(.12, -.12, 6):
        lines.add([(-.09, y, d + .001), (.09, y, d + .001)], (0, 0, 1))
    for y in (.155, .147, .139):
        lines.add([(-.09, y, d + .001), (.005, y, d + .001)], (0, 0, 1))
    for x, wound, window in ((-.235, .21, left_window), (.235, .125, right_window)):
        for r in np.arange(.056, wound, .0062):
            ring(x, .01, r, d - .03, 1, window)
        for r in (.049, .044, .026):
            ring(x, .01, r, d - .012, 1)
        for t in np.arange(6) * np.pi / 3 + .3:  # the teeth of the hub
            for off in (-.09, .09):
                lines.add([(x + r * np.cos(t + off), .01 + r * np.sin(t + off), d - .012) for r in (.027, .035)], (0, 0, 1), least=.005)
            lines.add([(x + .035 * np.cos(t + off), .01 + .035 * np.sin(t + off), d - .012) for off in (-.09, .09)], (0, 0, 1), least=.005)
    for x in np.linspace(.385, w - .02, 8):
        for side in (1, -1):
            lines.add([(x * side, -.12, d + .003), (x * side, .12, d + .003)], (0, 0, 1))
    # The back: hubs and screws.
    for y in np.arange(-h + .008, h - .004, .0125):
        reach = .062 ** 2 - (y - .01) ** 2
        level(y, -d, -1, [(x - reach ** .5, x + reach ** .5) for x in (-.235, .235)] if reach > 0 else [])
    for x in (-.235, .235):
        for r in (.06, .054, .03, .024):
            ring(x, .01, r, -d, -1)
    for x, y in ((-.42, -.21), (.42, -.21), (-.42, .2), (.42, .2), (0, -.03)):
        for r in (.012, .007):
            ring(x, y, r, -d - .001, -1)
    # The sides, with a groove round the middle.
    for z in np.linspace(-d, d, 15):
        g = .006 if abs(z) < .012 else 0
        lines.add([(-w + g, -h + g, z), (w - g, -h + g, z)], (0, -1, 0))
        for side in (1, -1):
            lines.add([((w - g) * side, -h + g, z), ((w - g) * side, h - .035, z)], (side, 0, 0))
    for g in (0, .005):
        for z, facing in ((d, 1), (-d, -1)):
            box(-w + g, -h + g, w - g, h - g, z, facing)
    # The flap stands open.
    for t in np.linspace(0, .125, 14):
        for side in (1, -1):
            n = np.array([0, np.cos(1.95), np.sin(1.95)]) * side
            y, z = h - .01 + t * np.sin(1.95) + n[1] * .004, d - .006 - t * np.cos(1.95) + n[2] * .004
            lines.add([(-w + .012, y, z), (w - .012, y, z)], n)
    # The ribbon leaves by the left, curls over the top, slips down the right side and spills away below.
    path = np.array([(-.40, .20, 0), (-.41, .30, .03), (-.32, .42, .12), (-.14, .47, .22), (-.02, .37, .28), (-.08, .25, .25), (-.22, .27, .14), (-.26, .40, .01),
                     (-.12, .53, -.08), (.12, .51, -.04), (.30, .39, .08), (.42, .22, .18), (.54, .03, .22), (.60, -.17, .15), (.49, -.34, .10), (.26, -.40, .17),
                     (0, -.36, .27), (-.26, -.38, .28), (-.47, -.50, .16), (-.51, -.65, -.02), (-.33, -.75, -.10), (-.06, -.70, -.02), (.20, -.64, .10), (.44, -.70, .10), (.62, -.86, 0)])
    t = np.linspace(0, 1, 1400)
    curve = splprep(path.T, s=0)[0]
    p, ahead = np.stack(splev(t, curve), 1), unit(np.stack(splev(t, curve, der=1), 1))
    side, sides = np.array([0, 0, 1.]), []
    for q in ahead:
        aim = np.array([.25, .35, .9])
        side = unit(unit(side - q * (side @ q)) * .985 + unit(aim - q * (aim @ q)) * .015)
        side = unit(side - q * (side @ q))
        sides.append(side)
    sides = np.array(sides)
    roll = (.5 * np.sin(t * 23) + .3 * np.sin(t * 9 + 1))[:, None]
    across = sides * np.cos(roll) + np.cross(ahead, sides) * np.sin(roll)
    for k in np.r_[-1, -.93, np.linspace(-.8, .8, 9), .93, 1]:
        lines.add(p + across * .038 * k, np.cross(ahead, across), both=True)
    lines.change(lambda p, n: (p * .86, n))
    return lines


if __name__ == '__main__':
    name, source, target = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
    shape = {f.__name__: f for f in (man, ball, fly, shoe, knight, book, brain, tape)}[name](source)
    count, bends = shape.write(target / f'{name}.bin')
    box = np.concatenate([p for p, _, _ in shape.all])
    print(json.dumps({'name': name, 'lines': count, 'bends': bends, 'length': round(shape.total()), 'kb': round((target / f'{name}.bin').stat().st_size / 1024),
                      'low': box.min(0).round(2).tolist(), 'high': box.max(0).round(2).tolist()}))
