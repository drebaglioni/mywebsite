"""Draws the big figures on Home as bundles of lines and stores each one in assets/shapes/<name>.bin.

scripts/home.js hangs the dots along these lines. Every figure is one unit tall, faces out of the page (+z) and
stands upright (+y). Each bend of a line also keeps which way it faces and how much ink it holds: full for a pen
stroke, none for open marble, something in between for a fold or a hollow.

    python3 scripts/make_shapes.py <name> <folder with the sources> <where to write>

Needs numpy, scipy, scikit-image and pillow, plus ufbx for the statues. The sources and their licences are listed in
assets/shapes/CREDITS.txt.
"""
import json
import struct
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


def even(points, others, step):
    """The same line, and whatever else is known along it, with bends at even distances."""
    far = np.r_[0, np.cumsum(np.linalg.norm(np.diff(points, axis=0), axis=1))]
    t = np.linspace(0, far[-1], max(2, int(round(far[-1] / step)) + 1))
    along = lambda a: np.stack([np.interp(t, far, a[:, i]) for i in range(a.shape[1])], 1)
    return along(points), [along(other) for other in others]


def simplify(points, facing, ink, slack=.0006, reach=.04, turn=.982, shade=.07):
    """Drops the bends a line can do without: those that change neither its course, its light nor its ink."""
    keep, at, last = [0], 0, len(points) - 1
    while at < last:
        good = at + 1
        for to in range(at + 2, min(last, at + 14) + 1):
            chord = points[to] - points[at]
            if np.abs(chord).max() > reach:
                break
            middle = slice(at + 1, to)
            between = points[middle] - points[at]
            t = np.clip(between @ chord / max(chord @ chord, 1e-12), 0, 1)[:, None]
            if np.linalg.norm(between - t * chord, axis=1).max() > slack:
                break
            guess = unit(facing[at] * (1 - t) + facing[to] * t)
            if (guess * facing[middle]).sum(1).min() < turn:
                break
            if np.abs(ink[at] * (1 - t[:, 0]) + ink[to] * t[:, 0] - ink[middle]).max() > shade:
                break
            good = to
        keep.append(good)
        at = good
    return points[keep], facing[keep], ink[keep]


class Lines:
    def __init__(self, step):
        self.all = []  # points, which way they face, their ink, and whether both sides show, as on paper
        self.step = step

    def add(self, points, facing, ink=0., both=False, least=.01):
        points = np.asarray(points, float)
        facing = np.broadcast_to(np.asarray(facing, float), points.shape)
        ink = np.broadcast_to(np.asarray(ink, float), (len(points),))
        if len(points) > 1 and length(points) >= least:
            points, (facing, ink) = even(points, [facing, ink[:, None]], self.step)
            self.all.append((points, unit(facing), ink[:, 0], both))

    def mirrored(self):
        return [(p * [-1, 1, 1], n * [-1, 1, 1], ink, both) for p, n, ink, both in self.all]

    def total(self):
        return sum(length(line[0]) for line in self.all)

    def write(self, path):
        # From foot to crown, so the dots travel as little as they can when one figure becomes the next.
        lines = sorted(((*simplify(p, n, ink), both) for p, n, ink, both in self.all), key=lambda line: line[0][:, 1].mean())
        counts, starts, steps, facings, inks = [], [], [], [], []
        for points, facing, ink, both in lines:
            at = np.round(points[0] * UNIT).astype(int)
            starts.append(at.copy())
            sides, shades = [facing[0]], [ink[0]]
            for p, n, shade in zip(points[1:], facing[1:], ink[1:]):
                gap = p * UNIT - at
                for k in range(pieces := int(np.ceil(np.abs(gap).max() / (127 * STEP))) or 1):
                    move = np.clip(np.round((p * UNIT - at) / (pieces - k) / STEP), -127, 127).astype(int)
                    at += move * STEP
                    steps.append(move)
                    sides.append(n)
                    shades.append(shade)
            counts.append(len(sides) | (0x8000 if both else 0))
            n = np.array(sides)
            n = n / np.abs(n).sum(1, keepdims=True)
            fold = (1 - np.abs(n[:, [1, 0]])) * np.where(n[:, :2] >= 0, 1, -1)
            facings.append(np.where(n[:, 2:] < 0, fold, n[:, :2]))
            inks += shades
        with open(path, 'wb') as f:
            f.write(struct.pack('<II', len(lines), len(inks)))
            f.write(np.array(counts, '<u2').tobytes())
            f.write(np.array(starts).astype('<i2').tobytes())
            f.write(np.array(steps).astype('i1').tobytes())
            f.write(np.round(np.concatenate(facings) * 127).astype('i1').tobytes())
            f.write(np.round(np.clip(inks, 0, 1) * 255).astype('u1').tobytes())
        return len(lines), len(inks)


# ---- drawings ----------------------------------------------------------------------------------------------------
# Every stroke in solid ink, laid over a figure blown up from its outline.

def pillow(mask, reach, deep, soft=0):
    from scipy import ndimage
    k = np.minimum(ndimage.distance_transform_edt(mask) / reach, 1)
    puffed = deep * np.sqrt(np.clip(1 - (1 - k) ** 2, 0, 1))
    return ndimage.gaussian_filter(puffed, soft) if soft else puffed


def pen(lines, high, tall, middle, soft):
    """A pen that draws on the swollen figure instead of on flat paper. A stroke rides over the small dips and the
    steep edges, so that it stays one stroke when the figure turns."""
    from scipy import ndimage
    slope_y, slope_x = np.gradient(ndimage.gaussian_filter(high, soft) * tall)
    calm = ndimage.gaussian_filter(high, 14)

    def lay(x, y, up, ink):
        look = lambda sheet: ndimage.map_coordinates(sheet, [y, x], order=1)
        n = unit(np.stack([-look(slope_x), look(slope_y), np.ones(len(x))], 1))
        p = np.stack([(x - middle[0]) / tall, (middle[1] - y) / tall, look(calm if ink == 1 else high) + .006], 1) + n * up
        lines.add(p, n, ink, both=True)
    return lay


def strokes(ink, fine, width, lay, soft, least, first, apart, rings=None):
    """Lines all the way round each stroke, then further in until it is full, or for as many rings as are wanted."""
    from scipy import ndimage
    from skimage import measure
    deep = ndimage.distance_transform_edt(ink > .5) - ndimage.distance_transform_edt(ink <= .5)
    deep = ndimage.gaussian_filter(deep, soft)
    half = width * fine / 2
    for level in np.arange(first * half, deep.max(), apart * half)[:rings]:
        for run in measure.find_contours(deep, level):
            x, y = run[:, 1] / fine, run[:, 0] / fine
            far = np.r_[0, np.cumsum(np.hypot(np.diff(x), np.diff(y)))]
            if far[-1] >= least:
                t = np.linspace(0, far[-1], max(4, int(far[-1] / 6)))
                lay(np.interp(t, far, x), np.interp(t, far, y), .003, 1.)


def level_lines(mask, rows, lay, least, ink):
    for y in rows:
        edge = np.flatnonzero(np.diff(np.r_[0, mask[int(round(y))].astype(int), 0]))
        for a, b in zip(edge[::2], edge[1::2]):
            if b - a >= least:
                x = np.linspace(a, b - 1, max(2, int((b - a) / 9) + 1))
                lay(x, np.full(len(x), y), 0., ink)


def feathered(source, width, spine=None):
    """The man in the feathered hat."""
    from PIL import Image, ImageDraw
    from scipy import ndimage
    Image.MAX_IMAGE_PIXELS = None
    fine, W, H = 2, 1774, 2072
    ink = Image.open(source / 'drawing.jpg').convert('L').resize((W * fine, H * fine), Image.LANCZOS)
    drawn = np.asarray(ink.resize((W, H), Image.LANCZOS), float) > 128
    ink = np.asarray(ink, np.float32) / 255
    left, top, right, foot = 342, 325, 1276, 1915
    tall, middle = foot - top, ((left + right) / 2 if spine is None else left + spine, (top + foot) / 2)

    # The outline: close the gaps between strokes, then flood from outside and from the gap under the pipe.
    parts = ndimage.label(ndimage.distance_transform_edt(~drawn) >= 9)[0]
    outside = np.isin(parts, [parts[y, x] for x, y in ((2, 2), (760, 985), (980, 1130), (900, 1060)) if parts[y, x]])
    body = ndimage.binary_opening(ndimage.distance_transform_edt(~outside) >= 9) | drawn

    def area(*corners):
        sheet = Image.new('1', (W, H))
        ImageDraw.Draw(sheet).polygon(corners, fill=1)
        return np.asarray(sheet) & body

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

    lines = Lines(.006)
    lay = pen(lines, high, tall, middle, 4)
    strokes(ink, fine, width * tall, lay, .7, 5, .35, 1.45)
    level_lines(body & (ndimage.distance_transform_edt(~drawn) > 5), np.arange(top + 7, foot - 3, 11), lay, 14, 0.)
    return lines


def man(source):
    return feathered(source, .002)


def pair(source):
    """The same man, back to back with himself."""
    lines = feathered(source, .003, spine=4)
    lines.all += lines.mirrored()
    return lines


def cape(_):
    """The caped man on the Projects page, turned to look right so that he can look either way."""
    from PIL import Image
    from scipy import ndimage
    figure = Image.open(Path(__file__).parent.parent / 'assets/images/projects/dark-figure.png').convert('RGBA')
    fine, W, H = 2, figure.width * 3 + 80, figure.height * 3 + 80
    big = Image.new('L', (W * fine, H * fine), 0)
    big.paste(figure.getchannel('A').resize((figure.width * 3 * fine, figure.height * 3 * fine), Image.BICUBIC), (40 * fine, 40 * fine))
    drawn = np.asarray(big.resize((W, H), Image.LANCZOS), float) > 128
    ink = ndimage.gaussian_filter(np.asarray(big, np.float32) / 255, 1.6)
    down, across = np.where(drawn)
    top, foot = down.min(), down.max()
    tall, middle = foot - top, ((across.min() + across.max()) / 2, (top + foot) / 2)

    parts = ndimage.label(ndimage.distance_transform_edt(~drawn) >= 7)[0]
    outside = parts == parts[2, 2]
    body = ndimage.binary_opening(ndimage.distance_transform_edt(~outside) >= 7, iterations=2) | drawn
    high = ndimage.gaussian_filter(np.maximum(pillow(body, 190, .12), pillow(body, 40, .045)), 6) * body
    high += .02 * ndimage.gaussian_filter(drawn.astype(float), 9)
    high = ndimage.gaussian_filter(high, 2)

    lines = Lines(.006)
    lay = pen(lines, high, tall, middle, 6)
    strokes(ink, fine, .0034 * tall, lay, .8, 8, .45, .55, rings=2)
    level_lines(drawn & (ndimage.distance_transform_edt(drawn) > 4), np.arange(top + 4, foot, 7.6), lay, 6, .9)
    level_lines(body & (ndimage.distance_transform_edt(~drawn) > 5), np.arange(top + 8.2, foot, 12), lay, 12, 0.)
    lines.all = lines.mirrored()
    return lines


# ---- statues and chess pieces ------------------------------------------------------------------------------------
# Cut into level lines that carry the fine relief and the shadows of the original.

def statue_mesh(path):
    """Opens a scan: its corners, which way they face, where they lie on its pictures, and its triangles."""
    import ufbx
    points, facing, spots, faces, base = [], [], [], [], 0
    for node in ufbx.load_file(str(path)).nodes:
        mesh = node.mesh
        if not mesh:
            continue
        read = lambda some: (np.array([tuple(v) for v in some.values], float), np.array(some.indices))
        (p, pi), (n, ni), (uv, ui) = read(mesh.vertex_position), read(mesh.vertex_normal), read(mesh.vertex_uv)
        world = np.array([[getattr(getattr(node.geometry_to_world, f'c{c}'), axis) for c in range(4)] for axis in 'xyz'])
        points.append((p @ world[:, :3].T + world[:, 3])[pi])
        facing.append((n @ np.linalg.inv(world[:, :3]))[ni])
        spots.append(uv[ui])
        faces.append(np.array([(f.index_begin, f.index_begin + k, f.index_begin + k + 1) for f in mesh.faces for k in range(1, f.num_indices - 1)]) + base)
        base += len(pi)
    return [np.concatenate(some) for some in (points, facing, spots, faces)]


def piece_mesh(path, name):
    """The same for one piece out of a glTF file."""
    file = json.loads(path.read_text())
    raw = (path.parent / file['buffers'][0]['uri']).read_bytes()

    def read(index):
        some = file['accessors'][index]
        view = file['bufferViews'][some['bufferView']]
        kind = {5126: '<f4', 5123: '<u2', 5125: '<u4', 5121: 'u1'}[some['componentType']]
        wide = {'SCALAR': 1, 'VEC2': 2, 'VEC3': 3, 'VEC4': 4}[some['type']]
        assert view.get('byteStride', np.dtype(kind).itemsize * wide) == np.dtype(kind).itemsize * wide
        return np.frombuffer(raw, kind, some['count'] * wide, view.get('byteOffset', 0) + some.get('byteOffset', 0)).reshape(-1, wide)

    part = next(mesh for mesh in file['meshes'] if mesh['name'] == name)['primitives'][0]
    p, n, uv = (read(part['attributes'][key]).astype(float) for key in ('POSITION', 'NORMAL', 'TEXCOORD_0'))
    return p, n, np.stack([uv[:, 0], 1 - uv[:, 1]], 1), read(part['indices']).reshape(-1, 3).astype(int)


def cover(points, facing, spots, faces, relief, shade, count):
    """A few million points all over it, each with its fine relief and with how open it is to the light."""
    from PIL import Image
    Image.MAX_IMAGE_PIXELS = None
    corner = lambda some, i: some[faces[:, i]]
    e1, e2 = corner(points, 1) - corner(points, 0), corner(points, 2) - corner(points, 0)
    d1, d2 = corner(spots, 1) - corner(spots, 0), corner(spots, 2) - corner(spots, 0)
    size = d1[:, 0] * d2[:, 1] - d2[:, 0] * d1[:, 1]
    size = np.where(np.abs(size) < 1e-14, 1e-14, size)[:, None]
    along, upward = (e1 * d2[:, 1:] - e2 * d1[:, 1:]) / size, (e2 * d1[:, :1] - e1 * d2[:, :1]) / size

    dice = np.random.default_rng(1)
    area = np.linalg.norm(np.cross(e1, e2), axis=1) / 2
    which = np.searchsorted(np.cumsum(area) / area.sum(), (np.arange(count) + dice.random(count)) / count).clip(0, len(faces) - 1)
    r = dice.random((count, 2))
    r[r.sum(1) > 1] = 1 - r[r.sum(1) > 1]
    share = np.stack([1 - r.sum(1), r[:, 0], r[:, 1]], 1)[:, :, None]
    mix = lambda some: (some[faces[which]] * share).sum(1)
    p, n, uv = mix(points), unit(mix(facing)), mix(spots)

    def look(picture):
        sheet = np.asarray(picture, float).reshape(picture.height, picture.width, -1) / 255
        x, y = (uv[:, 0] % 1) * picture.width - .5, (1 - uv[:, 1] % 1) * picture.height - .5
        x0, y0 = np.floor(x).astype(int), np.floor(y).astype(int)
        fx, fy = (x - x0)[:, None], (y - y0)[:, None]
        at = lambda i, j: sheet[np.clip(j, 0, picture.height - 1), np.clip(i, 0, picture.width - 1)]
        return (at(x0, y0) * (1 - fx) + at(x0 + 1, y0) * fx) * (1 - fy) + (at(x0, y0 + 1) * (1 - fx) + at(x0 + 1, y0 + 1) * fx) * fy

    lean = look(Image.open(relief).convert('RGB')) * 2 - 1
    shade = Image.open(shade)
    open_to_light = look(shade.getchannel('R') if shade.mode == 'RGB' else shade.convert('L'))[:, 0]
    t, b = along[which], upward[which]
    t = unit(t - (t * n).sum(1, keepdims=True) * n)
    b = unit(b - (b * n).sum(1, keepdims=True) * n - (b * t).sum(1, keepdims=True) * t)
    return p, unit(t * lean[:, :1] + b * lean[:, 1:2] + n * lean[:, 2:]), open_to_light


def weld(points, faces, slack=1e-6):
    """Joins the corners that sit on top of each other, so a line can run on from one face to the next."""
    grid = np.round(points / (np.ptp(points, axis=0).max() * slack)).astype(np.int64)
    _, first, where = np.unique(grid, axis=0, return_index=True, return_inverse=True)
    faces = where.reshape(-1)[faces]
    faces = faces[(faces[:, 0] != faces[:, 1]) & (faces[:, 1] != faces[:, 2]) & (faces[:, 0] != faces[:, 2])]
    return points[first].astype(float), faces


def cut(points, faces, field, levels):
    """The lines along which a surface crosses each level."""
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
        crossing = points[i] * (1 - t) + points[j] * t
        place, seen = {edge: k for k, edge in enumerate(edges)}, set()
        for start in [edge for edge in links if len(links[edge]) == 1] + list(links):  # open ends first
            if start in seen:
                continue
            run, now = [start], start
            seen.add(start)
            while ahead := [edge for edge in links[now] if edge not in seen]:
                now = ahead[0]
                seen.add(now)
                run.append(now)
            if len(run) > 2 and start in links[now]:
                run.append(start)
            if len(run) > 1:
                yield crossing[[place[edge] for edge in run]]


def engrave(mesh, relief, shade, count, gap, low=0., turn=0., fray=0.):
    """Level lines from this part of its height to the top, turned to face the page. The lower edge can crumble away."""
    from scipy.spatial import cKDTree
    p, n, open_to_light = cover(*mesh, relief, shade, count)
    points, faces = weld(mesh[0], mesh[3])
    a = np.radians(turn)
    turned = np.array([[np.cos(a), 0, np.sin(a)], [0, 1, 0], [-np.sin(a), 0, np.cos(a)]]).T
    foot, tall = points[:, 1].min(), np.ptp(points[:, 1])
    bottom, top = foot + low * tall, foot + tall
    points = points @ turned
    kept = points[points[:, 1] >= bottom]
    middle = np.array([(kept[:, 0].min() + kept[:, 0].max()) / 2, (bottom + top) / 2, (kept[:, 2].min() + kept[:, 2].max()) / 2])
    points, p = (points - middle) / (top - bottom), (p @ turned - middle) / (top - bottom)
    near = np.abs(p[:, 1]) < .52
    p, n, open_to_light = p[near], n[near] @ turned, open_to_light[near]

    lines = Lines(.0052)
    for run in cut(points, faces, points[:, 1], np.arange(-.5 + gap / 2, .5, gap)):
        lines.add(run, [0, 0, 1.], least=.012)
    at = np.concatenate([line[0] for line in lines.all])
    far, which = cKDTree(p).query(at, k=8)
    share = 1 / (far + 1e-4)
    share /= share.sum(1, keepdims=True)
    facing = unit((n[which] * share[:, :, None]).sum(1))
    ink = np.clip(1 - (open_to_light[which] * share).sum(1), 0, 1)
    cuts = np.cumsum([len(line[0]) for line in lines.all])[:-1]
    lines.all = [(*line, False) for line in zip(np.split(at, cuts), np.split(facing, cuts), np.split(ink, cuts))]
    if not fray:
        return lines

    whole, lines.all = lines.all, []
    for q, m, shades, both in whole:
        rough = .5 + .28 * np.sin(q[:, 0] * 31 + q[:, 1] * 17) + .22 * np.sin(q[:, 0] * 73 - q[:, 2] * 41 + q[:, 1] * 50 + 1.7)
        stays = (q[:, 1] + .5) / fray > rough * .95
        for part in np.split(np.arange(len(q)), np.flatnonzero(np.diff(stays.astype(int))) + 1):
            if stays[part[0]] and len(part) > 1:
                lines.all.append((q[part], m[part], shades[part], both))
    return lines


def statue(source, name, **how):
    folder = source / 'ThreeDScans' / name
    return engrave(statue_mesh(folder / f'{name}.fbx'), folder / f'{name}_normals.png', folder / f'{name}_occlusion.png', 2_500_000, **how)


def piece(source, name, pictures, **how):
    folder = source / 'ABeautifulGame'
    return engrave(piece_mesh(folder / 'ABeautifulGame.gltf', f'{name}_Shared'), folder / f'{pictures}_normal.jpg', folder / f'{pictures}_ORM.jpg', 1_500_000, **how)


FIGURES = {
    'cape': cape,
    'man': man,
    'pair': pair,
    'athena': lambda source: statue(source, 'Athena', gap=.0045, low=.55, fray=.14),
    'plato': lambda source: statue(source, 'Plato', gap=.0046, low=.1, fray=.1),
    'penelope': lambda source: statue(source, 'Penelope', gap=.0047, low=.33, fray=.12),
    'knight': lambda source: piece(source, 'Knight', 'Knight', gap=.0046, turn=-90),
    'king': lambda source: piece(source, 'King', 'King_white', gap=.0042),
    'queen': lambda source: piece(source, 'Queen', 'Queen_white', gap=.0042),
}


if __name__ == '__main__':
    name, source, target = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
    figure = FIGURES[name](source)
    count, bends = figure.write(target / f'{name}.bin')
    box = np.concatenate([line[0] for line in figure.all])
    print(json.dumps({'name': name, 'lines': count, 'bends': bends, 'length': round(figure.total()), 'kb': round((target / f'{name}.bin').stat().st_size / 1024),
                      'low': box.min(0).round(2).tolist(), 'high': box.max(0).round(2).tolist()}))
