from __future__ import annotations

import tempfile
from pathlib import Path
from typing import NamedTuple

import gemmi
import molviewspec as mvs

ANOM_COLOUR = "#da21fa"
FOFC_COLOUR = "#2f78d7"
ANOM_ISOVALUE = 3
FOFC_ISOVALUE = 1.5
ANOM_RADIUS = 3  # Å, radius of anomalous map cropped around each peak
FOFC_RADIUS = 6  # Å, radius of 2FO-FC map cropped around each peak
NEAREST_ATOM_RADIUS = 5  # Å, max peak to atom distance for showing interactions

# CCP4 map header word numbers (1-based, as in the CCP4 format spec)
CCP4_DMIN, CCP4_DMAX, CCP4_DMEAN, CCP4_RMS = 20, 21, 22, 55


class Peak(NamedTuple):
    name: str
    x: float
    y: float
    z: float
    height: float

    @property
    def xyz(self) -> list[float]:
        return [self.x, self.y, self.z]


def parse_anode(anode_log: Path, cell: gemmi.UnitCell, cutoff_sigma: float):
    lines = anode_log.read_text().splitlines()
    try:
        start = next(
            i + 4  # peak table starts 4 lines after the heading
            for i, line in enumerate(lines)
            if "Strongest unique anomalous peaks" in line
        )
    except StopIteration:
        raise ValueError("Couldn't find 'Strongest unique anomalous peaks' in file")

    peaks = []
    for line in lines[start:]:
        parts = line.split()
        if not parts:
            break  # stop at first empty line
        height = float(parts[4])
        if height < cutoff_sigma:
            break
        pos = cell.orthogonalize(gemmi.Fractional(*map(float, parts[1:4])))
        peaks.append(Peak(parts[0], pos.x, pos.y, pos.z, height))
    return peaks


def crop_map(
    ccp4: gemmi.Ccp4Map, centre: gemmi.Position, radius: float, tmpfile: Path
) -> bytes:
    """Return a CCP4 map, masked to a sphere of the given radius around centre"""
    mask = ccp4.grid.clone()
    mask.fill(0.0)
    mask.set_points_around(centre, radius, 1.0, use_pbc=True)  # spherical mask in Å

    cropped = gemmi.Ccp4Map()
    cropped.grid = ccp4.grid.clone()
    cropped.grid.array[:] *= mask.array
    cropped.update_ccp4_header(update_stats=False)
    # Keep the full map's DMIN, DMAX, DMEAN and RMS, as the viewer contours
    # relative to these and the masked map is mostly zeros
    for word in (CCP4_DMIN, CCP4_DMAX, CCP4_DMEAN, CCP4_RMS):
        cropped.set_header_float(word, ccp4.header_float(word))

    cell = ccp4.grid.unit_cell
    dl = gemmi.Position(radius, radius, radius)  # box d/2
    box = gemmi.FractionalBox()
    box.extend(cell.fractionalize(centre - dl))
    box.extend(cell.fractionalize(centre + dl))
    cropped.set_extent(box)
    cropped.write_ccp4_map(str(tmpfile))
    return tmpfile.read_bytes()


def find_camera_pos(structure: gemmi.Structure):
    atoms = [cra.atom for cra in structure[0].all()]
    a, b, c, d = gemmi.find_best_plane(atoms)
    # Target the centroid of the atoms, viewed along the best plane normal
    targetp = gemmi.Position(0, 0, 0)
    for atom in atoms:
        targetp += atom.pos
    targetp /= len(atoms)
    camera_pos = targetp - (120 * gemmi.Position(a, b, c))
    return targetp.tolist(), camera_pos.tolist()


def add_structure(builder: mvs.Builder):
    structure = builder.download(url="pdb").parse(format="pdb").model_structure()
    structure.component(selector="polymer").representation(
        type="surface", size_factor=0.9
    ).opacity(opacity=0.2).color(color="#AABDF1")
    structure.component(selector="polymer").representation().opacity(
        opacity=0.25
    ).color(custom={"molstar_color_theme_name": "chain_id"})
    structure.component(selector="ligand").representation(type="ball_and_stick").color(
        custom={"molstar_color_theme_name": "element-symbol"}
    )
    structure.component(selector="ligand").representation(type="surface").opacity(
        opacity=0.1
    ).color(custom={"molstar_color_theme_name": "element-symbol"})
    return structure


def add_peak_markers(
    builder: mvs.Builder,
    peaks: list[Peak],
    label_size: float,
    focus_peak_num: int | None = None,
):
    for peak_num, peak in enumerate(peaks, start=1):
        marker = (
            builder.primitives(opacity=0.1)
            .sphere(
                center=peak.xyz,
                radius=1,
                color=ANOM_COLOUR,
                tooltip=f"peak {peak_num}",
            )
            .label(position=peak.xyz, text=f"{peak_num}", label_size=label_size)
        )
        if peak_num == focus_peak_num:
            # Centre on the peak itself, not on any nearby model atoms
            marker.focus(radius=FOFC_RADIUS)


def add_isosurface(
    builder: mvs.Builder, url: str, isovalue: float, colour: str
) -> None:
    builder.download(url=url).parse(format="map").volume().representation(
        type="isosurface",
        relative_isovalue=isovalue,
        show_wireframe=True,
        show_faces=False,
    ).color(color=colour).opacity(opacity=0.25)


def gen_html_anode(results_directory: str | Path, cutoff_sigma: float):
    results_directory = Path(results_directory)
    pdb_file = results_directory / "final.pdb"
    mtz_file = results_directory / "final.mtz"
    anode_map = results_directory / "anode.map"
    anode_log = results_directory / "anode.lsa"

    st = gemmi.read_structure(str(pdb_file))
    peaks = parse_anode(anode_log, st.cell, cutoff_sigma)

    anom_ccp4 = gemmi.read_ccp4_map(str(anode_map), setup=True)
    fofc_ccp4 = gemmi.Ccp4Map()
    fofc_ccp4.grid = gemmi.read_mtz_file(str(mtz_file)).transform_f_phi_to_map(
        "FWT", "PHWT", sample_rate=3
    )
    fofc_ccp4.update_ccp4_header()

    data_dict: dict[str, str | bytes] = {"pdb": pdb_file.read_text()}
    with tempfile.TemporaryDirectory() as tmpdir:
        tmpfile = Path(tmpdir) / "cropped.map"
        for peak_num, peak in enumerate(peaks, start=1):
            centre = gemmi.Position(*peak.xyz)
            data_dict[f"map{peak_num}"] = crop_map(
                anom_ccp4, centre, ANOM_RADIUS, tmpfile
            )
            data_dict[f"fmap{peak_num}"] = crop_map(
                fofc_ccp4, centre, FOFC_RADIUS, tmpfile
            )

    snapshot_list = []

    # Main page
    builder = mvs.create_builder()
    add_structure(builder)
    add_peak_markers(builder, peaks, label_size=5)
    for peak_num in range(1, len(peaks) + 1):
        add_isosurface(builder, f"map{peak_num}", ANOM_ISOVALUE, ANOM_COLOUR)
    targetp, camerap = find_camera_pos(st)
    builder.camera(position=camerap, target=targetp, up=[0, 0, 1])
    snapshot_list.append(
        builder.get_snapshot(
            title="Main View",
            description=f"## Anode Results: \n ### Summary \n - Anomalous difference map shown at {ANOM_ISOVALUE}σ, magenta for the top {len(peaks)} sites listed in 'anode.lsa'",
            transition_duration_ms=700,
            linger_duration_ms=5000,
            key="Main",
        )
    )

    # Individual peak pages
    ns = gemmi.NeighborSearch(st[0], st.cell, NEAREST_ATOM_RADIUS).populate(
        include_h=False
    )
    for peak_num, peak in enumerate(peaks, start=1):
        builder = mvs.create_builder()
        structure = add_structure(builder)
        add_peak_markers(builder, peaks, label_size=2, focus_peak_num=peak_num)

        # Show interactions of the atom nearest the peak, if one is close enough
        mark = ns.find_nearest_atom(
            gemmi.Position(*peak.xyz), radius=NEAREST_ATOM_RADIUS
        )
        if mark is None:
            nearest_note = f"\n - No model atom within {NEAREST_ATOM_RADIUS} Å"
        else:
            nearest_note = ""
            structure.component(
                selector=mvs.ComponentExpression(
                    atom_id=mark.to_cra(st[0]).atom.serial
                ),
                custom={
                    "molstar_show_non_covalent_interactions": True,
                    "molstar_non_covalent_interactions_radius_ang": 5.0,
                },
            )

        for n in range(1, len(peaks) + 1):
            add_isosurface(builder, f"map{n}", ANOM_ISOVALUE, ANOM_COLOUR)
            add_isosurface(builder, f"fmap{n}", FOFC_ISOVALUE, FOFC_COLOUR)

        snapshot_list.append(
            builder.get_snapshot(
                title=f"Site {peak_num}",
                description=f"## Anode Results: \n ### Site {peak_num} \n - Displaying unique anomalous peak {peak.name}, height {peak.height} σ \n - Anomalous difference map {ANOM_ISOVALUE}σ, magenta \n - 2FO-FC at {FOFC_ISOVALUE}σ, blue {nearest_note}\n \n [Back to Main Summary Page](#Main)",
                transition_duration_ms=700,
                linger_duration_ms=5000,
                key=f"site{peak_num}",
            )
        )

    states = mvs.States(
        snapshots=snapshot_list, metadata=mvs.GlobalMetadata(description="anode")
    )
    html = mvs.molstar_widgets.molstar_html(states, data=data_dict, ui="stories")
    (results_directory / "anode.html").write_text(html)
