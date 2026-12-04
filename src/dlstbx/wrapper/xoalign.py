from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

from cctbx.crystal import symmetry

import dlstbx.util.symlink
from dlstbx.util import ChainMapWithReplacement
from dlstbx.wrapper import Wrapper


class XOalignWrapper(Wrapper):
    _logger_name = "dlstbx.wrap.xoalign"

    def run(self):
        assert hasattr(self, "recwrap"), "No recipewrapper object found"

        params = ChainMapWithReplacement(
            self.recwrap.recipe_step["job_parameters"].get("ispyb_parameters", {}),
            self.recwrap.recipe_step["job_parameters"],
            substitutions=self.recwrap.environment,
        )

        if isinstance(params["experiment_file"], list):
            experiment_file = Path(params["experiment_file"][0])
        else:
            experiment_file = Path(params.get("experiment_file"))

        if not experiment_file.is_file():
            self.log.error(
                f"Input file {experiment_file} does not exist, could not run xoalign"
            )
            return False

        working_directory = Path(params["working_directory"])
        results_directory = Path(params["results_directory"])

        # Create working directory
        working_directory.mkdir(parents=True, exist_ok=True)

        symlink = params.get("create_symlink")
        if isinstance(symlink, list):
            symlink = symlink[0]
        if symlink:
            dlstbx.util.symlink.create_parent_symlink(working_directory, symlink)

        # XOalign takes the datum innermost axis first: phi,kappa|chi,omega.
        # Note that XOalign's help text and its log ("Relative zero position
        # (Datum)  Omega  Kappa  Phi") label the values as omega,kappa,phi, but
        # this is only a fixed label printed after the values in the order they
        # were given; ThreeAxisRotation2.setAngles applies them in reverse, so
        # the first value is used for phi and the last for omega.
        # XDS and Mosflm only model the scan axis (omega), so the orientation
        # they report is already referred to omega = 0, with the chi/kappa and
        # phi rotations still included. The datum omega must therefore be 0,
        # not the omega start of the data collection.
        chi = params.get("chi")
        kappa = params.get("kappa")
        phi = params.get("phi")
        if phi is None:
            phi = 0
        if kappa is not None:
            datum = f"-D {phi},{kappa},0"
        elif chi is not None:
            datum = f"-D {phi},{chi},0"
        else:
            datum = ""

        beamline = params["beamline"]
        subprocess_environment = os.environ.copy()
        subprocess_environment["XOALIGN_CALIB"] = (
            f"/dls_sw/{beamline}/etc/xoalign_config.py"
        )

        commands = [
            "XOalign.py",
            *([datum] if datum else []),
            experiment_file.as_posix(),
        ]

        self.log.info("command: %s", " ".join(commands))
        result = subprocess.run(
            commands,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=subprocess_environment,
            cwd=working_directory,
            text=True,
        )
        success = not result.returncode
        if success:
            self.log.info("XOalign successful")
        else:
            self.log.info(
                f"XOalign failed with returncode {result.returncode}",
            )
            self.log.debug(result.stdout)

        with open(working_directory / "XOalign.log", "w") as log_file:
            log_file.write(result.stdout)

        # XOalign does not read the space group from mosflm mat files and always
        # reports P1 for them, so take it from the SYMM line instead and leave it
        # blank if there isn't one
        is_mosflm = experiment_file.suffix.lower() == ".mat"
        mosflm_space_group = None
        if is_mosflm:
            for line in experiment_file.read_text().splitlines():
                if match := re.match(r"\s*SYMM\s+(.+?)\s*$", line):
                    mosflm_space_group = match.group(1)
                    break

        self.insertXOalignStrategies(result.stdout, is_mosflm, mosflm_space_group)

        results_directory.mkdir(parents=True, exist_ok=True)

        if symlink:
            dlstbx.util.symlink.create_parent_symlink(results_directory, symlink)

        # copy output files to result directory
        self.log.info(
            f"Copying results from {working_directory} to {results_directory}"
        )
        for path in working_directory.iterdir():
            if path.is_file() and not path.name.startswith("."):
                shutil.copy(path, results_directory)
        return success

    def insertXOalignStrategies(
        self, xoalign_log, is_mosflm=False, mosflm_space_group=None
    ):
        smargon = False
        found_solutions = False

        ispyb_command_list = []

        space_group_pattern = re.compile(
            r"Space group symbol:\s*(\S+),\s*Number:\s*(\d+),\s*Point Group:\s*(\S+)"
        )
        unit_cell_pattern = re.compile(
            r"Real cell:\s*(-?[\d.]+)\s+(-?[\d.]+)\s+(-?[\d.]+)\s+(-?[\d.]+)\s+(-?[\d.]+)\s+(-?[\d.]+)"
        )
        found_space_group = False
        found_unit_cell = False

        for line in xoalign_log.splitlines(True):
            if match := space_group_pattern.search(line):
                space_group_symbol = match.group(1)
                found_space_group = True

            if match := unit_cell_pattern.search(line):
                unit_cell = [float(uc_param) for uc_param in match.groups()]
                found_unit_cell = True

            if found_space_group and found_unit_cell:
                crystal_symmetry = symmetry(
                    unit_cell=unit_cell,
                    space_group_symbol=space_group_symbol,
                )

            if "Independent Solutions" in line:
                found_solutions = True
                if "SmarGon" in line:
                    smargon = True
                continue

            if not found_solutions:
                continue

            kappa = None
            chi = None
            phi = None
            tokens = line.split()
            if len(tokens) < 4:
                continue

            solution_id = int(tokens[0])
            angles = [float(t) for t in tokens[1:3]]
            if smargon:
                chi, phi = angles
            else:
                kappa, phi = angles
            settings_str = " ".join(tokens[3:]).replace("'", "")

            if kappa is not None and kappa < 0:
                continue  # only insert strategies with positive kappa
            if chi is not None and (chi < 0 or chi > 45):
                continue  # only insert strategies with 0 < chi > 45
            if phi < 0:
                phi += 360  # make phi always positive
            if kappa is not None:
                kappa = "%.2f" % kappa
            elif chi is not None:
                chi = "%.2f" % chi
            phi = "%.2f" % phi

            # Step 1: Store screeningOutput results, linked to the screeningId
            #         Keep the screeningOutputId
            d = {
                "program": "XOalign",
                "indexingsuccess": 1,
                "strategysuccess": 1,
                "alignmentsuccess": 1,
                "ispyb_command": "insert_screening_output",
                "screening_id": "$ispyb_screening_id",
                "store_result": f"ispyb_screening_output_id_{solution_id}",
            }
            ispyb_command_list.append(d)

            # Step 2: Store screeningOutputLattice results, linked to the screeningOutputId
            #         Keep the screeningOutputLatticeId
            d = {
                "ispyb_command": "insert_screening_output_lattice",
                "screening_output_id": f"$ispyb_screening_output_id_{solution_id}",
                "store_result": f"ispyb_screening_output_lattice_id_{solution_id}",
            }
            uc_params = crystal_symmetry.unit_cell().parameters()
            for i, p in enumerate(("a", "b", "c", "alpha", "beta", "gamma")):
                d["unitcell%s" % p] = uc_params[i]
            if is_mosflm:
                d["spacegroup"] = mosflm_space_group
            else:
                d["spacegroup"] = (
                    crystal_symmetry.space_group_info().type().lookup_symbol()
                )
            ispyb_command_list.append(d)

            # Step 3: Store screeningStrategy results, linked to the screeningOutputId
            #         Keep the screeningStrategyId
            d = {
                "program": "XOalign",
                "ispyb_command": "insert_screening_strategy",
                "screening_output_id": f"$ispyb_screening_output_id_{solution_id}",
                "store_result": f"ispyb_screening_strategy_id_{solution_id}",
            }
            ispyb_command_list.append(d)

            # Step 4: Store screeningStrategyWedge results, linked to the screeningStrategyId
            #         Keep the screeningStrategyWedgeId
            d = {
                "wedgenumber": 1,
                "phi": phi,
                "chi": chi,
                "comments": settings_str,
                "ispyb_command": "insert_screening_strategy_wedge",
                "screening_strategy_id": f"$ispyb_screening_strategy_id_{solution_id}",
                "store_result": f"ispyb_screening_strategy_wedge_id_{solution_id}",
            }
            ispyb_command_list.append(d)

        if ispyb_command_list:
            d = {
                "ispyb_command": "update_processing_status",
                "program_id": "$ispyb_autoprocprogram_id",
                "message": "Processing successful",
                "status": "success",
            }
            ispyb_command_list.append(d)
        else:
            d = {
                "ispyb_command": "update_processing_status",
                "program_id": "$ispyb_autoprocprogram_id",
                "message": "No achievable alignment within range of goniometer",
                "status": "failure",
            }
            ispyb_command_list.append(d)
            self.log.info("No achievable alignment within range of goniometer")

        self.log.debug("Sending %s", json.dumps(ispyb_command_list, indent=2))
        self.recwrap.send_to("ispyb", {"ispyb_command_list": ispyb_command_list})
        self.log.info("Sent %d commands to ISPyB", len(ispyb_command_list))
