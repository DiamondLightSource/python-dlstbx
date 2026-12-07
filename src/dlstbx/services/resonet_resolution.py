from __future__ import annotations

import datetime
import glob as glob_module
import os
import time
from typing import Optional

import dxtbx
import h5py
import numpy as np
import nxmx
import pydantic
from resonet.utils.predict_dxtbx import ImagePredictDxtbx
from tqdm import tqdm
from workflows.services.common_service import CommonService

from dlstbx.swmr import h5check
from dlstbx.util import ChainMapWithReplacement
from dlstbx.util.cuda_profiler import CudaProfiler
from dlstbx.util.xray_centering import Orientation


class GridInfo(pydantic.BaseModel):
    steps_x: int
    steps_y: int
    dx_mm: float
    dy_mm: float
    snaked: bool
    orientation: Orientation


def _normalise_raw(raw) -> np.ndarray:
    """Convert a raw detector frame to float32 photon counts with masked pixels < 0.

    Dectris Eiger images are stored as uint16 or uint32 depending on the
    bit_depth_image chosen by the detector for the collection.  Module gaps /
    masked pixels carry the sentinel 2**N - 1 and defective pixels 2**N - 2.
    These are mapped to -1 / -2 so that ResoNet's default mask (raw >= 0)
    excludes them, while genuine counts keep their full value (ResoNet clips
    high counts itself).  Signed integer data is assumed to come from dxtbx,
    which has already mapped the sentinels.
    """
    if isinstance(raw, tuple):
        raw = raw[0]
    if not isinstance(raw, np.ndarray):
        raw = raw.as_numpy_array()
    if np.issubdtype(raw.dtype, np.unsignedinteger):
        top = np.iinfo(raw.dtype).max
        out = raw.astype(np.float32)
        out[raw == top] = -1
        out[raw == top - 1] = -2
        return out
    return raw.astype(np.float32, copy=False)


class ResonetResolutionParameters(pydantic.BaseModel):
    glob_pattern: str
    max_proc: Optional[int] = None
    grid_info: Optional[GridInfo] = None
    seen_images: Optional[int] = None


class DLSResonetResolution(CommonService):
    """Runs resonet resolution (or multilattice) estimation on a batch of images."""

    _service_name = "DLS ResoNet Resolution"
    _logger_name = "dlstbx.services.resonet_resolution"

    def initializing(self):
        kind = self.config.storage.get("kind", "reso")
        gpu = self.config.storage.get("gpu", True)
        dev = "cuda:0" if gpu else "cpu"
        model_key = f"{kind}_model"
        arch_key = f"{kind}_arch"
        model_path = self.config.storage.get(model_key)
        arch = self.config.storage.get(arch_key, "res50")

        if not model_path:
            self.log.critical(
                "Required environment variable %r not set; cannot start service",
                model_key,
            )
            self._request_termination()
            return

        self.log.info(
            "Initialising %s predictor from %s (arch=%s, dev=%s)",
            kind,
            model_path,
            arch,
            dev,
        )
        self._predictor = ImagePredictDxtbx(
            **{"dev": dev, model_key: model_path, arch_key: arch}
        )
        self._predictor.quads = [-2]
        self._predictor.cache_raw_image = False
        self._kind = kind
        self._cuda_profiler = CudaProfiler(device=dev, track_memory=gpu)

        if kind == "reso":
            self.subscribe(
                "resonet.resolution",
                self.process,
            )
            self.log.info(
                "ResoNet resolution service initialised (model=%s, arch=%s, dev=%s)",
                model_path,
                arch,
                dev,
            )
        elif kind == "multi":
            self.subscribe(
                "resonet.multilattice",
                self.process,
            )
            self.log.info(
                "ResoNet multilattice service initialised (model=%s, arch=%s, dev=%s)",
                model_path,
                arch,
                dev,
            )
        else:
            raise ValueError(
                f"Unknown kind {kind} in configuration; must be 'reso' or 'multi'"
            )

    def load_image_from_file(self, image_file, target_frame=None):
        """Generator yielding (raw_image, frame_index) for each frame in an image file.

        target_frame: when set, seek directly to that 0-indexed frame and yield
            only that one frame.  Avoids reading preceding frames.
        """
        if not h5py.is_hdf5(image_file):
            paths = sorted(glob_module.glob(image_file))
            if target_frame is not None:
                if 0 <= target_frame < len(paths):
                    loader = dxtbx.load(paths[target_frame])
                    yield _normalise_raw(loader.get_raw_data()), target_frame
                return
            for frame_idx, path in enumerate(paths):
                loader = dxtbx.load(path)
                yield _normalise_raw(loader.get_raw_data()), frame_idx
            return
        if target_frame is not None:
            try:
                with h5py.File(image_file, mode="r", swmr=True) as f:
                    d = f["/entry/data/data"]
                    dataset_files, file_map = h5check.get_real_frames(f, d)
            except Exception:
                self.log.exception(f"Error reading {image_file}")
                return
            m, frame = file_map[target_frame]
            h5_data_file, dsetname = dataset_files[m]
            try:
                with h5py.File(h5_data_file, mode="r", swmr=True) as h5_file:
                    self.log.debug(f"Opening file {h5_data_file}")
                    dataset = h5_file[dsetname]
                    dataset.id.refresh()
                    raw_image = dataset[frame, ...]  # Slice your frame
                    yield _normalise_raw(raw_image), target_frame
                return
            except Exception:
                self.log.exception(f"Error reading {h5_data_file}")
                return
        with h5py.File(image_file, swmr=True) as f:
            nxmx_obj = nxmx.NXmx(f)
            nxsample = nxmx_obj.entries[0].samples[0]
            dependency_chain = nxmx.get_dependency_chain(nxsample.depends_on)
            scan_axis = None
            for t in dependency_chain:
                if (
                    t.transformation_type == "rotation"
                    and len(t) > 1
                    and not np.all(t[()] == t[0])
                ):
                    scan_axis = t
                    break
            if scan_axis is None:
                for t in dependency_chain:
                    if len(t) > 1 and not np.all(t[()] == t[0]):
                        scan_axis = t
                        break
            if scan_axis is None:
                scan_axis = nxsample.depends_on
            num_images = len(scan_axis)
        # Use the dxtbx format class, which reads bit_depth_image /
        # bit_depth_readout and maps Eiger sentinels (and supports uint32).
        loader = dxtbx.load(image_file)
        for frame_idx in tqdm(range(num_images), unit=" images"):
            yield _normalise_raw(loader.get_raw_data(frame_idx)), frame_idx

    def eat_images(self, glob_s, max_proc=None, seen_images=None):
        """Process images matching glob_s.

        Returns a tuple of (results, n_found) where results is a list of dicts
        containing per-frame resolution or multilattice probability estimates.

        seen_images: when set (supplied by the DLSFilewatcher "every" channel as
            imageNumber, 1-indexed), processes ONLY the frame at index
            seen_images - 1.  This enables work distribution across multiple
            DLSResonetResolution instances: the broker round-robins "every"
            messages between instances on the validation queue, and each
            instance processes exactly the one frame its message identifies.
        """
        t_wall_start = time.time()
        fnames = sorted(glob_module.glob(glob_s))
        n_found = len(fnames)
        self.log.info("Found %d images matching %s", n_found, glob_s)

        t_reads = []
        seen = 0

        for i_f, f in enumerate(fnames):
            if max_proc is not None and i_f >= max_proc:
                break

            try:
                loader = dxtbx.load(f)
                det = loader.get_detector()
                beam = loader.get_beam()
            except Exception as e:
                self.log.warning("Could not open %s: %s", f, e)
                continue

            if len(det) > 1:
                self.log.warning("Skipping %s: multi-panel detectors not supported", f)
                continue

            self._predictor.pixsize_mm = det[0].get_pixel_size()[0]
            self._predictor.detdist_mm = abs(det[0].get_distance())
            self._predictor.wavelen_Angstrom = beam.get_wavelength()
            beam_x, beam_y = det[0].get_beam_centre_px(beam.get_unit_s0())
            xdim, ydim = det[0].get_image_size()

            bx = min(max(int(round(beam_x)), 0), xdim)
            by = min(max(int(round(beam_y)), 0), ydim)

            valid_quads = []
            pred_xdim = xdim
            for ds in [4, 2]:
                n = 512 * ds
                candidate = [
                    q
                    for q, (dx, dy) in [
                        (0, (-n, -n)),
                        (1, (n, -n)),
                        (2, (-n, n)),
                        (3, (n, n)),
                    ]
                    if 0 <= bx + dx <= xdim and 0 <= by + dy <= ydim
                ]
                if candidate:
                    valid_quads = candidate
                    if ds == 2 and xdim != 2463:
                        pred_xdim = 2463
                    break

            if not valid_quads:
                self.log.warning(
                    "No valid quads for %s (beam=(%d,%d), img=%dx%d); skipping file",
                    f,
                    bx,
                    by,
                    xdim,
                    ydim,
                )
                continue

            self._predictor.xdim = pred_xdim
            self._predictor.ydim = ydim
            self._predictor._set_geom_tensor()
            self._predictor.cent = float(bx), float(by)
            self._predictor.quads = valid_quads[:2]

            # Rebuild the default mask from this file's own sentinels rather
            # than reusing one cached from an earlier dataset.
            self._predictor._default_mask = None

            frame_count = 0
            target_frame = seen_images - 1 if seen_images is not None else None
            t = time.time()
            for raw_image, frame_idx in self.load_image_from_file(
                f, target_frame=target_frame
            ):
                t_reads.append(time.time() - t)
                if max_proc is not None and frame_count >= max_proc:
                    break

                # plot_detector_image(
                #    raw_image,
                #    f"/tmp/frame_{frame_idx:04d}.png",
                #    title=f"{os.path.basename(f)} frame {frame_idx}",
                # )

                self._predictor._set_pixel_tensor(raw_image)
                if self._kind == "reso":
                    with self._cuda_profiler.record():
                        d = self._predictor.detect_resolution()
                        # q_val = 1000.0 / float(d) ** 2 if d > 0 else 0
                    result = {
                        "file": f,
                        "frame": frame_idx,
                        "binPopCutOffMethod2Res": round(float(d), 4),
                        # "dozor_score": round(q_val),
                    }
                    self.log.debug(
                        "%s [%d]  resolution=%.3f Å  (%d/%d)",
                        os.path.basename(f),
                        frame_idx,
                        d,
                        i_f + 1,
                        n_found,
                    )
                    yield result, n_found
                elif self._kind == "multi":
                    with self._cuda_profiler.record():
                        pval = self._predictor.detect_multilattice_scattering(
                            binary=False
                        )
                    result = {
                        "file": f,
                        "frame": frame_idx,
                        # "multilattice_probability": round(float(pval), 4),
                        "dozor_score": round(float(pval), 4),
                    }
                    self.log.debug(
                        "%s [%d]  multilattice_probability=%.4f  (%d/%d)",
                        os.path.basename(f),
                        frame_idx,
                        pval,
                        i_f + 1,
                        n_found,
                    )
                    yield result, n_found
                else:
                    raise ValueError(f"Unknown kind {self._kind!r}; cannot process")
                seen += 1
                frame_count += 1
                t = time.time()

        if t_reads:
            t_wall_end = time.time()
            wall_s = t_wall_end - t_wall_start
            ts_fmt = "%Y-%m-%d %H:%M:%S.%f"
            start_str = datetime.datetime.fromtimestamp(t_wall_start).strftime(ts_fmt)[
                :-3
            ]
            end_str = datetime.datetime.fromtimestamp(t_wall_end).strftime(ts_fmt)[:-3]
            infer_median = self._cuda_profiler.median_ms or 0.0
            last = (
                self._cuda_profiler.results[-1] if self._cuda_profiler.results else None
            )
            mem_msg = (
                f", GPU reserved={last.mem_reserved_mb:.0f} MB"
                if last and last.mem_reserved_mb is not None
                else ""
            )
            self.log.info(
                "Done. Processed %d shots in %.3f s wall (start=%s, end=%s). "
                "Median read=%.4f ms, inference=%.4f ms%s",
                seen,
                wall_s,
                start_str,
                end_str,
                float(np.median(t_reads)) * 1e3,
                infer_median,
                mem_msg,
            )
        return

    def process(self, rw, header, message):
        msg = message if isinstance(message, dict) else {}
        # imageNumber is a top-level field injected by DLSFilewatcher on its
        # "every" output channel; map it to seen_images so eat_images() can cap
        # HDF5 frame iteration to only the frames written so far in SWMR mode.
        seen_images = msg.get("file-number")
        parameters = ChainMapWithReplacement(
            msg.get("parameters", {}),
            rw.recipe_step.get("parameters", {}),
            substitutions=rw.environment,
        )
        try:
            payload = ResonetResolutionParameters(
                **parameters,
                **({"seen_images": seen_images} if seen_images is not None else {}),
            )
        except pydantic.ValidationError as e:
            self.log.error("Invalid parameters for resonet.resolution: %s", e)
            txn = rw.transport.transaction_begin(subscription_id=header["subscription"])
            rw.transport.nack(header, transaction=txn)
            rw.transport.transaction_commit(txn)
            return

        results_messages = []
        try:
            for result, n_found in self.eat_images(
                payload.glob_pattern, payload.max_proc, payload.seen_images
            ):
                result_message = {
                    "glob_pattern": payload.glob_pattern,
                    "n_found": n_found,
                }
                result_message.update(result)
                for key in (x for x in message if x.startswith("file")):
                    result_message[key] = message[key]
                results_messages.append(result_message)
        except Exception as e:
            self.log.error("Unexpected error in eat_images: %s", e, exc_info=True)
            txn = rw.transport.transaction_begin(subscription_id=header["subscription"])
            rw.transport.nack(header, transaction=txn)
            rw.transport.transaction_commit(txn)
            return

        # if payload.grid_info and results:
        #    glob_s = payload.glob_pattern
        #    if "*" in glob_s or "?" in glob_s:
        #        plot_path = os.path.join(os.path.dirname(glob_s), "resonet_grid.png")
        #    else:
        #        plot_path = os.path.splitext(glob_s)[0] + "_resonet_grid.png"
        #    try:
        #        plot_resolution_grid(results, payload.grid_info, self._kind, plot_path)
        #    except Exception as e:
        #        self.log.warning("Could not save resolution grid plot: %s", e)

        txn = rw.transport.transaction_begin(subscription_id=header["subscription"])
        rw.transport.ack(header, transaction=txn)
        for i, res in enumerate(results_messages):
            res["imageNumber"] = (
                seen_images if seen_images is not None else i + 1
            )  # 1-indexed for compatibility with DLSFilewatcher "every" messages
            rw.send(res, transaction=txn)
        rw.transport.transaction_commit(txn)
