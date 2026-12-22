from pathlib import Path

from globus_sdk import TransferClient

from orchestration.config import BeamlineConfig
from orchestration.globus import transfer, flows


class Config832(BeamlineConfig):
    def __init__(self) -> None:
        super().__init__(beamline_id="8.3.2")

    def _beam_specific_config(self) -> None:
        self.endpoints = transfer.build_endpoints(self.config)
        self.apps = transfer.build_apps(self.config)
        self.tc: TransferClient = transfer.init_transfer_client(self.apps["als_transfer"])
        self.flow_client = flows.get_flows_client()
        # Globus Endpoints
        self.spot832 = self.endpoints["spot832"]
        self.data832 = self.endpoints["data832"]
        self.data832_raw = self.endpoints["data832_raw"]
        self.data832_scratch = self.endpoints["data832_scratch"]
        self.nersc832 = self.endpoints["nersc832"]
        self.nersc_alsdev = self.endpoints["nersc_alsdev"]
        self.nersc832_alsdev_raw = self.endpoints["nersc832_alsdev_raw"]
        self.nersc832_alsdev_scratch = self.endpoints["nersc832_alsdev_scratch"]
        self.nersc832_alsdev_pscratch_raw = self.endpoints["nersc832_alsdev_pscratch_raw"]
        self.nersc832_alsdev_pscratch_scratch = self.endpoints["nersc832_alsdev_pscratch_scratch"]
        self.nersc832_alsdev_recon_scripts = self.endpoints["nersc832_alsdev_recon_scripts"]
        self.alcf832_raw = self.endpoints["alcf832_raw"]
        self.alcf832_scratch = self.endpoints["alcf832_scratch"]
        self.beegfs_raw = self.endpoints["bl832-beegfs-raw"]
        self.beegfs_processed = self.endpoints["bl832-beegfs-processed"]
        # Local mount point of the beegfs Globus collection
        self.beegfs_mount_path = Path(self.config["beegfs832"]["mount_path"])
        # SciCat
        self.scicat = self.config["scicat"]
        # MLflow
        self.mlflow = self.config["mlflow"]["amsc"]
        # NERSC resources
        self.nersc_resources = self.config["nersc_resources"]
        # NERSC HPC submission settings
        self.ghcr_images832 = self.config["ghcr_images832"]
        self.nersc_recon_settings = self.config["hpc_submission_settings832"]["nersc_reconstruction"]
        self.nersc_multiresolution_settings = self.config["hpc_submission_settings832"]["nersc_multiresolution"]
        self.nersc_segment_sam3_settings = self.config["hpc_submission_settings832"]["nersc_segmentation_sam3"]
        self.nersc_segment_dinov3_settings = self.config["hpc_submission_settings832"]["nersc_segmentation_dinov3"]
        self.nersc_combine_segmentation_settings = self.config["hpc_submission_settings832"]["nersc_combine_segmentations"]
        self.nersc_segment_dinov3_moon_settings = self.config["hpc_submission_settings832"]["nersc_segmentation_dinov3_moon"]
