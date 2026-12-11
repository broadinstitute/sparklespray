import time
from dataclasses import dataclass, field
from typing import Any, List, Dict, Tuple, Optional
import requests
from .spec import rewrite_argv_with_parameters
from .util import get_timestamp, random_string, url_join
from .model import (
    PersistentDiskMount,
    ExistingDiskMount,
    DiskMountT,
    MachineSpec,
    GCSBucketMount,
)
import json
from .io_helper import IO
from .hasher import CachingHashFunction, compute_dict_hash
from .errors import UserError

# sparkles' own vocabulary for provision_mode ("preemptible"/"normal"/"flex") predates
# sprinkles and doesn't match the sprinkles workpool.provisionMode enum (spot/normal/flex).
_PROVISION_MODE_TO_SPRINKLES = {
    "preemptible": "spot",
    "normal": "normal",
    "flex": "flex",
}

SPEC_HASH_LABEL = "job-spec-sha256"
JOB_SUMMARY_FILENAME = "job_summary.json"

@dataclass
class SprinklesJob:
    id : str
    name: str
    status : str
    labels: Dict[str, str] = field(default_factory=dict)

    @property
    def is_terminal_state(self) -> bool:
        return self.status in ["success", "error", "failed", "killed"]

class SprinklesClient:
    def __init__(self, base_url, api_key, io:IO, cache_db_path: str, cas_url_prefix:str, target_node_count:int, default_url_prefix:str):
        self.base_url = base_url
        self.api_key = api_key
        self.io = io
        self.hash_db = CachingHashFunction(cache_db_path)
        self.cas_url_prefix = cas_url_prefix
        self.target_node_count = target_node_count
        self.default_url_prefix = default_url_prefix
        # jobs found via their persistent job_summary.json, keyed by job id. Sprinkles only
        # keeps its own record of a job for ~1 week, so for these we must not ask sprinkles.
        self._completed_jobs: Dict[str, SprinklesJob] = {}

    def _get_completed_job_from_summary_file(self, name: str) -> Optional[SprinklesJob]:
        """Sprinkles writes resultPath/job_summary.json when a job completes successfully, and
        (unlike sprinkles' own record of the job, which expires after ~1 week) that file persists.
        If it exists the job is complete. Returns None if there's no such file."""
        summary_url = url_join(self.default_url_prefix, name, JOB_SUMMARY_FILENAME)
        content = self.io.get_as_str(summary_url, must=False)
        if content is None:
            return None

        job_summary = json.loads(content)
        job = SprinklesJob(
            id=job_summary["job_id"],
            name=job_summary["name"],
            status="success",
            labels={l["name"]: l["value"] for l in job_summary.get("labels", [])},
        )
        self._completed_jobs[job.id] = job
        return job

    def get_job_by_name(self, name) -> Optional[SprinklesJob]:
        # check for a completed job first, without contacting sprinkles
        completed_job = self._get_completed_job_from_summary_file(name)
        if completed_job is not None:
            return completed_job

        response = requests.get(
            f"{self.base_url}/api/v1/jobs",
            headers={"Authorization": f"Bearer {self.api_key}"},
        )
        response.raise_for_status()
        job_summaries = response.json()

        def is_hidden(job_summary):
            return any(
                (label["name"] == "hidden" and label["value"] == "true") 
                for label in job_summary.get("labels", [])
            ) or  job_summary.get("state") == "deleted"

        matches = [
            job_summary
            for job_summary in job_summaries
            if not is_hidden(job_summary) and job_summary["name"] == name
        ]

        if len(matches) == 0:
            return None
        
        if len(matches) > 1:
            raise ValueError(f"Multiple jobs found with name {name!r}")

        job_summary = matches[0]
        return SprinklesJob(
            id=job_summary["job_id"],
            name=job_summary["name"],
            status=job_summary["state"],
            labels={l["name"]: l["value"] for l in job_summary.get("labels", [])},
        )

    def _get_server_json(self, path: str):
        response = requests.get(
            f"{self.base_url}{path}",
            headers={"Authorization": f"Bearer {self.api_key}"},
            timeout=30,
        )
        response.raise_for_status()
        try:
            return response.json()
        except ValueError:
            return response.text

    def get_server_version(self):
        "Version information reported by the sprinkles server (GET /api/v1/version)."
        return self._get_server_json("/api/v1/version")

    def get_server_config(self):
        "Configuration reported by the sprinkles server (GET /api/v1/config)."
        return self._get_server_json("/api/v1/config")

    def get_job_by_id(self, id) -> SprinklesJob:
        if id in self._completed_jobs:
            return self._completed_jobs[id]

        response = requests.get(
            f"{self.base_url}/api/v1/job/{id}/summary",
            headers={"Authorization": f"Bearer {self.api_key}"},
        )
        response.raise_for_status()
        job_summary = response.json()

        return SprinklesJob(
            id=job_summary["job_id"],
            name=job_summary["name"],
            status=job_summary["state"],
        )

    def retry_job(self, job_id: str) -> None:
        "Ask the server to re-run any failed tasks of an existing job (successful tasks are left alone)."
        response = requests.post(
            f"{self.base_url}/api/v1/job/{job_id}/retry",
            headers={"Authorization": f"Bearer {self.api_key}"},
        )
        response.raise_for_status()

    def _stage_file(self, filename) -> str:
        if filename.startswith("gs://"):
            return filename

        h = self.hash_db.get_sha256(filename)
        dest_url = url_join(self.cas_url_prefix, h)
        print(f"Uploading {filename} to {dest_url}")
        self.io.put(filename, dest_url, skip_if_exists=True)

        return dest_url

    def _get_files_in_dir(self, dir_path: str) -> List[str]:
        import os
        result = []
        for root, dirs, files in os.walk(dir_path):
            rel_root = os.path.relpath(root, dir_path)
            for filename in files:
                if rel_root == ".":
                    result.append(filename)
                else:
                    result.append(os.path.join(rel_root, filename))
        return result

    def _expand_directories(self, uploads: List[Tuple[str, str]]) -> List[Tuple[str, str]]:
        import os
        result = []
        for source, destination in uploads:
            if source.startswith("gs://"):
                if self.io.exists(source):
                    # a single GCS file
                    result.append((source, destination))
                else:
                    # not a file -- see if it's actually a "directory" (a prefix
                    # with at least one object under it) and expand it
                    prefix = source.rstrip("/") + "/"
                    child_urls = self.io.get_child_keys(source)
                    assert len(child_urls) > 0, f"GCS path does not exist: {source}"
                    for child_url in child_urls:
                        assert child_url.startswith(prefix)
                        rel_path = child_url[len(prefix):]
                        result.append((child_url, os.path.join(destination, rel_path)))
            elif os.path.isdir(source):
                # a local directory
                for filename in self._get_files_in_dir(source):
                    result.append((os.path.join(source, filename), os.path.join(destination, filename)))
            else:
                # a single local file
                assert os.path.isfile(source), f"Local path does not exist: {source}"
                result.append((source, destination))
        return result

    def submit(self, name: str, command: List[str],
        params: List[Dict[str, str]],
        image: str,
        uploads: List[Tuple[str, str]],
        machine_type: str,
        project: str,
        region: str,
        boot_volume: PersistentDiskMount,
        max_preemptable_attempts_scale: int,
        mounts: List[DiskMountT],
        provision_mode: str,
        worker_linger: int,
        accelerators: List[str] = [],
        labels: Optional[Dict[str, str]] = None,
        retry: bool = False,
        result_include_patterns: Optional[List[str]] = None,
        result_exclude_patterns: Optional[List[str]] = None,
        ) -> SprinklesJob:

        # first check to see if this job already exists
        job = self.get_job_by_name(name)
        if job is not None and not retry:
            print("Skipping submission of new job: Found existing job with that name.")
            return job

        assert len(boot_volume.mount_options) == 0

        list_of_commands = rewrite_argv_with_parameters(command, params)

        uploads = self._expand_directories(uploads)

        files_to_localize = [
            dict(source=self._stage_file(source), destination=destination)
            for source, destination in uploads
        ]

        def _convert_empty_volume(mount: PersistentDiskMount) -> dict:
            assert len(mount.mount_options) == 0
            return dict(mountPoint=mount.path, type=mount.type, sizeInGB=mount.size_in_gb)

        def _convert_gcs_mount(mount: GCSBucketMount) -> dict:
            return dict(
                mountPath=mount.path,
                gcsPath=f"gs://{mount.remote_path}",
                mountOptions=mount.mount_options,
            )

        empty_volumes = []
        gcs_mounts = []
        for mount in mounts:
            if isinstance(mount, PersistentDiskMount):
                empty_volumes.append(_convert_empty_volume(mount))
            elif isinstance(mount, GCSBucketMount):
                gcs_mounts.append(_convert_gcs_mount(mount))
            else:
                raise UserError(
                    f"sprinkles does not support mounts of type {type(mount).__name__} "
                    f"(path={mount.path!r}); only persistent-disk (empty volume) and GCS bucket "
                    f"mounts are supported"
                )

        accelerator_counts: Dict[str, int] = {}
        for acc_type in accelerators:
            accelerator_counts[acc_type] = accelerator_counts.get(acc_type, 0) + 1
        accelerator_objects = [
            {"type": acc_type, "count": count}
            for acc_type, count in accelerator_counts.items()
        ]

        body: Dict[str, Any] = dict(
            name=name,
            resultPath=url_join(self.default_url_prefix, name),
            tasks=[
                dict(
                    image=image,
                    command=task_command,
                    destination=url_join(self.default_url_prefix, name, str(task_index)),
                )
                for task_index, task_command in enumerate(list_of_commands, start=1)
            ],
            workpool=dict(machineType=machine_type,
                          projectID=project,
                          region=region,
                          bootDiskSizeGb=boot_volume.size_in_gb,
                          bootDiskType=boot_volume.type,
                          emptyVolumes=empty_volumes,
                          gcsMounts=gcs_mounts,
                          lingerTimeSec=worker_linger,
                          maxPreemptibleWorkerAttempts=max_preemptable_attempts_scale*self.target_node_count,
                          maxWorkerCount=self.target_node_count,
                          accelerators=accelerator_objects,
                          provisionMode=_PROVISION_MODE_TO_SPRINKLES[provision_mode]),
            filesToLocalize=files_to_localize,
        )

        # Only sent when given, so that jobs which don't filter uploads keep the same
        # spec hash (and so remain retryable) as before these fields existed.
        if result_include_patterns:
            body["resultIncludePatterns"] = list(result_include_patterns)
        if result_exclude_patterns:
            body["resultExcludePatterns"] = list(result_exclude_patterns)

        # fingerprint of everything that determines what the job runs (files are
        # content-addressed, so the staged URLs capture their contents). Stored as a
        # label so a later --retry can verify the job hasn't changed.
        spec_hash = compute_dict_hash(body)
        all_labels = dict(labels or {})
        all_labels[SPEC_HASH_LABEL] = spec_hash
        body["labels"] = [dict(name=k, value=v) for k, v in all_labels.items()]

        if job is not None:
            # --retry and the job already exists
            previous_hash = job.labels.get(SPEC_HASH_LABEL)
            # nothing will be retried for a successful job, so don't insist on a hash match
            # if all we know about it is its job_summary.json (which may not carry labels)
            if previous_hash != spec_hash and not (
                job.status == "success" and previous_hash is None
            ):
                raise UserError(
                    f"Cannot --retry job {name!r}: its {SPEC_HASH_LABEL} ({previous_hash}) "
                    f"does not match the current job spec ({spec_hash}). The command, image, "
                    f"files or resources have changed (or the job was submitted by an older "
                    f"version that did not record a hash). Use a different --name to run it as a new job."
                )
            if job.status == "success":
                print(f"Job {name} already completed successfully. Nothing to retry.")
            elif job.is_terminal_state:
                print(f"Found existing job {name} in state {job.status!r} with an identical spec. Retrying failed tasks.")
                self.retry_job(job.id)
            else:
                print(f"Found existing job {name} in state {job.status!r}; it is still active, so not retrying.")
            return job

        print("Submitting job:", json.dumps(body, indent=3))
        response = requests.post(
            f"{self.base_url}/api/v1/job",
            json=body,
            headers={"Authorization": f"Bearer {self.api_key}"},
        )
        response.raise_for_status()
        result = response.json()
        job_id =  result["id"]
        job_url = f"{self.base_url}/jobs/{job_id}"
        print(f"Created job submission {job_id} ( {job_url} ) ")
        return SprinklesJob(id=result["id"], name=name, status="pending")


def wait_for_sprinkles_job(
    client: "SprinklesClient", job_id: str, timeout_sec: Optional[float] = None
) -> None:
    "Poll a sprinkles job until it reaches a terminal state, raising UserError if it did not succeed (or timed out)."
    start = time.time()
    announced_dashboard = False
    while True:
        job = client.get_job_by_id(job_id)
        if job.is_terminal_state:
            if job.status != "success":
                raise UserError(f"Job did not complete successfully. See {client.base_url}/jobs/{job_id} for details.")
            return
        if not announced_dashboard:
            # only worth pointing at if the job is still running (a job which already
            # finished, especially one found via its job_summary.json, may no longer be
            # in the dashboard)
            print(
                f"Job visible in sprinkles dashboard at:\n   {client.base_url}/jobs/{job_id}"
            )
            announced_dashboard = True
        if timeout_sec is not None and time.time() - start > timeout_sec:
            raise UserError(
                f"Timed out after {timeout_sec} seconds waiting for job {job_id} to complete"
            )
        time.sleep(5)

# mounts: List[DiskMountT] — PersistentDiskMount maps to workpool.emptyVolumes:
# [{mountPoint, type, sizeInGB}] (brand-new empty disks; mount_options has no equivalent field,
# so it must be empty) and GCSBucketMount maps to workpool.gcsMounts:
# [{mountPath, gcsPath, mountOptions}] (fuse-mounted GCS bucket). ExistingDiskMount (attach a
# named pre-existing disk) has no equivalent at all and is rejected with a UserError.

