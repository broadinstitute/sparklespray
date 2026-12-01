import google.cloud.batch_v1alpha.types as batch
from pydantic import BaseModel
from typing import List, Dict
import time
from google.cloud.batch_v1alpha.services.batch_service import BatchServiceClient
from google.cloud.compute_v1.services.instances import InstancesClient
import google.cloud.compute_v1.types as compute
from google.cloud import datastore

from google.api_core.exceptions import NotFound, DeadlineExceeded

from .gcp_utils import normalize_label, make_unique_label, validate_label
from .model import GCSBucketMount
from .node_req_store import (
    NodeReq,
    NODE_REQ_COMPLETE,
    NODE_REQ_FAILED,
    NODE_REQ_SUBMITTED,
    NODE_REQ_STAGING,
    NODE_REQ_RUNNING,
    NODE_REQ_CLASS_NORMAL,
    NODE_REQ_CLASS_PREEMPTIVE,
)
from .gcp_utils import normalize_label, make_unique_label, validate_label

import json
import dataclasses


class Runnable(BaseModel):
    image: str
    command: List[str]


class Disk(BaseModel):
    # Device name that the guest operating system will see.
    name: str
    size_gb: int
    # Disk type as shown in gcloud compute disk-types list. For example, local SSD uses type "local-ssd". Persistent disks and boot disks use "pd-balanced", "pd-extreme", "pd-ssd" or "pd-standard".
    type: str
    # The mount path for the volume, e.g. /mnt/disks/share.
    mount_path: str


class JobSpec(BaseModel):
    task_count: str

    runnables: List[Runnable]  # normal workers

    machine_type: str
    preemptible: bool
    # Each location can be a region or a zone. Only one region or multiple zones in one region is supported now. For example, ["regions/us-central1"] allow VMs in any zones in region us-central1. ["zones/us-central1-a", "zones/us-central1-c"] only allow VMs in zones us-central1-a and us-central1-c.
    locations: List[str]
    # The tags identify valid sources or targets for network firewalls.
    monitor_port: int
    network_tags: List[str]

    # Custom labels to apply to the job and all the Compute Engine resources that both are created by this allocation policy and support labels.
    # labels: Dict[str, str]
    sparkles_job: str
    sparkles_cluster: str
    sparkles_timestamp: str

    boot_disk: Disk
    disks: List[Disk]

    service_account_email: str
    scopes: List[str]
    # project: str
    # location: str
    gcs_bucket_mounts: List[GCSBucketMount] = dataclasses.field(default_factory=list)
    # GPU accelerator types to attach (e.g. ["nvidia-tesla-t4", "nvidia-tesla-t4"] for two T4s)
    accelerators: List[str] = dataclasses.field(default_factory=list)
    # VM provisioning strategy: "normal" (always standard), "preemptible" (spot/standard
    # mixing driven by the `preemptible` field below), or "flex" (DWS Flex Start)
    provision_mode: str = "preemptible"


def _create_volumes(disks: List[Disk], gcs_bucket_mounts: List[GCSBucketMount]):
    volumes = []
    for disk in disks:
        volumes.append(batch.Volume(mount_path=disk.mount_path, device_name=disk.name))
    for gcs_bucket_mount in gcs_bucket_mounts:
        # always make sure to mount buckets as read-only for a variety of reasons
        mount_options = ["-o", "ro"] + gcs_bucket_mount.mount_options
        volumes.append(
            batch.Volume(
                mount_path=gcs_bucket_mount.path,
                mount_options=mount_options,
                gcs=batch.GCS(remote_path=gcs_bucket_mount.remote_path),
            )
        )
    return volumes


def _create_runnables(
    runnables: List[Runnable], disks: List[Disk], monitor_port: int, use_gpu: bool = False
):
    gpu_options = " --gpus all" if use_gpu else ""
    return [
        batch.Runnable(
            container=batch.Runnable.Container(
                image_uri=runnable.image,
                commands=runnable.command,
                volumes=[f"{disk.mount_path}:{disk.mount_path}" for disk in disks],
                options=f"-p {monitor_port}:{monitor_port} -u 0{gpu_options}",
            ),
        )
        for runnable in runnables
    ]


def _create_disks(disks: List[Disk]):
    return [
        batch.AllocationPolicy.AttachedDisk(
            device_name=disk.name,
            new_disk=batch.AllocationPolicy.Disk(type=disk.type, size_gb=disk.size_gb),
        )
        for disk in disks
    ]


def _create_parent_id(project, location):
    return f"projects/{project}/locations/{location}"


# Machine type prefixes whose instances always have GPUs pre-attached (A and G series)
_GPU_MACHINE_PREFIXES = ("a2-", "a3-", "a4-", "g2-", "g4-")


def _machine_type_has_gpu(machine_type: str) -> bool:
    return any(machine_type.startswith(p) for p in _GPU_MACHINE_PREFIXES)


def create_batch_job_from_job_spec(
    project: str,
    location: str,
    job_spec: JobSpec,
    worker_count: int,
    max_retry_count: int,
):
    use_gpu = len(job_spec.accelerators) > 0 or _machine_type_has_gpu(job_spec.machine_type)

    # Group accelerator strings by type and sum counts
    accelerator_counts: Dict[str, int] = {}
    for acc_type in job_spec.accelerators:
        accelerator_counts[acc_type] = accelerator_counts.get(acc_type, 0) + 1
    batch_accelerators = [
        batch.AllocationPolicy.Accelerator(type_=acc_type, count=count)
        for acc_type, count in accelerator_counts.items()
    ]

    # batch api only supports a single group at this time
    # BATCH_TASK_INDEX
    task_groups = [
        batch.TaskGroup(
            task_count=worker_count,
            task_count_per_node="1",
            task_spec=batch.TaskSpec(
                runnables=_create_runnables(
                    job_spec.runnables, job_spec.disks, job_spec.monitor_port, use_gpu=use_gpu
                ),
                volumes=_create_volumes(job_spec.disks, job_spec.gcs_bucket_mounts),
            ),
            # max_retry_count=max_retry_count,
            # lifecycle_policies=batch.LifecyclePolicy(action=batch.LifecyclePolicy.Action.RETRY_TASK,
            #                                          action_condition=batch.LifecyclePolicy.ActionCondition(exit_codes=[50001]))
        )
    ]

    # GPU driver installation requires the batch-debian image; non-GPU jobs use batch-cos
    boot_disk_image = "batch-debian" if use_gpu else "batch-cos"

    if job_spec.provision_mode == "flex":
        provisioning_model = batch.AllocationPolicy.ProvisioningModel.FLEX_START
        reservation = "NO_RESERVATION"
    elif job_spec.provision_mode == "normal":
        provisioning_model = batch.AllocationPolicy.ProvisioningModel.STANDARD
        reservation = ""
    else:  # "preemptible" -- preserve the existing dynamic spot/standard mixing
        provisioning_model = (
            batch.AllocationPolicy.ProvisioningModel.SPOT
            if job_spec.preemptible
            else batch.AllocationPolicy.ProvisioningModel.STANDARD
        )
        reservation = ""

    instance_policy = batch.AllocationPolicy.InstancePolicy(
        machine_type=job_spec.machine_type,
        provisioning_model=provisioning_model,
        reservation=reservation,
        boot_disk=batch.AllocationPolicy.Disk(
            type=job_spec.boot_disk.type,
            size_gb=job_spec.boot_disk.size_gb,
            image=boot_disk_image,
        ),
        disks=_create_disks(job_spec.disks),
        accelerators=batch_accelerators,
    )

    job = batch.Job(
        task_groups=task_groups,
        allocation_policy=batch.AllocationPolicy(
            location=batch.AllocationPolicy.LocationPolicy(
                allowed_locations=job_spec.locations
            ),
            service_account=batch.ServiceAccount(
                email=job_spec.service_account_email, scopes=job_spec.scopes
            ),
            instances=[
                batch.AllocationPolicy.InstancePolicyOrTemplate(
                    policy=instance_policy,
                    install_gpu_drivers=use_gpu,
                )
            ],
            tags=job_spec.network_tags,
        ),
        logs_policy=batch.LogsPolicy(destination="CLOUD_LOGGING"),
        labels={
            "sparkles-job": normalize_label(job_spec.sparkles_job),
            "sparkles-cluster": job_spec.sparkles_cluster,
            # "sparkles-timestamp": self.sparkles_timestamp
        },
    )

    return batch.CreateJobRequest(
        parent=f"projects/{project}/locations/{location}",
        job_id=make_unique_label(f"sparkles-{normalize_label(job_spec.sparkles_job)}"),
        job=job,
    )


class Event(BaseModel):
    description: str
    timestamp: float


def to_node_reqs(job: batch.Job):
    # convert batch API states to the slightly simpler set that sparkles is using

    # PENDING (1):
    #     The Task is created and waiting for
    #     resources.
    # ASSIGNED (2):
    #     The Task is assigned to at least one VM.
    # RUNNING (3):
    #     The Task is running.
    # FAILED (4):
    #     The Task has failed.
    # SUCCEEDED (5):
    #     The Task has succeeded.
    # UNEXECUTED (6):
    #     The Task has not been executed when the Job
    #     finishes.
    assert len(job.task_groups) == 1
    task_group = job.task_groups[0]
    tasks_accounted_for = 0
    # if task_group.task_count != len(tasks):
    #     breakpoint()

    job_id = job.labels["sparkles-job"]
    cluster_id = job.labels["sparkles-cluster"]

    assert len(job.allocation_policy.instances) == 1
    pm = job.allocation_policy.instances[0].policy.provisioning_model
    if pm == batch.AllocationPolicy.ProvisioningModel.SPOT:
        node_class = NODE_REQ_CLASS_PREEMPTIVE
    else:
        assert pm in (
            batch.AllocationPolicy.ProvisioningModel.STANDARD,
            batch.AllocationPolicy.ProvisioningModel.FLEX_START,
        )
        node_class = NODE_REQ_CLASS_NORMAL

    node_reqs = []
    # breakpoint()
    for status_task_group in dict(job.status.task_groups).values():
        for task_state, task_state_count in status_task_group.counts.items():
            if task_state in [batch.TaskStatus.State.PENDING.name]:
                state = NODE_REQ_SUBMITTED
            elif task_state in [batch.TaskStatus.State.ASSIGNED.name]:
                state = NODE_REQ_STAGING
            elif task_state in [batch.TaskStatus.State.RUNNING.name]:
                state = NODE_REQ_RUNNING
            elif task_state in [batch.TaskStatus.State.FAILED.name]:
                state = NODE_REQ_FAILED
            elif task_state in [batch.TaskStatus.State.SUCCEEDED.name]:
                state = NODE_REQ_COMPLETE
            else:
                assert task_state in [
                    batch.TaskStatus.State.UNEXECUTED.name
                ], f"state was {task_state}"
                state = NODE_REQ_FAILED

            for _ in range(task_state_count):
                node_reqs.append(
                    NodeReq(
                        operation_id=job.name,
                        cluster_id=cluster_id,
                        status=state,
                        node_class=node_class,
                        sequence="0",
                        job_id=job_id,
                        instance_name=None,
                    )
                )
                tasks_accounted_for += 1

    while tasks_accounted_for < task_group.task_count:
        node_reqs.append(
            NodeReq(
                operation_id=job.name,
                cluster_id=cluster_id,
                status=NODE_REQ_SUBMITTED,
                node_class=node_class,
                sequence="0",
                job_id=job_id,
                instance_name=None,
            )
        )
        tasks_accounted_for += 1

    #    assert task_group.task_count == tasks_accounted_for, f"Job defined to have {task_group.task_count} workers, but only {tasks_accounted_for} workers reported status"
    return node_reqs


class EventPrinter:
    def __init__(self):
        self.last_event = None

    def print_new(self, events: List[Event]):
        # not sure the sort is needed....
        events = sorted(events, key=lambda x: x.timestamp)
        for event in events:
            if self.last_event is None or self.last_event < event.timestamp:
                self.last_event = event.timestamp
                print(event.description)


TERMINAL_STATES = set(
    [
        batch.JobStatus.State.CANCELLED,
        batch.JobStatus.State.FAILED,
        batch.JobStatus.State.SUCCEEDED,
    ]
)


def is_job_complete(job: batch.Job):
    return job.status.state in TERMINAL_STATES


def is_job_successful(job: batch.Job):
    return job.status.state == batch.JobStatus.State.SUCCEEDED


import re


def print_job_failure_debug(job: batch.Job):
    print(f"\nBatch job {job.name} FAILED (state: {job.status.state.name})")
    if job.status.status_events:
        print("  Status events:")
        for event in job.status.status_events:
            print(f"    [{event.event_time}] {event.type_}: {event.description}")
    else:
        print("  No status events available.")
    attempt_to_print_log_url(job.name)


def attempt_to_print_log_url(batch_job_name):
    m = re.match("projects/([^/]+)/locations/([^/]+)/jobs/([^/]+)", batch_job_name)
    if m is None:
        print("Warning: Could not parse batch api job name")
    else:
        project, location, job_id = m.groups()
        print(
            f"You can view google's logs for the Batch API Job at:\n   https://console.cloud.google.com/batch/jobsDetail/regions/{location}/jobs/{job_id}/details?project={project}"
        )


class ClusterAPI:
    def __init__(
        self,
        batch_service_client: BatchServiceClient,
        compute_engine_client: InstancesClient,
        datastore_client: datastore.Client,
    ):
        self.batch_service = batch_service_client
        self.compute_engine_client = compute_engine_client
        self.datastore_client = datastore_client
        self._reported_failed_jobs: set = set()

    def _archive_job(self, name):
        # preserve a copy of the batch API job before we delete it so that
        # we can still debug past failures after the job has been cleaned up
        try:
            job = self.batch_service.get_job(batch.GetJobRequest(name=name))
        except NotFound:
            return

        entity_key = self.datastore_client.key("ArchivedBatchAPIJob")
        entity = datastore.Entity(
            key=entity_key, exclude_from_indexes=("job_json",)
        )
        entity["batch_job_name"] = name
        entity["job_json"] = type(job).to_json(job)
        entity["timestamp"] = time.time()
        self.datastore_client.put(entity)

    def create_job(
        self,
        project: str,
        location: str,
        job: JobSpec,
        worker_count: int,
        max_retry_count: int,
    ):
        request = create_batch_job_from_job_spec(
            project, location, job, worker_count, max_retry_count
        )
        job_result = self.batch_service.create_job(request)
        print(f"Created Google Batch API job: {job_result.name}")
        attempt_to_print_log_url(job_result.name)
        return job_result.name

    def delete(self, name):
        self._archive_job(name)
        self.batch_service.delete_job(batch.DeleteJobRequest(name=name))

    def cancel(self, name):
        self.batch_service.cancel_job(batch.CancelJobRequest(name=name))

    def get_job_status(self, name):
        response = self.batch_service.get_job(batch.GetJobRequest(name=name))
        return response

    def delete_node_reqs(
        self, project: str, location: str, cluster_id: str, only_terminal_reqs=False
    ):
        jobs = self._get_jobs_with_label(
            project, location, "sparkles-cluster", cluster_id
        )
        for job in jobs:
            if only_terminal_reqs and job.status.state not in TERMINAL_STATES:
                continue

            self.delete(job.name)

    def get_node_reqs(self, project: str, location: str, cluster_id: str):
        delay = 5
        while True:
            try:
                # list_jobs returns a lazy pager, so materialize it inside the try
                jobs = list(
                    self._get_jobs_with_label(
                        project, location, "sparkles-cluster", cluster_id
                    )
                )
                break
            except DeadlineExceeded as ex:
                print(
                    f"Warning: Timed out listing Google Batch API jobs ({ex}). Retrying in {delay} seconds..."
                )
                time.sleep(delay)
                delay = min(delay * 2, 60)
        # if len(jobs) > 0:
        #     breakpoint()
        node_reqs = []
        for job in jobs:
            if job.status.state == batch.JobStatus.State.FAILED and job.name not in self._reported_failed_jobs:
                self._reported_failed_jobs.add(job.name)
                print_job_failure_debug(job)
            assert len(job.task_groups) == 1
            # tasks = self._get_tasks_for_job(job)
            node_reqs.extend(to_node_reqs(job))
        return node_reqs

    def _get_jobs_with_label(self, project: str, location: str, key: str, value: str):
        return self.batch_service.list_jobs(
            batch.ListJobsRequest(
                parent=_create_parent_id(project, location),
                filter=f"labels.{key}={json.dumps(value)}",
            )
        )

    def _get_tasks_for_job(self, job: batch.Job):
        tasks = []
        for task_group in job.task_groups:
            these = list(
                self.batch_service.list_tasks(
                    batch.ListTasksRequest(parent=task_group.name)
                )
            )
            breakpoint()
            tasks.extend(these)
        return tasks

    def is_instance_running(self, instance_uri):
        m = re.match("projects/([^/]+)/zones/([^/]+)/([^/]+)", instance_uri)
        assert m
        project, zone, instance = m.groups()

        try:
            self.compute_engine_client.get(
                compute.GetInstanceRequest(
                    instance=instance, project=project, zone=zone
                )
            )
        except NotFound:
            return False
        return True


import re
