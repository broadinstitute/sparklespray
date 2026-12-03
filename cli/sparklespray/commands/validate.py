import sparklespray

import json
import pprint
import textwrap
from typing import List, Optional, Tuple

import requests
from google.api_core.exceptions import Forbidden, PermissionDenied
from google.auth.transport.requests import Request as AuthRequest

from ..util import random_string
from ..job_queue import JobQueue
from ..io_helper import IO
from ..cluster_service import Cluster
from ..job_store import JobStore, Job, JOB_STATUS_KILLED
import os
import time
from ..config import Config
from ..batch_api import ClusterAPI, _machine_type_has_gpu
from ..errors import UserError
from ..sprinkles_client import SprinklesClient, wait_for_sprinkles_job

SPRINKLES_VALIDATE_TIMEOUT_SEC = 15 * 60

_MANIFEST_ACCEPT = ", ".join(
    [
        "application/vnd.docker.distribution.manifest.v2+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.oci.image.index.v1+json",
    ]
)


def _test_datastore_api(job_store: JobStore, job_id: str):
    """Test we the datastore api is enabled by writing a value and deleting a value."""
    job = Job(
        job_id=job_id,
        tasks=[],
        kube_job_spec="invalid",
        metadata={},
        cluster=job_id,
        status=JOB_STATUS_KILLED,
        submit_time=time.time(),
        max_preemptable_attempts=2,
    )

    job_store.insert(job)
    fetched_job = job_store.get_job_must(job_id)
    assert isinstance(fetched_job, Job)
    assert fetched_job.job_id == job_id
    job_store.delete(job_id)


def _test_gcs(io: IO, config: Config):
    service_acct = config.credentials.service_account_email  # pyright: ignore
    print(f"Verifying we can access google cloud storage.")
    print(
        f"This should work as long as the buckets used are owned by the project '{config.project}'. If not you will need to explictly grant access to {service_acct}"
    )

    sample_value = random_string(20)
    sample_url = io.write_str_to_cas(sample_value)
    fetched_value = io.get_as_str(sample_url)
    assert sample_value == fetched_value
    return sample_value


def _print_indented(value) -> None:
    if isinstance(value, (dict, list)):
        text = json.dumps(value, indent=2, sort_keys=True)
    else:
        text = str(value)
    print(textwrap.indent(text, "  "))


def _permission_error_message(ex: Exception) -> str:
    "Pull the human readable message out of a google permission error."
    response = getattr(ex, "response", None)
    if response is not None:
        try:
            return response.json()["error"]["message"]
        except Exception:
            pass
    return getattr(ex, "message", None) or str(ex)


def _guarded(description: str, check, problems: List[str]):
    """Run check(), reporting a permission denied error as a problem instead of letting it
    propagate as a stack trace. Returns (succeeded, result)."""
    try:
        return True, check()
    except (Forbidden, PermissionDenied) as ex:
        message = _permission_error_message(ex)
        print(f"  PERMISSION DENIED while {description}:")
        print(textwrap.indent(message, "    "))
        problems.append(f"permission denied while {description}: {message}")
        return False, None


def _check_credentials(config: Config) -> List[str]:
    """Print which identity the credentials resolve to and confirm we can get an access
    token with them. Returns a list of problems found."""
    problems: List[str] = []
    credentials = config.credentials

    print("Checking credentials:")
    print(f"  service account: {credentials.service_account_email}")  # pyright: ignore
    print(f"  service account key file: {config.service_account_key}")
    key_project = getattr(credentials, "project_id", None)
    print(f"  project the key belongs to: {key_project}")
    print(f"  configured project: {config.project}")
    if key_project is not None and key_project != config.project:
        print(
            "  note: the key belongs to a different project than the configured one. "
            "That's fine if the service account has been granted access to the configured project."
        )

    try:
        credentials.refresh(AuthRequest())
        print("  access token: obtained successfully")
    except Exception as ex:
        print(f"  access token: FAILED ({ex})")
        problems.append("could not obtain an access token using the service account key")
    return problems


def _parse_image_reference(image: str) -> Tuple[str, str, str]:
    "Split an image name into (registry host, repository, tag or digest)."
    first, _, rest = image.partition("/")
    if rest and ("." in first or ":" in first or first == "localhost"):
        host, name = first, rest
    else:
        host, name = "docker.io", image

    if "@" in name:
        repository, _, reference = name.partition("@")
    elif ":" in name.rsplit("/", 1)[-1]:
        repository, _, reference = name.rpartition(":")
    else:
        repository, reference = name, "latest"
    return host, repository, reference


def _is_google_registry(host: str) -> bool:
    return (
        host == "gcr.io"
        or host.endswith(".gcr.io")
        or host == "docker.pkg.dev"
        or host.endswith("-docker.pkg.dev")
    )


def _check_image_exists(config: Config, label: str, image: str) -> Optional[str]:
    """Print whether a docker image exists in its registry. Only Google registries (Artifact
    Registry and gcr.io) are checked because they accept our service account's access token.
    Returns a description of the problem if the image definitely does not exist."""
    host, repository, reference = _parse_image_reference(image)
    if not _is_google_registry(host):
        print(f"  {label}: {image}")
        print(f"    existence check skipped ({host} is not a Google registry)")
        return None

    token = config.credentials.token
    if token is None:
        print(f"  {label}: {image}")
        print("    existence check skipped (no access token available)")
        return None

    url = f"https://{host}/v2/{repository}/manifests/{reference}"
    try:
        response = requests.head(
            url,
            headers={"Authorization": f"Bearer {token}", "Accept": _MANIFEST_ACCEPT},
            timeout=30,
        )
    except requests.RequestException as ex:
        print(f"  {label}: {image}")
        print(f"    could not check whether it exists: {ex}")
        return None

    if response.status_code == 200:
        print(f"  {label}: {image}")
        print("    found")
        return None
    if response.status_code == 404:
        print(f"  {label}: {image}")
        print("    NOT FOUND")
        return f"{label} {image} does not exist"

    print(f"  {label}: {image}")
    print(
        f"    could not verify it exists (HTTP {response.status_code}). The service account may "
        f"lack permission to read from {host}"
    )
    return None


def _check_images(config: Config, include_worker_image: bool) -> List[str]:
    print("Checking docker images:")
    images = []
    if include_worker_image:
        images.append(("sparklesworker_image", config.sparklesworker_image))
    images.append(("default_image", config.default_image))

    problems = []
    for label, image in images:
        problem = _check_image_exists(config, label, image)
        if problem is not None:
            problems.append(problem)
    return problems


def _print_sprinkles_server_info(client: SprinklesClient) -> List[str]:
    "Print the version and config of the sprinkles server. Returns a list of problems found."
    problems = []
    print(f"Querying sprinkles server at {client.base_url}")
    for title, fetch in (
        ("sprinkles server version", client.get_server_version),
        ("sprinkles server config", client.get_server_config),
    ):
        print(f"{title}:")
        try:
            _print_indented(fetch())
        except requests.RequestException as ex:
            print(f"  FAILED: {ex}")
            problems.append(f"could not retrieve {title} from {client.base_url}")
    return problems


def _report_problems(problems: List[str]) -> int:
    print("Validation found problems:")
    for problem in problems:
        print(f"  - {problem}")
    return 1


def _validate_sprinkles(io: IO, config: Config, skip_job: bool) -> int:
    print(f"Validating config, using sparklespray {sparklespray.__version__}")
    print("sprinkles_url is set, so validating using sprinkles")

    api_key = os.environ.get("SPRINKLES_KEY")
    if api_key is None:
        raise UserError(
            "If using sprinkles url, you must set environment variable SPRINKLES_KEY"
        )

    print("Printing config:")
    pprint.pprint(config)

    client = SprinklesClient(
        config.sprinkles_url,
        api_key,
        io,
        config.cache_db_path,
        config.cas_url_prefix,
        1,
        config.default_url_prefix,
    )

    problems = _check_credentials(config)
    problems.extend(_check_images(config, include_worker_image=False))
    problems.extend(_print_sprinkles_server_info(client))

    # same restriction as "sub": flex only works with GPUs, and validate does not request any
    if config.provision_mode == "flex" and not _machine_type_has_gpu(config.machine_type):
        raise UserError(
            "provision_mode=flex only works when requesting GPUs, but we are not "
            "provisioning a machine with GPUs. Aborting."
        )

    _guarded(
        "accessing google cloud storage", lambda: _test_gcs(io, config), problems
    )

    if skip_job:
        print("Skipping the test job (--skip-job)")
        if problems:
            return _report_problems(problems)
        print("Checks passed (no test job was run)")
        return 0

    if problems:
        print("Skipping the test job because earlier checks failed")
        return _report_problems(problems)

    print("Verifying we can run a job via sprinkles by submitting a test job")
    # name must be unique because submit() reuses any existing job with the same name
    job = client.submit(
        f"validate-{random_string(8).lower()}",
        ["echo", "test"],
        [{}],
        config.default_image,
        [],
        config.machine_type,
        config.project,
        config.region,
        config.boot_volume,
        config.max_preemptable_attempts_scale,
        config.mounts,
        config.provision_mode,
        config.worker_linger,
        [],
        labels={"sparkles-validate": "true"},
    )

    print(f"Waiting for job {job.id} to complete...")
    try:
        wait_for_sprinkles_job(client, job.id, SPRINKLES_VALIDATE_TIMEOUT_SEC)
    except UserError as ex:
        print(f"Validation failed: {ex.message}")
        return 1
    print(" success!")
    print("Verification successful!")
    return 0


def _test_batch_job(config: Config, cluster_api: ClusterAPI):
    service_acct = config.credentials.service_account_email  # pyright: ignore
    from ..worker_job import create_test_job
    from ..batch_api import is_job_complete, is_job_successful, print_job_failure_debug
    from ..gcp_utils import make_unique_label

    job = create_test_job(
        "validate-test",
        make_unique_label("cluster"),
        config.default_image,
        service_acct,
        config,
    )
    operation_id = cluster_api.create_job(config.project, config.location, job, 1, 1)

    print(f"Waiting for job {operation_id} to complete ", end="", flush=True)
    while True:
        status = cluster_api.get_job_status(operation_id)
        if is_job_complete(status):
            if not is_job_successful(status):
                print_job_failure_debug(status)
                assert False, f"Job did not complete successfully"
            break
        else:
            print(".", end="", flush=True)
            time.sleep(5)
    print(" success!")


def validate_cmd(
    jq: JobQueue, io: IO, config: Config, cluster_api: ClusterAPI, args
):
    skip_job = args.skip_job
    if config.sprinkles_url is not None:
        return _validate_sprinkles(io, config, skip_job)

    print(f"Validating config, using sparklespray {sparklespray.__version__}")

    print("Printing config:")
    pprint.pprint(config)

    problems = _check_credentials(config)
    problems.extend(_check_images(config, include_worker_image=True))

    _, sample_value = _guarded(
        "accessing google cloud storage", lambda: _test_gcs(io, config), problems
    )
    if sample_value is None:
        sample_value = random_string(20)

    print("Verifying we can read/write from the google datastore service")
    _guarded(
        "accessing the google datastore service",
        lambda: _test_datastore_api(jq.job_storage, sample_value),
        problems,
    )

    if skip_job:
        print("Skipping the test job (--skip-job)")
        if problems:
            return _report_problems(problems)
        print("Checks passed (no test job was run)")
        return 0

    if problems:
        print("Skipping the test job because earlier checks failed")
        return _report_problems(problems)

    print("Verifying we can access google's Batch apis by creating test job")
    succeeded, _ = _guarded(
        "using the google Batch api",
        lambda: _test_batch_job(config, cluster_api),
        problems,
    )
    if not succeeded:
        return _report_problems(problems)
    print("Verification successful!")


def add_validate_cmd(subparser):
    parser = subparser.add_parser(
        "validate", help="Run a series of tests to confirm the configuration is valid"
    )
    parser.add_argument(
        "--skip-job",
        action="store_true",
        help="Print diagnostic information and run the checks that don't need a VM, but don't submit a test job",
    )
    parser.set_defaults(func=validate_cmd)
