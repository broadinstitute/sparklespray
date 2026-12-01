import re
from ..config import Config, assert_not_sprinkles
from ..gcp_setup import setup_project
import shutil
import tempfile
import os
import subprocess

DOCKERFILE_CONTENT = """
# Stage 1: Build the Go binary
FROM golang:1.19 AS builder

WORKDIR /app
COPY go/src src
WORKDIR /app/src/github.com/broadinstitute/sparklesworker/cli
# build info baked into the binary and logged by the worker at startup
ARG BUILD_VERSION=unknown
ARG BUILD_TIME=unknown
# build staticly linked executable
RUN GCO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags "-linkmode 'external' -extldflags '-static' \
    -X 'github.com/broadinstitute/sparklesworker.BuildVersion=${BUILD_VERSION}' \
    -X 'github.com/broadinstitute/sparklesworker.BuildTime=${BUILD_TIME}'" \
    -o /app/sparklesworker .

# Stage 2: Create the minimal image
FROM debian:bookworm-slim
# Install ca-certificates and clean up the apt cache in a single layer to save space
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/sparklesworker /sparklesworker
ENTRYPOINT ["/sparklesworker"]
"""
import sparklespray
from sparklespray.errors import UserError
from datetime import datetime, timezone
from typing import Dict, Optional


def _read_pyproject_version() -> Optional[str]:
    # read pyproject.toml directly rather than relying on installed package metadata,
    # which can be stale for an editable install that hasn't been reinstalled since
    # the last version bump. (regex since tomllib requires python 3.11+)
    pyproject_path = os.path.join(
        os.path.dirname(sparklespray.__file__), "..", "pyproject.toml"
    )
    try:
        with open(pyproject_path, "rt") as fd:
            content = fd.read()
    except FileNotFoundError:
        return None
    m = re.search(r'^version\s*=\s*"([^"]+)"', content, re.MULTILINE)
    return m.group(1) if m else None


def get_build_info() -> Dict[str, str]:
    return {
        "BUILD_VERSION": _read_pyproject_version() or sparklespray.__version__,
        "BUILD_TIME": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def prep_image_cmd(args, config: Config):
    assert_not_sprinkles("prep-image", config)
    # sanity check the target tag to make sure
    # we're not clobbering a docker image for a different
    # version of sparkles
    sparkles_version = sparklespray.__version__

    if ":" not in config.sparklesworker_image:
        raise UserError(f"sparklesworker_image name was {config.sparklesworker_image} but no tag was specified")

    tag = config.sparklesworker_image.split(":")[-1]
    version_from_tag = tag.split("-")[0]

    if version_from_tag != sparkles_version:
        raise UserError(f"Expected the docker image tag to be {sparkles_version} but was {version_from_tag}")

    print(f"Creating docker image {config.sparklesworker_image}...")

    with tempfile.TemporaryDirectory(prefix="sparklesbuild") as tmp_name:
        with open(os.path.join(tmp_name, "Dockerfile"), "wt") as fd:
            fd.write(DOCKERFILE_CONTENT)

        go_src_dir = os.path.join(
            os.path.dirname(sparklespray.__file__), "sparklesworker", "go", "src"
        )
        shutil.copytree(go_src_dir, os.path.join(tmp_name, "go", "src"))

        build_info = get_build_info()
        print(
            "Worker build info: "
            + " ".join(f"{k}={v}" for k, v in build_info.items())
        )
        build_args = []
        for k, v in build_info.items():
            build_args.extend(["--build-arg", f"{k}={v}"])

        subprocess.check_call(
            ["docker", "build", *build_args, "-t", config.sparklesworker_image, "."],
            cwd=tmp_name,
        )
        subprocess.check_call(
            ["docker", "push", config.sparklesworker_image], cwd=tmp_name
        )
    print(f"Docker image {config.sparklesworker_image} has been created and pushed")


def add_prep_image_cmd(subparser):
    parser = subparser.add_parser(
        "prep-image",
        help="Creates the docker image required by sparkles (name based on the sparkleswork_image parameter in config file)",
    )
    parser.set_defaults(func=prep_image_cmd)
