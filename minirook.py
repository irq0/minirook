import base64
import csv
import graphlib
import json
import logging
import math
import os
import platform
import re
import shlex
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Generator
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import boto3
import click
import httpx
import kr8s
from botocore.exceptions import ClientError
from kr8s.objects import (
    APIObject,
    ConfigMap,
    Deployment,
    Ingress,
    Namespace,
    PersistentVolumeClaim,
    Secret,
    Service,
    objects_from_files,
)
from rich.console import Console
from rich.live import Live
from rich.logging import RichHandler
from rich.table import Table


class K8sResource(Protocol):
    @property
    def raw(self) -> dict[str, Any]: ...
    def exists(self) -> bool: ...
    def patch(self, data: dict[str, Any]) -> None: ...
    def create(self) -> None: ...


class CephCluster(APIObject):
    version = "ceph.rook.io/v1"
    endpoint = "cephclusters"
    kind = "CephCluster"
    plural = "cephclusters"
    singular = "cephcluster"
    namespaced = True


class CephObjectStore(APIObject):
    version = "ceph.rook.io/v1"
    endpoint = "cephobjectstores"
    kind = "CephObjectStore"
    plural = "cephobjectstores"
    singular = "cephobjectstore"
    namespaced = True


class CephObjectStoreUser(APIObject):
    version = "ceph.rook.io/v1"
    endpoint = "cephobjectstoreusers"
    kind = "CephObjectStoreUser"
    plural = "cephobjectstoreusers"
    singular = "cephobjectstoreuser"
    namespaced = True


class StorageClass(APIObject):
    version = "storage.k8s.io/v1"
    endpoint = "storageclasses"
    kind = "StorageClass"
    plural = "storageclasses"
    singular = "storageclass"
    namespaced = False


class Job(APIObject):
    version = "batch/v1"
    endpoint = "jobs"
    kind = "Job"
    plural = "jobs"
    singular = "job"
    namespaced = True

class DaemonSet(APIObject):
    version = "apps/v1"
    endpoint = "daemonsets"
    kind = "DaemonSet"
    plural = "daemonsets"
    singular = "daemonset"
    namespaced = True


class PodMonitor(APIObject):
    version = "monitoring.coreos.com/v1"
    endpoint = "podmonitors"
    kind = "PodMonitor"
    plural = "podmonitors"
    singular = "podmonitor"
    namespaced = True

class ServiceMonitor(APIObject):
    version = "monitoring.coreos.com/v1"
    endpoint = "servicemonitors"
    kind = "ServiceMonitor"
    plural = "servicemonitors"
    singular = "servicemonitor"
    namespaced = True


class TestRun(APIObject):
    version = "k6.io/v1alpha1"
    endpoint = "testruns"
    kind = "TestRun"
    plural = "testruns"
    singular = "testrun"
    namespaced = True


# ==========================================
# Logging
# ==========================================
# Single shared console so the rollout's live progress view (rich.Live) and the
# logging output coordinate on the same terminal instead of garbling each other.
console = Console()
logging.basicConfig(
    level="INFO",
    format="%(message)s",
    datefmt="[%X]",
    handlers=[RichHandler(console=console, rich_tracebacks=True, show_path=False)],
)
log = logging.getLogger("rook-test")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

# ==========================================
# Constants
# ==========================================
KEYSTONE_CLUSTER_URL = "http://keystone-api.openstack.svc.cluster.local:5000"
BARBICAN_CLUSTER_URL = "http://barbican-api.openstack.svc.cluster.local:9311"
RGW_LOCAL_PORT = 8880
KEYSTONE_LOCAL_PORT = 5000
BARBICAN_LOCAL_PORT = 9311

# The RGW gateway listens on 8080, not 80. Distributed tracing needs the RGW pod on
# `hostNetwork` (Ceph's jaeger exporter can only reach an agent on *localhost* — see
# `tracing enable`), and on the host network :80 is already taken by minikube's
# ingress-nginx. Using 8080 unconditionally keeps pod-network and host-network RGW
# behaviour identical instead of moving the port only when tracing is on.
RGW_PORT = 8080
OBJECT_STORE_NAME = "my-store"
# Kolla publishes separate per-arch tags (NOT a multi-arch manifest list).
# On aarch64 hosts the image is tagged `<release>-debian-bookworm-aarch64`.
_KOLLA_ARCH_SUFFIX = "-aarch64" if platform.machine() in ("arm64", "aarch64") else ""
KEYSTONE_IMAGE = f"quay.io/openstack.kolla/keystone:2025.1-debian-bookworm{_KOLLA_ARCH_SUFFIX}"
BARBICAN_IMAGE = f"quay.io/openstack.kolla/barbican-api:2025.1-debian-bookworm{_KOLLA_ARCH_SUFFIX}"

# Rook's default dataDirHostPath (/var/lib/rook) lives on minikube's tmpfs root and
# is wiped by `minikube stop/start`. That destroys the mon store (cephx auth DB,
# osdmap) while the OSD data on the persistent --extra-disks survives, leaving the
# mon and OSDs with mismatched cephx keys (handle_auth_bad_method) after every
# restart. /data is one of the few host paths minikube persists across restarts.
ROOK_DATA_DIR_HOST_PATH = "/data/rook"
ROOK_EXAMPLES_URL = "https://raw.githubusercontent.com/rook/rook/release-1.19/deploy/examples"

# --- minikube VM shape ---------------------------------------------------------
# Sized for the fault-injection testbench (docs/aop-fault-injection-testbench.md §7):
# enough OSDs that "slow 20% of the OSDs" degrades a *fraction* of requests rather
# than all of them. With size-1 pools each object lives on exactly one OSD, so
# OSD_COUNT is also the granularity of partial degradation (6 OSDs -> ~1/6 of ops).
#
# Budget at 6 OSDs (~22 GiB): OSDs 8.5 + RGW 3 + mon/mgr 2 + monitoring 1.5 +
# Chaos Mesh 0.5 + OTel/Tempo 0.7 + k6 runner 1 + OpenStack 3 + system 1.5.
# Use `setup --no-openstack` to reclaim ~3 GiB when only the RADOS path matters.
#
# NOTE: memory, CPU and extra-disk count are fixed when the VM is created —
# changing these requires `minikube delete`.
VM_MEMORY_MB = 22528
VM_CPUS = 8
VM_DISK = "60g"
# See _fix_minikube_dns: the resolver minikube configures on macOS is unreachable
# through the host firewall, so the VM is repointed at a public one right after start.
VM_DNS_SERVER = "1.1.1.1"
OSD_COUNT = 6
# BlueStore defaults to 4 GiB per OSD, which OOMs a single-VM cluster this size.
OSD_MEMORY_TARGET = "1G"
OSD_MEMORY_LIMIT = "1500Mi"
# An explicit RGW limit is what makes the memory-pressure experiment bite: RGW holds
# ~16 MiB per in-flight request, so 1024 concurrent requests would want 16 GiB. A 3 GiB
# limit surfaces memory pressure well before the concurrency cap does.
RGW_MEM_LIMIT = "3Gi"

# The knobs the overload-protection experiments turn, pinned to their Ceph defaults so
# the baseline is explicit and reproducible rather than inherited. Row 1 of the Job-2
# fix matrix is exactly this; later rows override individual entries.
#   rgw_max_concurrent_requests: the request cap that produces qlen -> 512 -> parking.
#   rados_osd_op_timeout: 0 = wait forever, i.e. the hang we are trying to reproduce.
RGW_AOP_CONFIG: dict[str, str] = {
    "rgw_max_concurrent_requests": "1024",
    "rados_osd_op_timeout": "0",
}

# Default Ceph image for the initial CephCluster. `v19` is Ceph's floating tag for the
# Squid major (always the newest Squid point release). We override the upstream
# cluster-test.yaml image, which floats to the newest major (e.g. Tentacle v20) and can
# resolve to v20.2.0 — avoid it (read-affinity data-corruption bug). Override via
# `setup --ceph-image` (e.g. quay.io/ceph/ceph:v19.2.4, or v20.2.1+ for Tentacle).
CEPH_IMAGE = "quay.io/ceph/ceph:v19"

MONITORING_NAMESPACE = "monitoring"
PROMETHEUS_LOCAL_PORT = 9090
GRAFANA_LOCAL_PORT = 3000
CEPH_DASHBOARD_TAG = "v19.2.4"
CEPH_DASHBOARDS = ("ceph-cluster-advanced", "radosgw-overview", "radosgw-detail")
# Drop *.json Grafana dashboards here and they are auto-deployed with the monitoring
# stack (each becomes a grafana_dashboard-labeled ConfigMap the Grafana sidecar imports).
GRAFANA_DASHBOARDS_DIR = Path(__file__).parent / "dashboards"
MTAIL_IMAGE = "ghcr.io/google/mtail:3.0.8"
MTAIL_METRICS_PORT = 3903
MTAIL_PROGS_DIR = Path(__file__).parent / "mtail"

TEMPO_IMAGE = "grafana/tempo:2.10.8"
TEMPO_HTTP_PORT = 3200
TEMPO_OTLP_GRPC_PORT = 4317
# The jaeger receiver is contrib-only, and Ceph speaks Jaeger thrift-compact — not OTLP.
OTEL_COLLECTOR_IMAGE = "otel/opentelemetry-collector-contrib:0.159.0"
# Ceph's `jaeger_agent_port` default. The exporter's host is hardcoded to localhost
# (src/common/tracer.cc), so the receiver has to share RGW's network namespace — hence
# the hostNetwork collector DaemonSet plus `gateway.hostNetwork` on the object store.
JAEGER_AGENT_PORT = 6799

K6_OPERATOR_NAMESPACE = "k6-operator-system"
K6_NAMESPACE = "k6"
K6_DASHBOARD_URL = "https://grafana.com/api/dashboards/19665/revisions/3/download"
PROMETHEUS_RW_URL = (
    f"http://kube-prometheus-stack-prometheus.{MONITORING_NAMESPACE}.svc:9090/api/v1/write"
)
RGW_CLUSTER_URL = f"http://rook-ceph-rgw-my-store.rook-ceph.svc:{RGW_PORT}"
K6_S3_BUCKET = "k6-bench"  # shared by all S3-using k6 targets (rgw-native, rgw-keystone, mixed)


# ==========================================
# Utility Functions
# ==========================================
def run_cmd(cmd: list[str], stream: bool = False) -> None:
    """Run a subprocess. By default output is captured and only surfaced on failure, so
    commands running under the parallel rollout's live display (helm, kubectl, ...) don't
    garble it. Pass stream=True for long interactive commands (e.g. `minikube start`) that
    should render their own progress directly to the console — only safe when no live
    display is active (see run_dag's pre-live phase)."""
    log.info(f"Executing: {' '.join(cmd)}")
    if stream:
        subprocess.run(cmd, check=True)
        return
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        for stream_name, text in (("stdout", result.stdout), ("stderr", result.stderr)):
            if text and text.strip():
                log.error(f"{' '.join(cmd[:2])} {stream_name}:\n{text.rstrip()}")
        raise subprocess.CalledProcessError(result.returncode, cmd, result.stdout, result.stderr)


def log_rgw_version() -> None:
    pods = list(kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-rgw"}))
    if not pods:
        log.warning("No RGW pods found, cannot determine radosgw version.")
        return
    pod_name = pods[0].name
    result = subprocess.run(
        ["kubectl", "exec", "-n", "rook-ceph", pod_name, "--", "radosgw", "--version"],
        capture_output=True,
        text=True,
    )
    version = (result.stdout or result.stderr).strip()
    log.info(f"radosgw on pod '{pod_name}': {version}")


def is_local_image(image_name: str) -> bool:
    log.info(f"Checking if '{image_name}' exists in local Podman...")
    result = subprocess.run(["podman", "image", "exists", image_name])
    return result.returncode == 0


def _normalize_image_id(raw: str) -> str:
    """Strip transport/algorithm prefixes so a Podman `.Id` and a pod's
    `docker://sha256:<hex>` status imageID can be compared as plain hex."""
    return raw.strip().removeprefix("docker://").removeprefix("sha256:")


def local_image_id(image_name: str) -> str | None:
    """The local Podman image ID as bare hex, or None if the image can't be inspected.

    This is `podman image inspect .Id` — the config digest, which is precisely the hash
    Kubernetes echoes back in a pod's status imageID, so the two can be compared to prove
    the daemons run exactly the build that was pushed. Deliberately not `.Digest`: that is
    the manifest digest and never shows up in pod status."""
    result = subprocess.run(
        ["podman", "image", "inspect", "--format", "{{.Id}}", image_name],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0 or not result.stdout.strip():
        return None
    return _normalize_image_id(result.stdout)


def apply_remote_yaml(url: str, transform: Callable[[APIObject], None] | None = None) -> None:
    file_name = url.split("/")[-1]
    log.info(f"Downloading and applying {file_name}...")

    resp = httpx.get(url)
    resp.raise_for_status()

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as tf:
        tf.write(resp.text)
        tf_path = tf.name

    try:
        for resource in objects_from_files(tf_path):
            if transform is not None:
                transform(resource)
            if resource.exists():
                resource.patch(resource.raw)
            else:
                resource.create()
    finally:
        os.remove(tf_path)


def _apply(resource: K8sResource) -> None:
    if resource.exists():
        resource.patch(resource.raw)
    else:
        resource.create()


def _apply_job(job_dict: dict[str, Any]) -> None:
    """Apply a Job, handling immutability: complete -> skip, failed -> delete+recreate."""
    name = job_dict["metadata"]["name"]
    namespace = job_dict["metadata"]["namespace"]

    existing = list(kr8s.get("jobs", name, namespace=namespace))
    if existing:
        conditions = existing[0].raw.get("status", {}).get("conditions", []) or []
        complete = any(c.get("type") == "Complete" and c.get("status") == "True" for c in conditions)
        failed = any(c.get("type") == "Failed" and c.get("status") == "True" for c in conditions)
        if complete:
            log.info(f"Job '{name}' already Complete, skipping.")
            return
        if failed:
            log.info(f"Job '{name}' previously Failed, deleting before re-apply...")
            existing[0].delete()
            _wait_for_condition(
                f"Job '{name}' to be deleted",
                lambda: not list(kr8s.get("jobs", name, namespace=namespace)),
                timeout=30,
                interval=1,
            )
        else:
            log.info(f"Job '{name}' already running, will wait for completion.")
            return

    Job(job_dict).create()


def _wait_for_job(name: str, namespace: str, timeout: int = 300) -> None:
    """Wait for a Job to reach Complete. Raises RuntimeError if it goes to Failed."""
    log.info(f"Waiting for Job '{name}' to Complete...")
    start = time.time()
    while True:
        jobs = list(kr8s.get("jobs", name, namespace=namespace))
        if jobs:
            conditions = jobs[0].raw.get("status", {}).get("conditions", []) or []
            if any(c.get("type") == "Failed" and c.get("status") == "True" for c in conditions):
                pods = list(kr8s.get("pods", namespace=namespace, label_selector={"job-name": name}))
                pod_names = " ".join(p.name for p in pods)
                raise RuntimeError(
                    f"Job '{name}' Failed. Inspect: kubectl logs -n {namespace} {pod_names}"
                )
            if any(c.get("type") == "Complete" and c.get("status") == "True" for c in conditions):
                log.info(f"[bold green]Job '{name}' Complete![/bold green]", extra={"markup": True})
                return
        if time.time() - start > timeout:
            raise TimeoutError(f"Timed out waiting for Job '{name}' to Complete.")
        time.sleep(3)


# ==========================================
# Generic Helpers
# ==========================================
_DURATION_UNITS = {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0}


def _duration_seconds(value: str) -> float:
    """Parse a Go/Chaos-Mesh style duration ('300ms', '2s', '5m') into seconds.

    Needed because Ceph's ms_inject_delay_max is a float in seconds while every other
    knob in this file speaks the k8s/Chaos Mesh duration string.
    """
    match = re.fullmatch(r"\s*([0-9]*\.?[0-9]+)\s*(ms|s|m|h)?\s*", value)
    if not match:
        raise ValueError(f"Cannot parse duration {value!r} (expected e.g. 300ms, 2s, 5m).")
    amount, unit = match.groups()
    return float(amount) * _DURATION_UNITS[unit or "s"]


def _wait_for_condition(description: str, check_fn: Callable[[], bool], timeout: int = 300, interval: int = 10) -> None:
    log.info(f"Waiting for {description}...")
    start_time = time.time()
    while True:
        try:
            if check_fn():
                log.info(f"[bold green]{description}: done![/bold green]", extra={"markup": True})
                return
        except Exception as e:
            log.warning(f"Waiting for {description}: {e}")
        if time.time() - start_time > timeout:
            raise TimeoutError(f"Timed out waiting for {description}.")
        time.sleep(interval)


# Health probe per service, so "is something already forwarding this?" can be answered by
# identity rather than by "the port is open". Path + the status codes that prove it is really
# that service answering.
_SERVICE_HEALTH: dict[str, tuple[str, tuple[int, ...]]] = {
    "kube-prometheus-stack-prometheus": ("/-/ready", (200,)),
    "kube-prometheus-stack-grafana": ("/api/health", (200,)),
    "rook-ceph-rgw-my-store": ("/", (200, 403)),
    "keystone-api": ("/v3", (200, 300)),
    "barbican-api": ("/", (200, 300)),
    "tempo": ("/ready", (200,)),
}


def _forward_already_serving(svc: str, local_port: int) -> bool:
    """Whether `svc` is already reachable on localhost:local_port.

    Used so automation cooperates with a port-forward a human left running (typically
    `minirook forward-monitoring` while watching an experiment) instead of fighting it for the
    port. Verified by hitting the service's own health path — an open socket alone could be
    anything.
    """
    path, codes = _SERVICE_HEALTH.get(svc, ("/", (200,)))
    try:
        return httpx.get(f"http://localhost:{local_port}{path}", timeout=2).status_code in codes
    except Exception:  # noqa: BLE001 — nothing listening, or not this service
        return False


def _free_local_port() -> int:
    """An ephemeral port the OS says is free."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextmanager
def service_url(
    svc: str,
    namespace: str,
    remote_port: int,
    preferred_port: int,
    scheme: str = "http",
) -> Generator[str]:
    """Yield a base URL for `svc`, without ever squatting on a well-known local port.

    Three cases: a human already forwards `preferred_port` (reuse it), nothing does (forward on
    an *ephemeral* port so `minirook forward`/`forward-monitoring` can still bind the well-known
    one later), or the reuse probe fails mid-run (the forward is recreated on the next call).

    The point is that watching a live experiment in Grafana and running the experiment must not
    be mutually exclusive.
    """
    # port_forward already reuses a live forward, so this only has to decide *which* port to
    # ask for: the well-known one if it is already serving, an ephemeral one otherwise.
    port = preferred_port if _forward_already_serving(svc, preferred_port) else _free_local_port()
    with port_forward(svc, namespace, port, remote_port):
        yield f"{scheme}://localhost:{port}"


@contextmanager
def port_forward(
    svc: str, namespace: str, local_port: int, remote_port: int
) -> Generator[subprocess.Popen[bytes] | None]:
    # Cooperate with an existing forward rather than racing kubectl for the bind.
    if _forward_already_serving(svc, local_port):
        log.info(f"svc/{svc} already reachable on localhost:{local_port}; reusing that forward.")
        yield None
        return

    log.info(f"Port-forwarding svc/{svc} in {namespace} -> localhost:{local_port}...")
    pf = subprocess.Popen(
        ["kubectl", "port-forward", f"svc/{svc}", f"{local_port}:{remote_port}", "-n", namespace],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(30):
        time.sleep(1)
        try:
            with socket.create_connection(("127.0.0.1", local_port), timeout=1):
                break
        except OSError:
            if pf.poll() is not None:
                raise RuntimeError(f"port-forward to svc/{svc} exited with code {pf.returncode}") from None
    else:
        pf.terminate()
        raise TimeoutError(f"port-forward to svc/{svc} did not become ready in 30s")
    try:
        yield pf
    finally:
        pf.terminate()
        pf.wait()


# ==========================================
# Auto-Detection Functions
# ==========================================
def is_minikube_running() -> bool:
    try:
        result = subprocess.run(["minikube", "status"], capture_output=True)
        return result.returncode == 0
    except Exception:
        return False


def is_rook_deployed() -> bool:
    try:
        pods = list(kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-operator"}))
        return bool(pods) and all(
            any(
                c.get("type") == "Ready" and c.get("status") == "True"
                for c in p.raw.get("status", {}).get("conditions", [])
            )
            for p in pods
        )
    except Exception:
        return False


def is_ceph_healthy() -> bool:
    try:
        clusters = list(kr8s.get("cephclusters", namespace="rook-ceph"))
        return bool(clusters) and clusters[0].raw.get("status", {}).get("ceph", {}).get("health") == "HEALTH_OK"
    except Exception:
        return False


def is_object_store_ready() -> bool:
    try:
        stores = list(kr8s.get("cephobjectstores", namespace="rook-ceph"))
        return bool(stores) and stores[0].raw.get("status", {}).get("phase") == "Ready"
    except Exception:
        return False


def is_namespace_exists(name: str) -> bool:
    try:
        ns = list(kr8s.get("namespaces", name))
        return bool(ns)
    except Exception:
        return False


def is_object_store_keystone_configured() -> bool:
    try:
        stores = list(kr8s.get("cephobjectstores", namespace="rook-ceph"))
        return bool(stores) and "keystone" in stores[0].raw.get("spec", {}).get("auth", {})
    except Exception:
        return False


def is_mariadb_deployed() -> bool:
    try:
        pods = list(kr8s.get("pods", namespace="openstack", label_selector={"app": "mariadb"}))
        if not pods:
            return False
        return all(
            any(
                c.get("type") == "Ready" and c.get("status") == "True"
                for c in p.raw.get("status", {}).get("conditions", [])
            )
            for p in pods
        )
    except Exception:
        return False


def _deployment_ready(name: str, namespace: str = "openstack") -> bool:
    try:
        deps = list(kr8s.get("deployments", name, namespace=namespace))
        if not deps:
            return False
        status = deps[0].raw.get("status", {})
        return bool(
            status.get("readyReplicas", 0) >= 1
            and status.get("availableReplicas", 0) >= 1
        )
    except Exception:
        return False


def is_keystone_native_deployed() -> bool:
    return _deployment_ready("keystone-api", "openstack")


def is_barbican_native_deployed() -> bool:
    return _deployment_ready("barbican-api", "openstack")


def is_prom_stack_deployed() -> bool:
    return _deployment_ready("kube-prometheus-stack-grafana", MONITORING_NAMESPACE)


def is_rook_monitoring_deployed() -> bool:
    """Rook v1.15 doesn't auto-create ServiceMonitors, so the presence of the
    ones we apply is a reliable signal that the integration has been wired up."""
    try:
        sms = list(kr8s.get("servicemonitors", "rook-ceph-mgr", namespace="rook-ceph"))
        return bool(sms)
    except Exception:
        return False


def is_mtail_deployed() -> bool:
    try:
        ds = list(kr8s.get("daemonsets", "mtail", namespace=MONITORING_NAMESPACE))
        if not ds:
            return False
        status = ds[0].raw.get("status", {})
        ready = status.get("numberReady", 0)
        desired = status.get("desiredNumberScheduled", 0)
        return bool(ready >= 1 and ready == desired)
    except Exception:
        return False


# ==========================================
# Core Infrastructure
# ==========================================
def _fix_minikube_dns(resolver: str = VM_DNS_SERVER) -> None:
    """Point the VM's resolver at a public DNS server.

    On macOS the VM is handed the host-side local resolver, which a firewall on the
    host blocks — so every image pull and helm repo fetch fails to resolve while the
    node itself looks healthy. Must run shortly after `minikube start`, before anything
    tries to pull. Non-fatal: on Linux (or if resolvectl is absent) the default resolver
    is usually fine, so a failure here is logged and the rollout continues.
    """
    log.info(f"Pointing minikube's resolver at {resolver} (host-local resolver is firewalled on macOS)...")
    try:
        run_cmd(["minikube", "ssh", "--", "sudo", "resolvectl", "dns", "eth0", resolver])
    except subprocess.CalledProcessError as e:
        log.warning(f"Could not set VM DNS to {resolver} ({e}); image pulls may fail to resolve.")
        return
    # CoreDNS forwards to /etc/resolv.conf but reads it once at startup, so pods keep using
    # the old (firewalled) upstream until it restarts. Symptom: the node resolves fine and
    # image pulls work, while anything resolving from inside a pod fails — e.g. a k6 TestRun
    # dying on "couldn't be retrieved from ... jslib.k6.io: server misbehaving".
    try:
        run_cmd(["kubectl", "rollout", "restart", "deployment/coredns", "-n", "kube-system"])
        run_cmd(["kubectl", "rollout", "status", "deployment/coredns", "-n", "kube-system", "--timeout=120s"])
    except subprocess.CalledProcessError as e:
        log.warning(f"Could not restart CoreDNS ({e}); pods may not resolve external names.")


def start_minikube(
    memory_mb: int = VM_MEMORY_MB,
    cpus: int = VM_CPUS,
    disk: str = VM_DISK,
    osds: int = OSD_COUNT,
) -> None:
    log.info("Starting Minikube VM according to official Rook dev guidelines...")
    # vfkit is the native macOS hypervisor driver; qemu2 is used on Linux. Both
    # support --extra-disks (raw block devices) needed for the Ceph OSDs.
    driver = "vfkit" if platform.system() == "Darwin" else "qemu2"
    # One extra disk per OSD: cluster-test.yaml's useAllNodes/useAllDevices makes Rook
    # claim every unformatted block device, so the disk count *is* the OSD count.
    run_cmd(
        [
            "minikube", "start", f"--driver={driver}",
            f"--memory={memory_mb}", f"--cpus={cpus}",
            f"--disk-size={disk}", f"--extra-disks={osds}",
        ],
        stream=True,  # let minikube render its own progress; runs before the live display starts
    )
    _fix_minikube_dns()
    # Enable ALL addons here, in the single serial root step. `minikube addons enable`
    # mutates cluster-wide state and is not safe to run concurrently, so keeping every
    # addon call in start_minikube lets the rest of the rollout run in parallel safely.
    for addon in ("ingress", "storage-provisioner", "default-storageclass"):
        run_cmd(["minikube", "addons", "enable", addon])


def deploy_rook(ceph_image: str = CEPH_IMAGE) -> None:
    base_url = ROOK_EXAMPLES_URL

    apply_remote_yaml(f"{base_url}/crds.yaml")
    apply_remote_yaml(f"{base_url}/common.yaml")

    def _disable_csi(resource: APIObject) -> None:
        # This rig uses Ceph only for the object store (RGW/S3) — no RBD/CephFS PVCs —
        # so disable CSI entirely (drops ~5 unused pods). All three keys are required:
        # ROOK_USE_CSI_OPERATOR defaults true in Rook 1.19, and while true the operator
        # unconditionally reconciles the ceph-CSI-operator CRs (OperatorConfig /
        # CephConnection in csi.ceph.io/v1) — CRDs we don't install (they live in the
        # separate csi-operator.yaml) — which fails reconciliation even with the RBD and
        # CephFS drivers turned off.
        raw: dict[str, Any] = resource.raw
        if (
            raw.get("kind") == "ConfigMap"
            and raw.get("metadata", {}).get("name") == "rook-ceph-operator-config"
        ):
            data = raw.setdefault("data", {})
            data["ROOK_USE_CSI_OPERATOR"] = "false"
            data["ROOK_CSI_ENABLE_RBD"] = "false"
            data["ROOK_CSI_ENABLE_CEPHFS"] = "false"

    apply_remote_yaml(f"{base_url}/operator.yaml", transform=_disable_csi)

    def _operator_ready() -> bool:
        pods = list(kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-operator"}))
        return bool(pods) and all(
            any(
                c.get("type") == "Ready" and c.get("status") == "True"
                for c in p.raw.get("status", {}).get("conditions", [])
            )
            for p in pods
        )

    _wait_for_condition("Operator pods to be Ready", _operator_ready, timeout=120, interval=2)

    def _customize_cluster(resource: APIObject) -> None:
        # Customize the CephCluster before it is applied. Four overrides:
        #  - cephVersion.image: pin our chosen image (default: latest Squid) on both
        #    create and re-apply, so we never inherit cluster-test.yaml's float to the
        #    newest major (e.g. Tentacle v20) — which would also silently patch an
        #    existing cluster onto a new major on the next `setup` run.
        #  - dataDirHostPath: a minikube-persistent path so the mon store survives
        #    `minikube stop/start` (see ROOK_DATA_DIR_HOST_PATH). This field is immutable
        #    once the cluster exists, so set it only on create; on an existing cluster
        #    drop it so the merge patch leaves the live value untouched (the API server
        #    rejects an attempt to change it).
        #  - cephConfig.osd.osd_memory_target: BlueStore's 4 GiB default times OSD_COUNT
        #    would OOM the VM. Rook applies this via `ceph config set`, so it is mutable
        #    and survives daemon restarts (unlike a config-override ConfigMap, which
        #    needs a restart to take effect).
        #  - resources.osd / mgr.count: hard-cap each OSD's cgroup a little above the
        #    memory target, and keep a single mgr (one mon comes from cluster-test.yaml).
        raw: dict[str, Any] = resource.raw
        if raw.get("kind") != "CephCluster":
            return
        spec = raw.setdefault("spec", {})
        spec.setdefault("cephVersion", {})["image"] = ceph_image
        if resource.exists():
            spec.pop("dataDirHostPath", None)
        else:
            spec["dataDirHostPath"] = ROOK_DATA_DIR_HOST_PATH
        ceph_config = spec.setdefault("cephConfig", {})
        ceph_config.setdefault("osd", {})["osd_memory_target"] = OSD_MEMORY_TARGET
        # Arm the messenger delay path permanently, idle (probability 0). This is required
        # for mid-run latency injection to work at all:
        # AsyncConnection::maybe_start_delay_thread() creates the per-connection delay queue
        # ONCE, at connection setup, and only if ms_inject_delay_type already matches the
        # peer type; ProtocolV2 then applies a delay only when that queue exists. So setting
        # the type later does nothing to a client that is already connected — measured: a 2s
        # delay armed mid-run left RGW completely unaffected (p50 18ms -> 15ms) while
        # `rados bench`, which opens fresh connections, collapsed 5749 -> 13 IOPS.
        # ms_inject_delay_max/_probability *are* read per message, so with the type armed up
        # front a fault can be turned on and off mid-run.
        ceph_config["osd"]["ms_inject_delay_type"] = MS_INJECT_PEER_TYPES
        ceph_config["osd"]["ms_inject_delay_probability"] = "0"
        # Failure detection on a single-node cluster. A hung OSD is marked down only once
        # `mon_osd_min_down_reporters` (2) peers from distinct `mon_osd_reporter_subtree_level`
        # (host) domains report it — and every OSD here lives on the one host `minikube`, so
        # by default a hung OSD is NEVER marked down (verified: heartbeat_inject_failure=100
        # left all 6 OSDs `up`). Counting each OSD as its own reporting domain restores the
        # multi-host detection semantics the experiments assume.
        ceph_config.setdefault("mon", {})["mon_osd_reporter_subtree_level"] = "osd"
        spec.setdefault("resources", {})["osd"] = {
            "requests": {"memory": OSD_MEMORY_TARGET},
            "limits": {"memory": OSD_MEMORY_LIMIT},
        }
        spec.setdefault("mgr", {})["count"] = 1

    apply_remote_yaml(f"{base_url}/cluster-test.yaml", transform=_customize_cluster)


def load_image_to_minikube(image_name: str) -> None:
    # `podman save` of a Ceph image is multi-GB, so stage the tar in the system temp dir
    # rather than the CWD and remove it unconditionally — `push-image` runs in a rebuild
    # loop that gets interrupted often, and a stray several-GB tar in the repo is no fun.
    fd, tar_path = tempfile.mkstemp(prefix="minirook-image-", suffix=".tar")
    os.close(fd)
    try:
        log.info(f"Exporting {image_name} from Podman...")
        run_cmd(["podman", "save", "-o", tar_path, image_name])

        log.info("Loading image into Minikube's registry...")
        run_cmd(["minikube", "image", "load", tar_path])
    finally:
        Path(tar_path).unlink(missing_ok=True)


def set_ceph_image(image_name: str) -> str | None:
    """Point the CephCluster's Ceph daemons (mon/mgr/osd/rgw) at `image_name`.

    Returns the image the cluster was configured with *before* the patch (None if unset),
    so callers can tell a real version change from a same-tag rebuild — the latter leaves
    the spec untouched, giving Rook no reason to roll anything (see restart_ceph_daemons).
    """
    log.info(f"Setting CephCluster daemon image to: [bold cyan]{image_name}[/]", extra={"markup": True})

    [cluster] = list(kr8s.get("cephclusters", namespace="rook-ceph"))
    previous: str | None = cluster.raw.get("spec", {}).get("cephVersion", {}).get("image")
    cluster.patch(
        {
            "spec": {
                "cephVersion": {
                    "allowUnsupported": True,
                    "image": image_name,
                    # A locally-loaded image exists only on the node, with no registry to
                    # pull it from. Kubernetes defaults a `:latest` tag (or an untagged
                    # ref) to imagePullPolicy=Always, which would send every daemon
                    # straight to ImagePullBackOff — so pin IfNotPresent explicitly.
                    "imagePullPolicy": "IfNotPresent",
                }
            }
        }
    )

    log.info("[bold green]CephCluster updated, waiting for reconciliation...[/]", extra={"markup": True})
    return previous


# Rook's `app` label on the Ceph daemon pods. Excludes the operator and the various
# short-lived job pods (osd-prepare, detect-version, ...), which we don't want to disturb.
CEPH_DAEMON_APPS = ("rook-ceph-mon", "rook-ceph-mgr", "rook-ceph-osd", "rook-ceph-rgw")


def are_ceph_daemons_ready(expected_image: str | None = None) -> bool:
    """True when every Ceph daemon pod is Ready and none is still terminating.

    Gate this before is_ceph_healthy whenever the daemons are being replaced: the
    CephCluster's status.ceph.health lags by several seconds, so a bare HEALTH_OK check
    passes on the pre-restart status and hands back a cluster still coming up.

    Pass `expected_image` after an image change to also require that the pods are actually
    running it. Rook can take a while to even start rolling, and until it does both the
    health status and the old pods' Ready conditions stay green — so neither proves the
    roll happened. Matching any container in the pod is enough (the log-collector and
    ops-log sidecars run the Ceph image too, but a pod is only rolled as a whole)."""
    try:
        pods = [
            pod
            for app in CEPH_DAEMON_APPS
            for pod in kr8s.get("pods", namespace="rook-ceph", label_selector={"app": app})
        ]
    except Exception:
        return False

    if not pods:
        return False

    for pod in pods:
        if pod.raw.get("metadata", {}).get("deletionTimestamp"):
            return False
        conditions = pod.raw.get("status", {}).get("conditions", [])
        if not any(c.get("type") == "Ready" and c.get("status") == "True" for c in conditions):
            return False
        if expected_image is not None:
            containers = pod.raw.get("spec", {}).get("containers", [])
            if not any(c.get("image") == expected_image for c in containers):
                return False

    return True


def log_ceph_daemon_image_ids(expected_id: str | None = None) -> None:
    """Log the image ID each Ceph daemon pod is actually running, and warn on any that
    don't match `expected_id`. The image *name* on a pod spec proves nothing after a
    same-tag rebuild — both the stale and the fresh layer answer to `localhost/ceph:wip` —
    so the ID is the only evidence that the push actually took effect."""
    pods = [
        pod for app in CEPH_DAEMON_APPS for pod in kr8s.get("pods", namespace="rook-ceph", label_selector={"app": app})
    ]
    if not pods:
        log.warning("No Ceph daemon pods found; cannot report image IDs.")
        return

    stale = []
    for pod in sorted(pods, key=lambda p: str(p.name)):
        statuses = pod.raw.get("status", {}).get("containerStatuses", [])
        ids = {_normalize_image_id(s["imageID"]) for s in statuses if s.get("imageID")}
        if not ids:
            # Pod hasn't pulled/started its containers yet, so it has no ID to report.
            log.info(f"  {pod.name}: <not started>")
            continue
        log.info(f"  {pod.name}: {', '.join(sorted(i[:12] for i in ids))}")
        if expected_id is not None and expected_id not in ids:
            stale.append(str(pod.name))

    if stale:
        log.warning(
            f"{len(stale)} pod(s) are NOT running image ID {expected_id[:12] if expected_id else '?'}: "
            f"{', '.join(stale)}. Re-run with --force-restart to roll them."
        )
    elif expected_id is not None:
        log.info(
            f"[bold green]All Ceph daemons confirmed on image ID {expected_id[:12]}.[/]",
            extra={"markup": True},
        )


def restart_ceph_daemons() -> None:
    """Delete the Ceph daemon pods so the kubelet recreates them from the image now on the
    node. Needed after loading a rebuilt image under an unchanged tag: the CephCluster spec
    is identical, so Rook never rolls the daemons and they keep running the stale layer.
    Their owning deployments still reference the same image name, and IfNotPresent means
    the kubelet picks up the freshly loaded one."""
    deleted = 0
    for app in CEPH_DAEMON_APPS:
        for pod in kr8s.get("pods", namespace="rook-ceph", label_selector={"app": app}):
            log.info(f"Deleting pod {pod.name}...")
            pod.delete()
            deleted += 1

    if deleted:
        log.info(f"Deleted {deleted} Ceph daemon pod(s); waiting for them to be recreated.")
    else:
        log.warning("No Ceph daemon pods found to restart.")


# ==========================================
# Rook toolbox (ceph CLI access)
# ==========================================
# The fault layer needs the Ceph CLI for the things no CRD exposes: the
# `ms_inject_delay_*` cross-check (injecting slowness *inside* Ceph rather than in the
# network beneath it), `osd out/in` for real backfill, and pre/post cluster state
# capture for an experiment run.
TOOLBOX_DEPLOYMENT = "rook-ceph-tools"


def is_toolbox_deployed() -> bool:
    return _deployment_ready(TOOLBOX_DEPLOYMENT, "rook-ceph")


def deploy_toolbox() -> None:
    log.info("Deploying Rook toolbox (ceph CLI)...")
    apply_remote_yaml(f"{ROOK_EXAMPLES_URL}/toolbox.yaml")
    _wait_for_condition(
        "toolbox Deployment to be Ready",
        is_toolbox_deployed,
        timeout=300,
        interval=5,
    )
    log.info(f"[bold green]Toolbox ready:[/] {ceph('ceph', 'version')}", extra={"markup": True})


def _toolbox_pod() -> str:
    pods = [
        p for p in kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-tools"})
        if p.raw.get("status", {}).get("phase") == "Running"
    ]
    if not pods:
        raise RuntimeError("No running rook-ceph-tools pod — run `minirook toolbox` first.")
    return str(pods[0].name)


# Every mutating Ceph command, in order, so `experiment run` can write down exactly what it did
# to the cluster (runs/<id>/commands.sh). Appended to by `ceph(..., echo=True)`.
_CEPH_JOURNAL: list[str] = []


def ceph(*args: str, timeout: int = 120, check: bool = True, echo: bool = False) -> str:
    """Run a Ceph CLI command (`ceph`, `rados`, `radosgw-admin`, ...) in the toolbox pod
    and return its stdout.

    Pass check=False to tolerate a non-zero exit (e.g. probing whether a config option exists
    on this build), and echo=True for commands that *change* the cluster — those are printed at
    INFO so a run's log shows exactly what was sent to Ceph, in a form that can be pasted into
    the toolbox (or, as `./bin/ceph ...`, into a vstart tree). Reads are logged at DEBUG to keep
    the noise down.
    """
    pod = _toolbox_pod()
    rendered = shlex.join(args)
    if echo:
        _CEPH_JOURNAL.append(rendered)
        log.info(f"  [cyan]$ {rendered}[/]", extra={"markup": True})
    else:
        log.debug(f"$ {rendered}")
    result = subprocess.run(
        ["kubectl", "exec", "-n", "rook-ceph", pod, "--", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed ({result.returncode}): {result.stderr.strip()}")
    return result.stdout.strip()


def ceph_json(*args: str, timeout: int = 120) -> Any:
    """Same as `ceph`, with `--format json` appended and the output parsed."""
    return json.loads(ceph(*args, "--format", "json", timeout=timeout))


# ==========================================
# Object Store
# ==========================================
def _object_store_spec(**overrides: Any) -> dict[str, Any]:
    """The CephObjectStore spec shared by `deploy_object_store` and
    `reconfigure_object_store_for_keystone` (which adds `auth`/`protocols` via
    **overrides). Single source of truth so the pool layout, the gateway port and the
    RGW config knobs can't drift between the two call sites.

    Pools stay `replicated: size 1`: this rig exercises overload behaviour, not
    redundancy, and one copy per object makes the fault story exact — a request either
    touched a degraded OSD or it didn't, with no replica or EC-shard fan-out in between
    (docs/aop-fault-injection-testbench.md §7). pg_num is raised from Rook's default so
    objects actually spread across all OSD_COUNT devices; without it a handful of PGs
    could park most of the data on one OSD and "slow 1 of 6" would be a coin flip.
    """
    spec: dict[str, Any] = {
        "metadataPool": {"failureDomain": "osd", "replicated": {"size": 1}},
        "dataPool": {
            "failureDomain": "osd",
            "replicated": {"size": 1},
            # pg_autoscale_mode must be off, or the autoscaler immediately retargets an
            # empty pool back to its own minimum (observed: pg_num_target 32) and the
            # spread we asked for silently evaporates.
            "parameters": {"pg_num": "128", "pgp_num": "128", "pg_autoscale_mode": "off"},
        },
        "gateway": {
            "port": RGW_PORT,
            "instances": 1,
            "opsLogSidecar": {"resources": {"requests": {}, "limits": {}}},
            "resources": {"requests": {"memory": "512Mi"}, "limits": {"memory": RGW_MEM_LIMIT}},
            # Applied by Rook via `ceph config set`, so these are mutable at runtime —
            # `experiment` flips them per row of the Job-2 fix matrix.
            "rgwConfig": dict(RGW_AOP_CONFIG),
        },
    }
    spec.update(overrides)
    return spec


def deploy_object_store() -> None:
    log.info("Deploying CephObjectStore...")

    _apply(
        ConfigMap(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "rook-config-override", "namespace": "rook-ceph"},
                "data": {"config": "[client]\nrgw crypt require ssl = false\n\n[global]\ndebug rgw = 20\n"},
            }
        )
    )

    _apply(
        CephObjectStore(
            {
                "apiVersion": "ceph.rook.io/v1",
                "kind": "CephObjectStore",
                "metadata": {"name": "my-store", "namespace": "rook-ceph"},
                "spec": _object_store_spec(),
            }
        )
    )

    _wait_for_condition("CephObjectStore to become Ready", is_object_store_ready, timeout=300, interval=10)

    _apply(
        CephObjectStoreUser(
            {
                "apiVersion": "ceph.rook.io/v1",
                "kind": "CephObjectStoreUser",
                "metadata": {"name": "irq0", "namespace": "rook-ceph"},
                "spec": {"store": "my-store", "displayName": "Minikube S3 User"},
            }
        )
    )

    _apply(
        Ingress(
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "Ingress",
                "metadata": {
                    "name": "rook-ceph-rgw-ingress",
                    "namespace": "rook-ceph",
                    "annotations": {
                        "nginx.ingress.kubernetes.io/proxy-body-size": "0",
                        "nginx.ingress.kubernetes.io/proxy-request-buffering": "off",
                        "nginx.ingress.kubernetes.io/proxy-read-timeout": "600",
                        "nginx.ingress.kubernetes.io/ssl-redirect": "false",
                        "nginx.ingress.kubernetes.io/force-ssl-redirect": "false",
                    },
                },
                "spec": {
                    "ingressClassName": "nginx",
                    "rules": [
                        {
                            "host": "s3.local",
                            "http": {
                                "paths": [
                                    {
                                        "path": "/",
                                        "pathType": "Prefix",
                                        "backend": {
                                            "service": {
                                                "name": "rook-ceph-rgw-my-store",
                                                "port": {"number": RGW_PORT},
                                            }
                                        },
                                    }
                                ]
                            },
                        }
                    ],
                },
            }
        )
    )

    log.info("[bold green]Object store deployed![/bold green]", extra={"markup": True})


def get_object_store_credentials(store: str, user: str) -> tuple[str, str]:
    secret_name = f"rook-ceph-object-user-{store}-{user}"

    def _secret_ready() -> bool:
        secrets = list(kr8s.get("secrets", secret_name, namespace="rook-ceph"))
        return bool(secrets and secrets[0].raw.get("data", {}).get("AccessKey"))

    _wait_for_condition(f"credentials secret '{secret_name}'", _secret_ready, timeout=120, interval=5)

    [secret] = list(kr8s.get("secrets", secret_name, namespace="rook-ceph"))
    data = secret.raw["data"]
    return (
        base64.b64decode(data["AccessKey"]).decode(),
        base64.b64decode(data["SecretKey"]).decode(),
    )


# ==========================================
# Basic Smoke Tests
# ==========================================
def run_smoke_tests() -> None:
    log.info("Running S3 smoke tests...")
    log_rgw_version()

    access_key, secret_key = get_object_store_credentials("my-store", "irq0")

    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://localhost:{RGW_LOCAL_PORT}",
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
    )

    bucket = "smoke-test"
    key = "hello.txt"
    body = b"Hello from minirook smoke test!"

    s3.create_bucket(Bucket=bucket)
    log.info(f"[green]✓ Created bucket '{bucket}'[/]", extra={"markup": True})

    s3.put_object(Bucket=bucket, Key=key, Body=body)
    log.info(f"[green]✓ Uploaded object '{key}'[/]", extra={"markup": True})

    got = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert got == body, f"Body mismatch: {got!r}"
    log.info(f"[green]✓ Downloaded and verified '{key}'[/]", extra={"markup": True})

    listed = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket).get("Contents", [])]
    assert key in listed, f"Object not listed: {listed}"
    log.info(f"[green]✓ Listed objects: {listed}[/]", extra={"markup": True})

    s3.delete_object(Bucket=bucket, Key=key)
    s3.delete_bucket(Bucket=bucket)
    log.info(f"[green]✓ Cleaned up bucket '{bucket}'[/]", extra={"markup": True})

    log.info("[bold green]All smoke tests passed![/bold green]", extra={"markup": True})


# ==========================================
# OpenStack Setup
# ==========================================
def setup_openstack_namespace() -> None:
    log.info("Creating 'openstack' namespace...")
    _apply(
        Namespace(
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {"name": "openstack"},
            }
        )
    )

    log.info("Creating 'general' StorageClass (alias for minikube hostpath provisioner)...")
    _apply(
        StorageClass(
            {
                "apiVersion": "storage.k8s.io/v1",
                "kind": "StorageClass",
                "metadata": {"name": "general"},
                "provisioner": "k8s.io/minikube-hostpath",
                "volumeBindingMode": "Immediate",
                "reclaimPolicy": "Delete",
            }
        )
    )

    log.info("Labeling node(s) for openstack scheduling...")
    run_cmd(
        [
            "kubectl",
            "label",
            "node",
            "--all",
            "openstack-control-plane=enabled",
            "--overwrite",
        ]
    )


def _wait_for_app_pods(app: str, namespace: str = "openstack", timeout: int = 300) -> None:
    """Wait for pods matching app=<app> in <namespace> to all be Ready."""

    def _pods_ready() -> bool:
        pods = list(kr8s.get("pods", namespace=namespace, label_selector={"app": app}))
        svc_pods = [
            p
            for p in pods
            if not any(ref.get("kind") == "Job" for ref in p.raw.get("metadata", {}).get("ownerReferences", []))
        ]
        if not svc_pods:
            return False
        return all(
            any(
                c.get("type") == "Ready" and c.get("status") == "True"
                for c in p.raw.get("status", {}).get("conditions", [])
            )
            for p in svc_pods
        )

    _wait_for_condition(f"pods with app={app} to be Ready", _pods_ready, timeout=timeout, interval=5)


def deploy_mariadb() -> None:
    log.info("Deploying MariaDB...")

    probe_cmd = ["mysqladmin", "ping", "-h", "127.0.0.1", "-u", "root", "-ppassword"]

    # Persist /var/lib/mysql on a PVC. The minikube-hostpath provisioner stores PVC
    # data under /tmp/hostpath-provisioner, one of the few paths minikube keeps across
    # `minikube stop/start`. Without this, MariaDB runs on the container's ephemeral
    # writable layer and loses every database (keystone, barbican, ...) on restart.
    _apply(
        PersistentVolumeClaim(
            {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": "mariadb-data", "namespace": "openstack"},
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "storageClassName": "general",
                    "resources": {"requests": {"storage": "5Gi"}},
                },
            }
        )
    )

    _apply(
        Deployment(
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {
                    "name": "mariadb",
                    "namespace": "openstack",
                    "labels": {"app": "mariadb"},
                },
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": "mariadb"}},
                    # RWO volume: the old pod must release the PVC before the new one
                    # mounts it, so a rolling update would deadlock. Recreate instead.
                    "strategy": {"type": "Recreate"},
                    "template": {
                        "metadata": {"labels": {"app": "mariadb"}},
                        "spec": {
                            "containers": [
                                {
                                    "name": "mariadb",
                                    "image": "mariadb:10.6",
                                    "env": [{"name": "MARIADB_ROOT_PASSWORD", "value": "password"}],
                                    "ports": [{"containerPort": 3306}],
                                    "readinessProbe": {
                                        "exec": {"command": probe_cmd},
                                        "initialDelaySeconds": 5,
                                        "periodSeconds": 5,
                                    },
                                    "livenessProbe": {
                                        "exec": {"command": probe_cmd},
                                        "initialDelaySeconds": 15,
                                        "periodSeconds": 10,
                                    },
                                    "resources": {
                                        "requests": {"memory": "256Mi"},
                                        "limits": {"memory": "512Mi"},
                                    },
                                    "volumeMounts": [
                                        {"name": "data", "mountPath": "/var/lib/mysql"},
                                    ],
                                }
                            ],
                            "volumes": [
                                {"name": "data", "persistentVolumeClaim": {"claimName": "mariadb-data"}},
                            ],
                        },
                    },
                },
            }
        )
    )

    _apply(
        Service(
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {
                    "name": "mariadb",
                    "namespace": "openstack",
                },
                "spec": {
                    "type": "ClusterIP",
                    "selector": {"app": "mariadb"},
                    "ports": [{"port": 3306, "targetPort": 3306}],
                },
            }
        )
    )

    _wait_for_condition("MariaDB to be Ready", is_mariadb_deployed, timeout=120, interval=3)


KEYSTONE_CONF = """\
[DEFAULT]
debug = false
notification_format = basic

[database]
connection = mysql+pymysql://root:password@mariadb.openstack.svc.cluster.local/keystone

[token]
provider = fernet
"""


BARBICAN_CONF = """\
[DEFAULT]
host_href = http://barbican-api.openstack.svc.cluster.local:9311
bind_host = 0.0.0.0
bind_port = 9311

[database]
connection = mysql+pymysql://root:password@mariadb.openstack.svc.cluster.local/barbican

[secretstore]
enabled_secretstore_plugins = store_crypto

[crypto]
enabled_crypto_plugins = simple_crypto

[simple_crypto_plugin]
kek = dGhpcnR5X3R3b19ieXRlX2tleWJsYWhibGFoYmxhaGg=

[keystone_authtoken]
www_authenticate_uri = http://keystone-api.openstack.svc.cluster.local:5000
auth_url = http://keystone-api.openstack.svc.cluster.local:5000
memcached_servers =
auth_type = password
project_domain_name = Default
user_domain_name = Default
project_name = admin
username = admin
password = password
service_token_roles_required = true
"""


BARBICAN_PASTE_INI = """\
[composite:main]
use = egg:Paste#urlmap
/: barbican_version
/v1: barbican_api_keystone

[pipeline:barbican_version]
pipeline = cors versionapp

[pipeline:barbican_api_keystone]
pipeline = cors authtoken context apiapp

[app:apiapp]
paste.app_factory = barbican.api.app:create_main_app

[app:versionapp]
paste.app_factory = barbican.api.app:create_version_app

[filter:authtoken]
paste.filter_factory = keystonemiddleware.auth_token:filter_factory

[filter:context]
paste.filter_factory = barbican.api.middleware.context:ContextMiddleware.factory

[filter:cors]
paste.filter_factory = oslo_middleware.cors:filter_factory
oslo_config_project = barbican
"""


def deploy_keystone_native() -> None:
    """Deploy Keystone from the official Kolla multi-arch image.

    Architecture note: Fernet and credential keys are generated by an init
    container in the API Deployment (into emptyDir volumes shared with the
    main container), not by the bootstrap Job. Otherwise the Job's randomly
    generated keys would not be available to the API pod.
    """
    log.info("Deploying Keystone (Kolla image, ARM64-compatible)...")

    _apply(
        ConfigMap(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "keystone-config", "namespace": "openstack"},
                "data": {"keystone.conf": KEYSTONE_CONF},
            }
        )
    )

    create_db_script = (
        "set -e\n"
        'until mysqladmin ping -h mariadb.openstack.svc.cluster.local -u root -ppassword --silent; do\n'
        '  echo "waiting for mariadb..."; sleep 2;\n'
        'done\n'
        'mysql -h mariadb.openstack.svc.cluster.local -u root -ppassword '
        '-e "CREATE DATABASE IF NOT EXISTS keystone CHARACTER SET utf8"\n'
    )
    bootstrap_script = (
        "set -e\n"
        "keystone-manage fernet_setup --keystone-user root --keystone-group root\n"
        "keystone-manage credential_setup --keystone-user root --keystone-group root\n"
        "keystone-manage db_sync\n"
        "keystone-manage bootstrap "
        "--bootstrap-password=password "
        "--bootstrap-username=admin "
        "--bootstrap-project-name=admin "
        "--bootstrap-role-name=admin "
        "--bootstrap-service-name=keystone "
        "--bootstrap-admin-url=http://keystone-api.openstack.svc.cluster.local:5000 "
        "--bootstrap-public-url=http://keystone-api.openstack.svc.cluster.local:5000 "
        "--bootstrap-internal-url=http://keystone-api.openstack.svc.cluster.local:5000 "
        "--bootstrap-region-id=RegionOne\n"
    )

    _apply_job(
        {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": "keystone-bootstrap", "namespace": "openstack"},
            "spec": {
                "backoffLimit": 5,
                "template": {
                    "metadata": {"labels": {"app": "keystone-bootstrap"}},
                    "spec": {
                        "restartPolicy": "OnFailure",
                        "securityContext": {"runAsUser": 0},
                        "initContainers": [
                            {
                                "name": "create-db",
                                "image": "mariadb:10.6",
                                "command": ["bash", "-c", create_db_script],
                            },
                        ],
                        "containers": [
                            {
                                "name": "bootstrap",
                                "image": KEYSTONE_IMAGE,
                                "imagePullPolicy": "IfNotPresent",
                                "command": ["bash", "-c", bootstrap_script],
                                "volumeMounts": [
                                    {"name": "config", "mountPath": "/etc/keystone/keystone.conf",
                                     "subPath": "keystone.conf"},
                                    {"name": "fernet", "mountPath": "/etc/keystone/fernet-keys"},
                                    {"name": "credential", "mountPath": "/etc/keystone/credential-keys"},
                                ],
                            }
                        ],
                        "volumes": [
                            {"name": "config", "configMap": {"name": "keystone-config"}},
                            {"name": "fernet", "emptyDir": {}},
                            {"name": "credential", "emptyDir": {}},
                        ],
                    },
                },
            },
        }
    )
    _wait_for_job("keystone-bootstrap", "openstack", timeout=300)

    _apply(
        Deployment(
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {
                    "name": "keystone-api",
                    "namespace": "openstack",
                    "labels": {"app": "keystone-api"},
                },
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": "keystone-api"}},
                    "template": {
                        "metadata": {"labels": {"app": "keystone-api"}},
                        "spec": {
                            "securityContext": {"runAsUser": 0},
                            "initContainers": [
                                {
                                    "name": "fernet-setup",
                                    "image": KEYSTONE_IMAGE,
                                    "imagePullPolicy": "IfNotPresent",
                                    "command": [
                                        "bash", "-c",
                                        "keystone-manage fernet_setup --keystone-user root --keystone-group root && "
                                        "keystone-manage credential_setup --keystone-user root --keystone-group root",
                                    ],
                                    "volumeMounts": [
                                        {"name": "config", "mountPath": "/etc/keystone/keystone.conf",
                                         "subPath": "keystone.conf"},
                                        {"name": "fernet", "mountPath": "/etc/keystone/fernet-keys"},
                                        {"name": "credential", "mountPath": "/etc/keystone/credential-keys"},
                                    ],
                                }
                            ],
                            "containers": [
                                {
                                    "name": "keystone",
                                    "image": KEYSTONE_IMAGE,
                                    "imagePullPolicy": "IfNotPresent",
                                    "command": [
                                        "uwsgi",
                                        "--http", "0.0.0.0:5000",
                                        "--master",
                                        "--processes", "2",
                                        "--enable-threads",
                                        "--module", "keystone.server.wsgi:initialize_public_application()",
                                        "--die-on-term",
                                    ],
                                    "ports": [{"containerPort": 5000}],
                                    "volumeMounts": [
                                        {"name": "config", "mountPath": "/etc/keystone/keystone.conf",
                                         "subPath": "keystone.conf"},
                                        {"name": "fernet", "mountPath": "/etc/keystone/fernet-keys"},
                                        {"name": "credential", "mountPath": "/etc/keystone/credential-keys"},
                                    ],
                                    "readinessProbe": {
                                        "httpGet": {"path": "/v3", "port": 5000},
                                        "initialDelaySeconds": 5,
                                        "periodSeconds": 5,
                                    },
                                    "resources": {
                                        "requests": {"memory": "256Mi"},
                                        "limits": {"memory": "768Mi"},
                                    },
                                }
                            ],
                            "volumes": [
                                {"name": "config", "configMap": {"name": "keystone-config"}},
                                {"name": "fernet", "emptyDir": {}},
                                {"name": "credential", "emptyDir": {}},
                            ],
                        },
                    },
                },
            }
        )
    )

    _apply(
        Service(
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": "keystone-api", "namespace": "openstack"},
                "spec": {
                    "type": "ClusterIP",
                    "selector": {"app": "keystone-api"},
                    "ports": [{"port": 5000, "targetPort": 5000}],
                },
            }
        )
    )

    _wait_for_app_pods("keystone-api", "openstack", timeout=300)
    log.info("[bold green]Keystone deployed.[/bold green]", extra={"markup": True})


def deploy_barbican_native() -> None:
    log.info("Deploying Barbican (Kolla image, ARM64-compatible)...")

    _apply(
        ConfigMap(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "barbican-config", "namespace": "openstack"},
                "data": {
                    "barbican.conf": BARBICAN_CONF,
                    "barbican-api-paste.ini": BARBICAN_PASTE_INI,
                },
            }
        )
    )

    create_db_script = (
        "set -e\n"
        'until mysqladmin ping -h mariadb.openstack.svc.cluster.local -u root -ppassword --silent; do\n'
        '  echo "waiting for mariadb..."; sleep 2;\n'
        'done\n'
        'mysql -h mariadb.openstack.svc.cluster.local -u root -ppassword '
        '-e "CREATE DATABASE IF NOT EXISTS barbican CHARACTER SET utf8"\n'
    )
    bootstrap_script = (
        "set -e\n"
        "barbican-manage db upgrade\n"
    )

    _apply_job(
        {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": "barbican-bootstrap", "namespace": "openstack"},
            "spec": {
                "backoffLimit": 5,
                "template": {
                    "metadata": {"labels": {"app": "barbican-bootstrap"}},
                    "spec": {
                        "restartPolicy": "OnFailure",
                        "securityContext": {"runAsUser": 0},
                        "initContainers": [
                            {
                                "name": "create-db",
                                "image": "mariadb:10.6",
                                "command": ["bash", "-c", create_db_script],
                            },
                        ],
                        "containers": [
                            {
                                "name": "bootstrap",
                                "image": BARBICAN_IMAGE,
                                "imagePullPolicy": "IfNotPresent",
                                "command": ["bash", "-c", bootstrap_script],
                                "volumeMounts": [
                                    {
                                        "name": "config",
                                        "mountPath": "/etc/barbican/barbican.conf",
                                        "subPath": "barbican.conf",
                                    },
                                    {
                                        "name": "config",
                                        "mountPath": "/etc/barbican/barbican-api-paste.ini",
                                        "subPath": "barbican-api-paste.ini",
                                    },
                                ],
                            }
                        ],
                        "volumes": [
                            {"name": "config", "configMap": {"name": "barbican-config"}},
                        ],
                    },
                },
            },
        }
    )
    _wait_for_job("barbican-bootstrap", "openstack", timeout=300)

    _apply(
        Deployment(
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {
                    "name": "barbican-api",
                    "namespace": "openstack",
                    "labels": {"app": "barbican-api"},
                },
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": "barbican-api"}},
                    "template": {
                        "metadata": {"labels": {"app": "barbican-api"}},
                        "spec": {
                            "securityContext": {"runAsUser": 0},
                            "containers": [
                                {
                                    "name": "barbican",
                                    "image": BARBICAN_IMAGE,
                                    "imagePullPolicy": "IfNotPresent",
                                    "command": [
                                        "uwsgi",
                                        "--http", "0.0.0.0:9311",
                                        "--master",
                                        "--processes", "2",
                                        "--paste", "config:/etc/barbican/barbican-api-paste.ini",
                                        "--die-on-term",
                                    ],
                                    "ports": [{"containerPort": 9311}],
                                    "volumeMounts": [
                                        {
                                            "name": "config",
                                            "mountPath": "/etc/barbican/barbican.conf",
                                            "subPath": "barbican.conf",
                                        },
                                        {
                                            "name": "config",
                                            "mountPath": "/etc/barbican/barbican-api-paste.ini",
                                            "subPath": "barbican-api-paste.ini",
                                        },
                                    ],
                                    "readinessProbe": {
                                        "httpGet": {"path": "/", "port": 9311},
                                        "initialDelaySeconds": 5,
                                        "periodSeconds": 5,
                                    },
                                    "resources": {
                                        "requests": {"memory": "256Mi"},
                                        "limits": {"memory": "768Mi"},
                                    },
                                }
                            ],
                            "volumes": [
                                {"name": "config", "configMap": {"name": "barbican-config"}},
                            ],
                        },
                    },
                },
            }
        )
    )

    _apply(
        Service(
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": "barbican-api", "namespace": "openstack"},
                "spec": {
                    "type": "ClusterIP",
                    "selector": {"app": "barbican-api"},
                    "ports": [{"port": 9311, "targetPort": 9311}],
                },
            }
        )
    )

    _wait_for_app_pods("barbican-api", "openstack", timeout=300)
    log.info("[bold green]Barbican deployed.[/bold green]", extra={"markup": True})


# NOTE: MariaDB is deployed directly via deploy_mariadb() from the `mariadb` DAG node
# in main(); the storage-provisioner / default-storageclass addons it needs are now
# enabled up front in start_minikube() (all minikube-CLI mutations kept in one serial
# step so the rest of the rollout can run concurrently).


# ==========================================
# Monitoring (kube-prometheus-stack)
# ==========================================
# Note: this is the only remaining helm-managed component. The
# kube-prometheus-stack chart's images (prometheus, grafana,
# kube-state-metrics, prometheus-operator) are multi-arch, so the ARM64
# concern that drove the openstack-helm removal does not apply here.
def _fetch_ceph_dashboard(name: str) -> str:
    url = (
        f"https://raw.githubusercontent.com/ceph/ceph/{CEPH_DASHBOARD_TAG}"
        f"/monitoring/ceph-mixin/dashboards_out/{name}.json"
    )
    log.info(f"Fetching Ceph dashboard '{name}' from {CEPH_DASHBOARD_TAG}...")
    resp = httpx.get(url, timeout=30)
    resp.raise_for_status()
    return resp.text


def _rook_ceph_service_monitor(name: str, app_label: str, port_name: str) -> ServiceMonitor:
    # Rook v1.15 enables the mgr prometheus module and rolls out rook-ceph-exporter
    # when spec.monitoring.enabled=true, but does NOT create ServiceMonitors —
    # callers must apply them. We hand-roll two minimal ones.
    return ServiceMonitor(
        {
            "apiVersion": "monitoring.coreos.com/v1",
            "kind": "ServiceMonitor",
            "metadata": {"name": name, "namespace": "rook-ceph"},
            "spec": {
                "namespaceSelector": {"matchNames": ["rook-ceph"]},
                "selector": {"matchLabels": {"app": app_label}},
                # No explicit interval — inherits Prometheus' global scrapeInterval (10s).
                "endpoints": [{"port": port_name, "path": "/metrics"}],
            },
        }
    )


def _ceph_dashboard_configmap(name: str, json_str: str) -> ConfigMap:
    return ConfigMap(
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": f"ceph-dashboard-{name}",
                "namespace": MONITORING_NAMESPACE,
                "labels": {"grafana_dashboard": "1"},
            },
            "data": {f"{name}.json": json_str},
        }
    )


def apply_local_grafana_dashboards() -> None:
    """Auto-deploy every *.json dashboard dropped in ./dashboards/.

    Each file becomes a ConfigMap labeled grafana_dashboard=1 in the monitoring
    namespace; the kube-prometheus-stack Grafana sidecar watches for that label and
    imports/updates the dashboards live (see the grafana.sidecar.dashboards.* settings
    in deploy_prom_stack). Just drop a .json in the folder and re-run — no restart needed.
    """
    files = sorted(GRAFANA_DASHBOARDS_DIR.glob("*.json"))
    if not files:
        log.info(f"No custom dashboards in {GRAFANA_DASHBOARDS_DIR}, skipping.")
        return

    log.info(f"Deploying {len(files)} custom Grafana dashboard(s) from {GRAFANA_DASHBOARDS_DIR}...")
    for path in files:
        # ConfigMap names must be DNS-1123 labels; slugify the file stem.
        slug = re.sub(r"[^a-z0-9-]+", "-", path.stem.lower()).strip("-") or "dashboard"
        _apply(
            ConfigMap(
                {
                    "apiVersion": "v1",
                    "kind": "ConfigMap",
                    "metadata": {
                        "name": f"custom-dashboard-{slug}",
                        "namespace": MONITORING_NAMESPACE,
                        "labels": {"grafana_dashboard": "1"},
                    },
                    "data": {path.name: path.read_text()},
                }
            )
        )
        log.info(f"  [green]✓ {path.name}[/]", extra={"markup": True})


def deploy_prom_stack() -> None:
    """Install kube-prometheus-stack. Independent of Rook — only needs the K8s
    API. Registers the monitoring.coreos.com CRDs (PodMonitor, ServiceMonitor)
    that mtail and `deploy_rook_monitoring` consume."""
    log.info("Deploying kube-prometheus-stack...")

    log.info("Adding prometheus-community Helm repository...")
    run_cmd([
        "helm", "repo", "add", "prometheus-community",
        "https://prometheus-community.github.io/helm-charts",
        "--force-update",
    ])
    run_cmd(["helm", "repo", "update", "prometheus-community"])

    # Ensure namespace exists before applying dashboards into it.
    _apply(
        Namespace(
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {"name": MONITORING_NAMESPACE},
            }
        )
    )

    log.info("Installing kube-prometheus-stack (Prometheus + Grafana + kube-state-metrics)...")
    set_args: list[str] = []
    for key, value in [
        ("alertmanager.enabled", "false"),
        ("nodeExporter.enabled", "false"),
        ("prometheus-node-exporter.enabled", "false"),
        # Discover ServiceMonitors / PodMonitors across all namespaces (so
        # Rook's ServiceMonitor in rook-ceph is picked up).
        ("prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues", "false"),
        ("prometheus.prometheusSpec.podMonitorSelectorNilUsesHelmValues", "false"),
        # Tight scrape + evaluation cadence for a dev rig — we want fresh
        # data within ~10 seconds of generating it. Targets that don't
        # specify their own interval inherit the global scrapeInterval.
        ("prometheus.prometheusSpec.scrapeInterval", "10s"),
        ("prometheus.prometheusSpec.scrapeTimeout", "10s"),
        ("prometheus.prometheusSpec.evaluationInterval", "10s"),
        # Dial defaults down for a single-node minikube dev rig.
        ("prometheus.prometheusSpec.retention", "12h"),
        ("prometheus.prometheusSpec.resources.requests.memory", "256Mi"),
        ("prometheus.prometheusSpec.resources.limits.memory", "768Mi"),
        # Accept Prometheus remote-write pushes (used by k6 TestRuns).
        ("prometheus.prometheusSpec.enableRemoteWriteReceiver", "true"),
        # Native histograms — k6 emits trend metrics as native histograms when
        # K6_PROMETHEUS_RW_TREND_AS_NATIVE_HISTOGRAM=true; Prometheus must
        # opt-in to ingest+query them.
        ("prometheus.prometheusSpec.enableFeatures[0]", "native-histograms"),
        ("grafana.adminPassword", "admin"),
        ("grafana.resources.requests.memory", "128Mi"),
        ("grafana.resources.limits.memory", "384Mi"),
        # Grafana sidecar that auto-imports labeled ConfigMap dashboards.
        ("grafana.sidecar.dashboards.enabled", "true"),
        ("grafana.sidecar.dashboards.searchNamespace", "ALL"),
        ("grafana.sidecar.dashboards.label", "grafana_dashboard"),
        ("kube-state-metrics.resources.requests.memory", "64Mi"),
        ("kube-state-metrics.resources.limits.memory", "128Mi"),
    ]:
        set_args.extend(["--set", f"{key}={value}"])

    run_cmd([
        "helm", "upgrade", "--install", "kube-prometheus-stack",
        "prometheus-community/kube-prometheus-stack",
        "--namespace", MONITORING_NAMESPACE,
        "--create-namespace",
        "--timeout", "10m",
        *set_args,
    ])

    apply_local_grafana_dashboards()

    # The chart uses 'app.kubernetes.io/name=grafana' rather than 'app=grafana',
    # so _wait_for_app_pods (keyed on 'app') won't find these pods. Wait on
    # the Deployment readiness instead.
    _wait_for_condition(
        "Grafana Deployment to be Ready",
        lambda: _deployment_ready("kube-prometheus-stack-grafana", MONITORING_NAMESPACE),
        timeout=600,
        interval=5,
    )
    log.info("[bold green]Prometheus stack deployed.[/bold green]", extra={"markup": True})


def deploy_rook_monitoring() -> None:
    """Wire Rook-Ceph into the Prometheus stack: enable the CephCluster's
    exporter, apply the ServiceMonitors Rook v1.15 no longer auto-creates, and
    load the upstream Ceph Grafana dashboards. Requires both the prom stack
    (for the ServiceMonitor CRD) and a healthy CephCluster."""
    log.info("Enabling Rook monitoring on CephCluster...")
    [cluster] = list(kr8s.get("cephclusters", namespace="rook-ceph"))
    cluster.patch({"spec": {"monitoring": {
        "enabled": True,
        "exporter": {
            "perfCountersPrioLimit": 2,
            "statsPeriodSeconds": 5,
        },
    }}})

    log.info("Applying ServiceMonitors for rook-ceph-mgr and rook-ceph-exporter...")
    _apply(_rook_ceph_service_monitor("rook-ceph-mgr", "rook-ceph-mgr", "http-metrics"))
    _apply(_rook_ceph_service_monitor(
        "rook-ceph-exporter", "rook-ceph-exporter", "ceph-exporter-http-metrics",
    ))

    log.info("Loading upstream Ceph Grafana dashboards as ConfigMaps...")
    for dash in CEPH_DASHBOARDS:
        body = _fetch_ceph_dashboard(dash)
        _apply(_ceph_dashboard_configmap(dash, body))

    log.info("[bold green]Rook monitoring integration applied.[/bold green]", extra={"markup": True})


# ==========================================
# mtail (RGW log → Prometheus metrics)
# ==========================================
def _load_mtail_progs() -> dict[str, str]:
    progs = {p.name: p.read_text() for p in sorted(MTAIL_PROGS_DIR.glob("*.mtail"))}
    if not progs:
        raise RuntimeError(f"No .mtail programs found in {MTAIL_PROGS_DIR}")
    return progs


def apply_mtail_progs_configmap() -> None:
    progs = _load_mtail_progs()
    log.info(f"Applying mtail-progs ConfigMap ({len(progs)} program(s): {', '.join(progs)})")
    _apply(
        Namespace(
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {"name": MONITORING_NAMESPACE},
            }
        )
    )
    _apply(
        ConfigMap(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "mtail-progs", "namespace": MONITORING_NAMESPACE},
                "data": progs,
            }
        )
    )


def deploy_mtail() -> None:
    log.info("Deploying mtail (RGW beast log -> Prometheus metrics)...")
    apply_mtail_progs_configmap()

    _apply(
        DaemonSet(
            {
                "apiVersion": "apps/v1",
                "kind": "DaemonSet",
                "metadata": {
                    "name": "mtail",
                    "namespace": MONITORING_NAMESPACE,
                    "labels": {"app": "mtail"},
                },
                "spec": {
                    "selector": {"matchLabels": {"app": "mtail"}},
                    "template": {
                        "metadata": {"labels": {"app": "mtail"}},
                        "spec": {
                            "containers": [
                                {
                                    "name": "mtail",
                                    "image": MTAIL_IMAGE,
                                    "imagePullPolicy": "IfNotPresent",
                                    "args": [
                                        "--logtostderr",
                                        "--port", str(MTAIL_METRICS_PORT),
                                        "--progs", "/etc/mtail/progs",
                                        "--logs", "/var/log/containers/rook-ceph-rgw-*.log",
                                        "--logs", "/var/log/containers/keystone-api-*.log",
                                        "--logs", "/var/log/containers/barbican-api-*.log",
                                    ],
                                    "ports": [
                                        {"name": "metrics", "containerPort": MTAIL_METRICS_PORT},
                                    ],
                                    "volumeMounts": [
                                        {"name": "progs", "mountPath": "/etc/mtail/progs", "readOnly": True},
                                        {"name": "varlog", "mountPath": "/var/log/containers", "readOnly": True},
                                        # On minikube w/ docker driver, the symlink chain is:
                                        #   /var/log/containers/<p>.log -> /var/log/pods/<p>/<c>/0.log
                                        #   /var/log/pods/<p>/<c>/0.log -> /var/lib/docker/containers/<id>/<id>-json.log
                                        # mtail's stat() follows both hops, so all three paths must be mounted.
                                        {"name": "varlogpods", "mountPath": "/var/log/pods", "readOnly": True},
                                        {
                                            "name": "dockercontainers",
                                            "mountPath": "/var/lib/docker/containers",
                                            "readOnly": True,
                                        },
                                    ],
                                    "resources": {
                                        "requests": {"memory": "64Mi", "cpu": "20m"},
                                        "limits": {"memory": "256Mi"},
                                    },
                                    "securityContext": {
                                        "readOnlyRootFilesystem": True,
                                        "runAsNonRoot": False,  # /var/log/pods is root-owned on minikube
                                        "runAsUser": 0,
                                    },
                                }
                            ],
                            "volumes": [
                                {"name": "progs", "configMap": {"name": "mtail-progs"}},
                                {"name": "varlog", "hostPath": {"path": "/var/log/containers", "type": "Directory"}},
                                {"name": "varlogpods", "hostPath": {"path": "/var/log/pods", "type": "Directory"}},
                                {
                                    "name": "dockercontainers",
                                    "hostPath": {"path": "/var/lib/docker/containers", "type": "Directory"},
                                },
                            ],
                            "tolerations": [
                                {"operator": "Exists"},  # schedule on any node, incl. control-plane (minikube)
                            ],
                        },
                    },
                },
            }
        )
    )

    _apply(
        Service(
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {
                    "name": "mtail",
                    "namespace": MONITORING_NAMESPACE,
                    "labels": {"app": "mtail"},
                },
                "spec": {
                    "type": "ClusterIP",
                    "selector": {"app": "mtail"},
                    "ports": [
                        {"name": "metrics", "port": MTAIL_METRICS_PORT, "targetPort": MTAIL_METRICS_PORT},
                    ],
                },
            }
        )
    )

    _apply(
        PodMonitor(
            {
                "apiVersion": "monitoring.coreos.com/v1",
                "kind": "PodMonitor",
                "metadata": {
                    "name": "mtail",
                    "namespace": MONITORING_NAMESPACE,
                    "labels": {"app": "mtail"},
                },
                "spec": {
                    "namespaceSelector": {"matchNames": [MONITORING_NAMESPACE]},
                    "selector": {"matchLabels": {"app": "mtail"}},
                    "podMetricsEndpoints": [
                        # No explicit interval — inherits Prometheus' global
                        # scrapeInterval (10s, set in deploy_prom_stack).
                        {"port": "metrics"},
                    ],
                },
            }
        )
    )

    _wait_for_condition("mtail DaemonSet to be Ready", is_mtail_deployed, timeout=300, interval=5)
    log.info("[bold green]mtail deployed.[/bold green]", extra={"markup": True})

# k6 Load Testing
# ==========================================
def is_k6_operator_deployed() -> bool:
    return _deployment_ready("k6-operator-controller-manager", K6_OPERATOR_NAMESPACE)


def _fetch_k6_dashboard() -> str:
    log.info(f"Fetching k6 Grafana dashboard from {K6_DASHBOARD_URL}...")
    resp = httpx.get(K6_DASHBOARD_URL, timeout=30, follow_redirects=True)
    resp.raise_for_status()
    return resp.text


def _k6_dashboard_configmap(json_str: str) -> ConfigMap:
    return ConfigMap(
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "k6-grafana-dashboard",
                "namespace": MONITORING_NAMESPACE,
                "labels": {"grafana_dashboard": "1"},
            },
            "data": {"k6-prometheus.json": json_str},
        }
    )


def install_k6_operator() -> None:
    log.info("Installing k6-operator...")

    log.info("Adding grafana Helm repository...")
    run_cmd([
        "helm", "repo", "add", "grafana",
        "https://grafana.github.io/helm-charts",
        "--force-update",
    ])
    run_cmd(["helm", "repo", "update", "grafana"])

    # The k6-operator chart templates its own Namespace resource (namespace.create,
    # default true). That fights a pre-existing namespace two ways: --create-namespace
    # errors with "already exists", and even without it the chart can't adopt a
    # namespace lacking Helm ownership metadata. So disable the chart's namespace
    # creation and manage both namespaces ourselves via the idempotent _apply, which
    # adopts a pre-existing namespace regardless of ownership labels.
    for ns in (K6_OPERATOR_NAMESPACE, K6_NAMESPACE):
        _apply(
            Namespace(
                {
                    "apiVersion": "v1",
                    "kind": "Namespace",
                    "metadata": {"name": ns},
                }
            )
        )

    log.info(f"Installing k6-operator into {K6_OPERATOR_NAMESPACE}...")
    run_cmd([
        "helm", "upgrade", "--install", "k6-operator",
        "grafana/k6-operator",
        "--namespace", K6_OPERATOR_NAMESPACE,
        "--set", "namespace.create=false",
        "--timeout", "5m",
    ])

    _wait_for_condition(
        "k6-operator Deployment to be Ready",
        lambda: _deployment_ready("k6-operator-controller-manager", K6_OPERATOR_NAMESPACE),
        timeout=300,
        interval=5,
    )

    log.info("Importing k6 Grafana dashboard...")
    try:
        _apply(_k6_dashboard_configmap(_fetch_k6_dashboard()))
    except Exception as e:
        # Dashboard import is a nice-to-have; don't block install on grafana.com fetch failure.
        log.warning(f"Could not import k6 Grafana dashboard: {e}")

    log.info("[bold green]k6-operator installed.[/bold green]", extra={"markup": True})


def _k6_script_dir() -> str:
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), "k6")


def _load_k6_scripts() -> dict[str, str]:
    """Read every .js file under ./k6/ into a {filename: contents} map for a ConfigMap."""
    scripts_dir = _k6_script_dir()
    out: dict[str, str] = {}
    for fn in os.listdir(scripts_dir):
        if fn.endswith(".js"):
            with open(os.path.join(scripts_dir, fn)) as f:
                out[fn] = f.read()
    if not out:
        raise RuntimeError(f"No .js files found under {scripts_dir}")
    return out


def _ensure_k6_namespace() -> None:
    _apply(
        Namespace(
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {"name": K6_NAMESPACE},
            }
        )
    )


def _apply_k6_scripts_configmap(name: str) -> None:
    _apply(
        ConfigMap(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": name, "namespace": K6_NAMESPACE},
                "data": _load_k6_scripts(),
            }
        )
    )


def _testrun_phase(name: str) -> str:
    runs = list(kr8s.get("testruns", name, namespace=K6_NAMESPACE))
    if not runs:
        return ""
    return str(runs[0].raw.get("status", {}).get("stage", ""))


_VERDICT_BEGIN = "===MINIROOK_VERDICT==="
_VERDICT_END = "===END_MINIROOK_VERDICT==="


def _stream_k6_logs(testrun_name: str) -> str:
    """Stream runner logs to stdout AND return the captured text so callers
    can parse the MINIROOK_VERDICT block. Returns "" on error."""
    log.info(f"Runner logs for TestRun '{testrun_name}':")
    try:
        proc = subprocess.run(
            ["kubectl", "logs", "-n", K6_NAMESPACE, "-l", f"k6_cr={testrun_name}", "--tail=-1"],
            check=False,
            capture_output=True,
            text=True,
        )
    except Exception as e:
        log.warning(f"Failed to fetch k6 logs: {e}")
        return ""
    # Tee to stdout so the user still sees the full run output.
    if proc.stdout:
        print(proc.stdout, end="")
    if proc.stderr:
        print(proc.stderr, end="", file=sys.stderr)
    return proc.stdout or ""


def _parse_k6_verdict(logs: str) -> dict[str, Any] | None:
    """Extract the JSON verdict emitted by mixed.js handleSummary().
    Returns None if no verdict block is present (e.g. older script, or
    target other than 'mixed')."""
    begin = logs.rfind(_VERDICT_BEGIN)
    if begin < 0:
        return None
    end = logs.find(_VERDICT_END, begin)
    if end < 0:
        return None
    payload = logs[begin + len(_VERDICT_BEGIN) : end].strip()
    try:
        parsed = json.loads(payload)
    except json.JSONDecodeError as e:
        log.warning(f"Could not parse k6 verdict block: {e}")
        return None
    if not isinstance(parsed, dict):
        log.warning(f"k6 verdict block was {type(parsed).__name__}, expected an object")
        return None
    verdict: dict[str, Any] = parsed
    return verdict


_K6_RUN_TARGETS = ("rgw-native", "rgw-keystone", "barbican", "mixed")


@contextmanager
def _openstack_urls() -> Generator[tuple[str, str]]:
    """Open the keystone+barbican port-forwards once and yield their base URLs."""
    with (
        port_forward("keystone-api", "openstack", KEYSTONE_LOCAL_PORT, 5000),
        port_forward("barbican-api", "openstack", BARBICAN_LOCAL_PORT, 9311),
    ):
        yield f"http://localhost:{KEYSTONE_LOCAL_PORT}", f"http://localhost:{BARBICAN_LOCAL_PORT}"


def _fetch_kms_key() -> str | None:
    """The SSE-KMS key, or None when Barbican has none yet."""
    with _openstack_urls() as (keystone_url, barbican_url):
        return _get_barbican_kms_key(keystone_url, barbican_url)


def _fetch_ec2_and_kms() -> tuple[str, str, str | None]:
    """EC2 access/secret plus the optional KMS key.

    The EC2 pair is non-optional by construction: `_get_ec2_credentials` raises when the user
    or credential is missing. Splitting this out of the old combined helper is what lets callers
    use the values without an `assert ... is not None` dance.
    """
    with _openstack_urls() as (keystone_url, barbican_url):
        access, secret = _get_ec2_credentials(keystone_url)
        return access, secret, _get_barbican_kms_key(keystone_url, barbican_url)


def _mixed_bucket_names(count: int) -> list[str]:
    """The canonical naming convention shared by prepare/run/teardown."""
    if count < 1:
        raise ValueError(f"buckets must be >= 1 (got {count})")
    if count == 1:
        return [K6_S3_BUCKET]
    return [f"{K6_S3_BUCKET}-{i}" for i in range(count)]


def _setup_mixed_workload(
    count: int, sse_mode: str
) -> tuple[str, str, list[tuple[str, str | None]]]:
    """Create N buckets in RGW (optionally with per-bucket Barbican-backed SSE-KMS).

    Opens keystone, barbican, and RGW port-forwards for the duration of the
    setup. For each bucket creates a fresh Barbican secret iff sse_mode is
    'request' or 'bucket'; for 'bucket' also calls PutBucketEncryption so RGW
    encrypts all writes server-side.

    Returns (ec2_access, ec2_secret, [(bucket_name, kms_key_uuid_or_None), ...]).
    """
    if sse_mode not in ("none", "request", "bucket"):
        raise ValueError(f"Invalid sse_mode '{sse_mode}'")
    bucket_names = _mixed_bucket_names(count)

    with (
        port_forward("keystone-api", "openstack", KEYSTONE_LOCAL_PORT, 5000),
        port_forward("barbican-api", "openstack", BARBICAN_LOCAL_PORT, 9311),
        port_forward("rook-ceph-rgw-my-store", "rook-ceph", RGW_LOCAL_PORT, RGW_PORT),
    ):
        keystone_url = f"http://localhost:{KEYSTONE_LOCAL_PORT}"
        barbican_url = f"http://localhost:{BARBICAN_LOCAL_PORT}"
        ec2_access, ec2_secret = _get_ec2_credentials(keystone_url)

        token: str | None = None
        rgwcrypt_user_id: str | None = None
        if sse_mode != "none":
            token = _ks_token(keystone_url, "admin", "password", "admin")
            # Resolve once — every Barbican secret we create needs an ACL
            # grant to this user so RGW can read the key at request time.
            r = httpx.get(
                f"{keystone_url}/v3/users",
                headers={"X-Auth-Token": token},
                params={"name": "rgwcrypt"},
            )
            r.raise_for_status()
            users = r.json()["users"]
            if not users:
                raise RuntimeError(
                    "Keystone user 'rgwcrypt' not found — was setup_keystone run?"
                )
            rgwcrypt_user_id = users[0]["id"]

        s3 = boto3.client(
            "s3",
            endpoint_url=f"http://localhost:{RGW_LOCAL_PORT}",
            aws_access_key_id=ec2_access,
            aws_secret_access_key=ec2_secret,
            region_name="us-east-1",
        )

        log.info(f"Preparing {count} bucket(s) with sse_mode={sse_mode}")
        bucket_specs: list[tuple[str, str | None]] = []
        for i, name in enumerate(bucket_names):
            try:
                s3.create_bucket(Bucket=name)
                log.info(f"  Created bucket '{name}'")
            except ClientError as e:
                code = e.response.get("Error", {}).get("Code", "")
                if code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                    raise
                log.info(f"  Reusing existing bucket '{name}'")

            # In `bucket` mode, reuse the KMS UUID from the bucket's existing
            # encryption config if present — that's the whole point of running
            # `k6 prepare-buckets` once and then many `k6 run mixed`s. Falls
            # back to creating a fresh Barbican secret only when missing.
            kms_id: str | None = None
            if sse_mode == "bucket":
                kms_id = _get_existing_bucket_kms(s3, name)
                if kms_id:
                    log.info(f"  Reusing existing SSE-KMS key {kms_id} on '{name}'")
            if sse_mode != "none" and kms_id is None:
                assert token is not None and rgwcrypt_user_id is not None
                secret_name = f"{name}-kms-{int(time.time())}-{i}"
                kms_id = _create_barbican_secret(
                    barbican_url, token, secret_name, rgwcrypt_user_id
                )
                log.info(f"  Created Barbican secret {kms_id} for bucket '{name}'")
            if sse_mode == "bucket" and kms_id:
                s3.put_bucket_encryption(
                    Bucket=name,
                    ServerSideEncryptionConfiguration={
                        "Rules": [
                            {
                                "ApplyServerSideEncryptionByDefault": {
                                    "SSEAlgorithm": "aws:kms",
                                    "KMSMasterKeyID": kms_id,
                                },
                                "BucketKeyEnabled": True,
                            }
                        ]
                    },
                )
                log.info(f"  Default SSE-KMS set on '{name}'")
            bucket_specs.append((name, kms_id))

        return ec2_access, ec2_secret, bucket_specs


def _get_existing_bucket_kms(s3: Any, bucket: str) -> str | None:
    """Return the KMSMasterKeyID currently set on the bucket's default
    encryption config, or None if no encryption is configured."""
    try:
        cfg = s3.get_bucket_encryption(Bucket=bucket)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("ServerSideEncryptionConfigurationNotFoundError", "NoSuchBucket"):
            return None
        raise
    rules = cfg.get("ServerSideEncryptionConfiguration", {}).get("Rules", [])
    for rule in rules:
        default = rule.get("ApplyServerSideEncryptionByDefault", {})
        if default.get("SSEAlgorithm") == "aws:kms":
            kid = default.get("KMSMasterKeyID")
            if kid:
                return str(kid)
    return None


def _teardown_mixed_workload(count: int, purge_secrets: bool) -> None:
    """Delete the k6-bench bucket(s) and (optionally) the Barbican secrets
    referenced by their default-encryption config."""
    bucket_names = _mixed_bucket_names(count)
    with (
        port_forward("keystone-api", "openstack", KEYSTONE_LOCAL_PORT, 5000),
        port_forward("barbican-api", "openstack", BARBICAN_LOCAL_PORT, 9311),
        port_forward("rook-ceph-rgw-my-store", "rook-ceph", RGW_LOCAL_PORT, RGW_PORT),
    ):
        keystone_url = f"http://localhost:{KEYSTONE_LOCAL_PORT}"
        barbican_url = f"http://localhost:{BARBICAN_LOCAL_PORT}"
        ec2_access, ec2_secret = _get_ec2_credentials(keystone_url)
        s3 = boto3.client(
            "s3",
            endpoint_url=f"http://localhost:{RGW_LOCAL_PORT}",
            aws_access_key_id=ec2_access,
            aws_secret_access_key=ec2_secret,
            region_name="us-east-1",
        )

        token: str | None = None
        if purge_secrets:
            token = _ks_token(keystone_url, "admin", "password", "admin")

        log.info(f"Tearing down {len(bucket_names)} bucket(s); purge_secrets={purge_secrets}")
        for name in bucket_names:
            kms_id: str | None = None
            if purge_secrets:
                kms_id = _get_existing_bucket_kms(s3, name)

            deleted_objects = 0
            try:
                paginator = s3.get_paginator("list_objects_v2")
                for page in paginator.paginate(Bucket=name):
                    objs = page.get("Contents") or []
                    if not objs:
                        continue
                    s3.delete_objects(
                        Bucket=name,
                        Delete={"Objects": [{"Key": o["Key"]} for o in objs], "Quiet": True},
                    )
                    deleted_objects += len(objs)
                s3.delete_bucket(Bucket=name)
                log.info(f"  Deleted bucket '{name}' ({deleted_objects} objects removed)")
            except ClientError as e:
                code = e.response.get("Error", {}).get("Code", "")
                if code == "NoSuchBucket":
                    log.info(f"  Bucket '{name}' already absent")
                else:
                    log.warning(f"  Failed to delete bucket '{name}': {e}")

            if purge_secrets and kms_id and token:
                try:
                    r = httpx.delete(
                        f"{barbican_url}/v1/secrets/{kms_id}",
                        headers={"X-Auth-Token": token},
                    )
                    r.raise_for_status()
                    log.info(f"  Deleted Barbican secret {kms_id}")
                except httpx.HTTPError as e:
                    log.warning(f"  Failed to delete Barbican secret {kms_id}: {e}")
# Mirror of k6/mixed.js _scenarioDefs keys plus the special-case 'constant'.
# Keep in sync — drift surfaces as confusing 'Unknown SCENARIO' errors
# (CLI-side here, runtime-side in mixed.js).
_MIXED_SCENARIOS = (
    "testing",
    "constant",
    "stress_minikube",
    "demo",
    "breakpoint",
    "stress_workstation",
    "stress_cloud",
)


def run_k6_scenario(
    target: str,
    vus: int,
    duration: str,
    keep: bool = False,
    parallelism: int = 1,
    weights: str | None = None,
    preseed: str | None = None,
    preseed_list_max: int | None = None,
    object_size: int | None = None,
    scenario: str | None = None,
    rate: int | None = None,
    buckets: int = 1,
    sse_mode: str | None = None,
    skip_setup: bool = False,
    request_timeout: str | None = None,
    max_retries: int | None = None,
    retry_backoff_ms: int | None = None,
    retry_jitter: float | None = None,
) -> None:
    if scenario and scenario not in _MIXED_SCENARIOS:
        raise ValueError(f"Unknown SCENARIO '{scenario}'; choose from {_MIXED_SCENARIOS}")
    if rate is not None:
        if rate <= 0:
            raise ValueError("--rate must be > 0")
        if scenario is None:
            scenario = "constant"  # --rate implies --scenario constant
        elif scenario != "constant":
            raise ValueError(
                f"--rate is only valid with --scenario constant (got --scenario {scenario})"
            )
    if scenario == "constant" and rate is None:
        raise ValueError("--scenario constant requires --rate N (N > 0)")

    _ensure_k6_namespace()

    script_cm_name = "k6-scripts"
    _apply_k6_scripts_configmap(script_cm_name)

    # NOTE: env values are inlined (not secretKeyRef'd). The k6-operator
    # templates runner env into `-e KEY="${value}"` CLI flags at TestRun
    # creation time and reads only the `.value` field — so valueFrom entries
    # render as `-e KEY=""`, which silently overrides the container env that
    # secretKeyRef does inject. Inlining is the documented workaround.
    env_vars: list[dict[str, Any]] = [
        {"name": "K6_PROMETHEUS_RW_SERVER_URL", "value": PROMETHEUS_RW_URL},
        # Emit trend metrics as Prometheus native histograms instead of
        # pre-aggregated p95/p99/etc series. Requires Prometheus to be started
        # with --enable-feature=native-histograms (set in deploy_prom_stack).
        {"name": "K6_PROMETHEUS_RW_TREND_AS_NATIVE_HISTOGRAM", "value": "true"},
    ]
    script_file: str

    if target == "rgw-native":
        script_file = "s3.js"
        access, secret = get_object_store_credentials("my-store", "irq0")
        env_vars += [
            {"name": "S3_ENDPOINT", "value": RGW_CLUSTER_URL},
            {"name": "AWS_ACCESS_KEY_ID", "value": access},
            {"name": "AWS_SECRET_ACCESS_KEY", "value": secret},
            {"name": "S3_BUCKET", "value": K6_S3_BUCKET},
        ]
    elif target == "rgw-keystone":
        script_file = "s3.js"
        access, secret, kms_key = _fetch_ec2_and_kms()
        env_vars += [
            {"name": "S3_ENDPOINT", "value": RGW_CLUSTER_URL},
            {"name": "AWS_ACCESS_KEY_ID", "value": access},
            {"name": "AWS_SECRET_ACCESS_KEY", "value": secret},
            {"name": "S3_BUCKET", "value": K6_S3_BUCKET},
        ]
        if kms_key:
            env_vars.append({"name": "KMS_KEY_ID", "value": kms_key})
    elif target == "barbican":
        script_file = "barbican.js"
        kms_key = _fetch_kms_key()
        env_vars += [
            {"name": "KEYSTONE_URL", "value": KEYSTONE_CLUSTER_URL},
            {"name": "BARBICAN_URL", "value": BARBICAN_CLUSTER_URL},
            {"name": "OS_USERNAME", "value": "admin"},
            {"name": "OS_PROJECT", "value": "admin"},
            {"name": "OS_PASSWORD", "value": "password"},
        ]
        if kms_key:
            env_vars.append({"name": "KMS_KEY_ID", "value": kms_key})
    else:  # mixed
        script_file = "mixed.js"
        # Smart default for --sse: bucket-level when Keystone+Barbican are
        # available (matches ceph-rgw-benchmarking's prepare.py pattern),
        # else none.
        if sse_mode is None:
            sse_mode = (
                "bucket"
                if is_keystone_native_deployed() and is_barbican_native_deployed()
                else "none"
            )
        if skip_setup:
            # Trust that `k6 prepare-buckets` already created the buckets and,
            # in 'bucket' mode, set their default encryption server-side. We
            # still need EC2 creds, but we don't touch Barbican or RGW state.
            if sse_mode == "request":
                raise click.ClickException(
                    "--skip-setup is incompatible with --sse request "
                    "(per-PUT SSE headers need per-bucket KMS UUIDs that aren't "
                    "discoverable from a running cluster — re-run without --skip-setup)."
                )
            access, secret, _kms = _fetch_ec2_and_kms()
            bucket_names = _mixed_bucket_names(buckets)
            log.info(f"--skip-setup: reusing {len(bucket_names)} existing bucket(s): {bucket_names}")
            env_vars += [
                {"name": "S3_ENDPOINT", "value": RGW_CLUSTER_URL},
                {"name": "AWS_ACCESS_KEY_ID", "value": access},
                {"name": "AWS_SECRET_ACCESS_KEY", "value": secret},
                {"name": "S3_BUCKETS", "value": ",".join(bucket_names)},
            ]
        else:
            access, secret, bucket_specs = _setup_mixed_workload(buckets, sse_mode)
            bucket_names = [b for b, _ in bucket_specs]
            env_vars += [
                {"name": "S3_ENDPOINT", "value": RGW_CLUSTER_URL},
                {"name": "AWS_ACCESS_KEY_ID", "value": access},
                {"name": "AWS_SECRET_ACCESS_KEY", "value": secret},
                {"name": "S3_BUCKETS", "value": ",".join(bucket_names)},
            ]
            if sse_mode == "request":
                kms_csv = ",".join(k or "" for _, k in bucket_specs)
                env_vars.append({"name": "S3_BUCKET_KMS_KEYS", "value": kms_csv})
        if weights:
            env_vars.append({"name": "MIXED_WEIGHTS", "value": weights})
        if preseed:
            env_vars.append({"name": "PRESEED", "value": preseed})
        if preseed_list_max is not None:
            env_vars.append({"name": "PRESEED_LIST_MAX", "value": str(preseed_list_max)})
        if object_size is not None:
            env_vars.append({"name": "OBJECT_SIZE_BYTES", "value": str(object_size)})
        if scenario:
            env_vars.append({"name": "SCENARIO", "value": scenario})
        if scenario == "constant":
            env_vars.append({"name": "CONSTANT_RATE", "value": str(rate)})
            env_vars.append({"name": "CONSTANT_DURATION", "value": duration})

    # Client retry/timeout knobs (mixed.js). Only emitted when set, so a plain run keeps
    # the script's inert defaults (no retries) and stays comparable with older results.
    for name, value in (
        ("REQUEST_TIMEOUT", request_timeout),
        ("MAX_RETRIES", max_retries),
        ("RETRY_BACKOFF_MS", retry_backoff_ms),
        ("RETRY_JITTER", retry_jitter),
    ):
        if value is not None:
            env_vars.append({"name": name, "value": str(value)})

    run_name = f"{target}-{int(time.time())}"
    # When SCENARIO drives the load shape, ignore the CLI --vus/--duration
    # (they would conflict with the scenarios block in mixed.js).
    if scenario:
        arguments = f"-o experimental-prometheus-rw --tag testid={target}"
    else:
        arguments = (
            f"-o experimental-prometheus-rw "
            f"--tag testid={target} "
            f"--vus {vus} "
            f"--duration {duration}"
        )

    testrun = TestRun(
        {
            "apiVersion": "k6.io/v1alpha1",
            "kind": "TestRun",
            "metadata": {"name": run_name, "namespace": K6_NAMESPACE},
            "spec": {
                "parallelism": parallelism,
                "arguments": arguments,
                "script": {"configMap": {"name": script_cm_name, "file": script_file}},
                "runner": {"env": env_vars},
                # The initializer pod evaluates the script for VU/options
                # introspection BEFORE any runner starts, so it needs the same
                # env (otherwise module-level `new AWSConfig({...})` blows up).
                "initializer": {"env": env_vars},
            },
        }
    )
    log.info(
        f"Submitting TestRun '{run_name}' "
        f"(vus={vus}, duration={duration}, parallelism={parallelism}"
        f"{', scenario=' + scenario if scenario else ''})..."
    )
    testrun.create()

    try:
        # SCENARIO presets like stress_cloud can total ~44 minutes; constant-VU
        # runs are bounded by the CLI --duration.
        run_timeout = 3600 if scenario else 1800
        _wait_for_condition(
            f"TestRun '{run_name}' to reach finished/error",
            lambda: _testrun_phase(run_name) in ("finished", "error", "stopped"),
            timeout=run_timeout,
            interval=5,
        )
        final_phase = _testrun_phase(run_name)
        logs = _stream_k6_logs(run_name)
        if final_phase == "error":
            raise RuntimeError(f"TestRun '{run_name}' ended in error phase")
        # The TestRun phase is 'finished' regardless of threshold pass/fail.
        # mixed.js emits a MINIROOK_VERDICT block via handleSummary() that
        # tells us which thresholds (if any) failed.
        verdict = _parse_k6_verdict(logs)
        if verdict is not None and not verdict.get("ok", True):
            failed = verdict.get("failed", [])
            log.error(
                f"[bold red]TestRun '{run_name}' finished but {len(failed)} threshold(s) failed:[/bold red]",
                extra={"markup": True},
            )
            for f in failed:
                log.error(f"  ✗ {f.get('metric', '?')}: {f.get('threshold', '?')}")
            raise RuntimeError(
                f"TestRun '{run_name}' failed {len(failed)} threshold(s): "
                + ", ".join(f.get("metric", "?") for f in failed)
            )
        log.info(
            f"[bold green]TestRun '{run_name}' {final_phase}.[/bold green]",
            extra={"markup": True},
        )
        log.info(
            "View results in Grafana: `python minirook.py forward-monitoring` -> "
            f"http://localhost:{GRAFANA_LOCAL_PORT} (filter by testid={target})"
        )
    finally:
        if not keep:
            log.info(f"Cleaning up TestRun '{run_name}' (pass --keep to retain)...")
            try:
                testrun.delete()
            except Exception as e:
                log.warning(f"Failed to delete TestRun: {e}")

# ==========================================
# Tracing (OTel Collector + Tempo)
# ==========================================
# Closes the "show traces" gap: Grafana already exists, so traces land next to the
# metrics and the fault annotations.
#
# The awkward part is how Ceph exports. `jaeger_tracing_enable` builds a Jaeger
# thrift-over-UDP exporter (src/common/tracer.cc) whose only configurable knob is
# `jaeger_agent_port` — the host is hardcoded to localhost. So the receiver must sit in
# RGW's own network namespace. Two consequences:
#   * the collector runs as a hostNetwork DaemonSet, and
#   * RGW must run with `gateway.hostNetwork: true` (see `tracing enable`),
# which is why enabling RGW spans is a separate, explicit step rather than part of setup.
# Spans additionally require a Ceph build with WITH_JAEGER=ON — enabled in ceph.spec.in
# for everything except SUSE/openEuler, so official quay.io/ceph/ceph images qualify,
# but a custom build might not.
_TEMPO_CONFIG = f"""\
server:
  http_listen_port: {TEMPO_HTTP_PORT}
distributor:
  receivers:
    otlp:
      protocols:
        grpc:
          endpoint: 0.0.0.0:{TEMPO_OTLP_GRPC_PORT}
ingester:
  # Short blocks so a 5-minute experiment is queryable as soon as it ends, rather than
  # sitting in an open block until the default 30m cut.
  max_block_duration: 2m
compactor:
  compaction:
    block_retention: 24h
storage:
  trace:
    backend: local
    local:
      path: /var/tempo/blocks
    wal:
      path: /var/tempo/wal
usage_report:
  reporting_enabled: false
"""

_OTEL_COLLECTOR_CONFIG = f"""\
receivers:
  jaeger:
    protocols:
      thrift_compact:
        endpoint: 0.0.0.0:{JAEGER_AGENT_PORT}
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318
processors:
  batch:
    timeout: 5s
exporters:
  otlp:
    endpoint: tempo.{MONITORING_NAMESPACE}.svc:{TEMPO_OTLP_GRPC_PORT}
    tls:
      insecure: true
service:
  pipelines:
    traces:
      receivers: [jaeger, otlp]
      processors: [batch]
      exporters: [otlp]
"""


def is_tracing_deployed() -> bool:
    try:
        if not _deployment_ready("tempo", MONITORING_NAMESPACE):
            return False
        ds = list(kr8s.get("daemonsets", "otel-collector", namespace=MONITORING_NAMESPACE))
        if not ds:
            return False
        status = ds[0].raw.get("status", {})
        ready = status.get("numberReady", 0)
        desired = status.get("desiredNumberScheduled", 0)
        return bool(ready >= 1 and ready == desired)
    except Exception:
        return False


def _deploy_tempo() -> None:
    log.info("Deploying Tempo (trace store)...")
    _apply(
        ConfigMap(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "tempo-config", "namespace": MONITORING_NAMESPACE},
                "data": {"tempo.yaml": _TEMPO_CONFIG},
            }
        )
    )
    _apply(
        Deployment(
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {
                    "name": "tempo",
                    "namespace": MONITORING_NAMESPACE,
                    "labels": {"app": "tempo"},
                },
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": "tempo"}},
                    "template": {
                        "metadata": {"labels": {"app": "tempo"}},
                        "spec": {
                            "containers": [
                                {
                                    "name": "tempo",
                                    "image": TEMPO_IMAGE,
                                    "args": ["-config.file=/etc/tempo/tempo.yaml"],
                                    "ports": [
                                        {"containerPort": TEMPO_HTTP_PORT, "name": "http"},
                                        {"containerPort": TEMPO_OTLP_GRPC_PORT, "name": "otlp-grpc"},
                                    ],
                                    "resources": {
                                        "requests": {"memory": "128Mi"},
                                        "limits": {"memory": "512Mi"},
                                    },
                                    "volumeMounts": [
                                        {"name": "config", "mountPath": "/etc/tempo"},
                                        {"name": "data", "mountPath": "/var/tempo"},
                                    ],
                                }
                            ],
                            "volumes": [
                                {"name": "config", "configMap": {"name": "tempo-config"}},
                                # Traces are per-experiment scratch data: a run collects
                                # what it needs and the artifacts live in the run dir, so
                                # there's no reason to hold a PVC for them.
                                {"name": "data", "emptyDir": {}},
                            ],
                        },
                    },
                },
            }
        )
    )
    _apply(
        Service(
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": "tempo", "namespace": MONITORING_NAMESPACE},
                "spec": {
                    "selector": {"app": "tempo"},
                    "ports": [
                        {"name": "http", "port": TEMPO_HTTP_PORT, "targetPort": TEMPO_HTTP_PORT},
                        {
                            "name": "otlp-grpc",
                            "port": TEMPO_OTLP_GRPC_PORT,
                            "targetPort": TEMPO_OTLP_GRPC_PORT,
                        },
                    ],
                },
            }
        )
    )


def _deploy_otel_collector() -> None:
    log.info("Deploying OTel Collector (hostNetwork, Jaeger thrift-compact receiver)...")
    _apply(
        ConfigMap(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "otel-collector-config", "namespace": MONITORING_NAMESPACE},
                "data": {"config.yaml": _OTEL_COLLECTOR_CONFIG},
            }
        )
    )
    _apply(
        DaemonSet(
            {
                "apiVersion": "apps/v1",
                "kind": "DaemonSet",
                "metadata": {
                    "name": "otel-collector",
                    "namespace": MONITORING_NAMESPACE,
                    "labels": {"app": "otel-collector"},
                },
                "spec": {
                    "selector": {"matchLabels": {"app": "otel-collector"}},
                    "template": {
                        "metadata": {"labels": {"app": "otel-collector"}},
                        "spec": {
                            # hostNetwork so a hostNetwork RGW's localhost:6799 lands here;
                            # ClusterFirstWithHostNet is then required or the collector
                            # can't resolve tempo.monitoring.svc.
                            "hostNetwork": True,
                            "dnsPolicy": "ClusterFirstWithHostNet",
                            "containers": [
                                {
                                    "name": "otel-collector",
                                    "image": OTEL_COLLECTOR_IMAGE,
                                    "args": ["--config=/etc/otel/config.yaml"],
                                    "resources": {
                                        "requests": {"memory": "64Mi"},
                                        "limits": {"memory": "256Mi"},
                                    },
                                    "volumeMounts": [
                                        {"name": "config", "mountPath": "/etc/otel"},
                                    ],
                                }
                            ],
                            "volumes": [
                                {"name": "config", "configMap": {"name": "otel-collector-config"}},
                            ],
                        },
                    },
                },
            }
        )
    )


def _register_tempo_datasource() -> None:
    """Create the Tempo datasource through Grafana's HTTP API.

    Not via the sidecar ConfigMap mechanism the dashboards use: the sidecar does copy the
    file into /etc/grafana/provisioning/datasources, but this Grafana never runs a datasource
    provisioning pass over it (its log shows dashboard provisioning only), so the datasource
    stays invisible — and restarting Grafana doesn't help. The admin provisioning-reload
    endpoint returns 403 because the chart's admin user is an org admin, not a Grafana server
    admin. Creating it over /api/datasources is an org-admin action, which does work.
    """
    payload = {
        "name": "Tempo",
        "type": "tempo",
        "uid": "tempo",
        "access": "proxy",
        "url": f"http://tempo.{MONITORING_NAMESPACE}.svc:{TEMPO_HTTP_PORT}",
        "isDefault": False,
    }
    try:
        with service_url("kube-prometheus-stack-grafana", MONITORING_NAMESPACE, 80, GRAFANA_LOCAL_PORT) as base:
            auth = ("admin", "admin")
            existing = httpx.get(f"{base}/api/datasources", auth=auth, timeout=20).json()
            match = next((d for d in existing if d.get("name") == "Tempo"), None)
            if match:
                httpx.put(f"{base}/api/datasources/{match['id']}", json=payload, auth=auth, timeout=20)
            else:
                httpx.post(f"{base}/api/datasources", json=payload, auth=auth, timeout=20).raise_for_status()
            names = [d.get("name") for d in httpx.get(f"{base}/api/datasources", auth=auth, timeout=20).json()]
        log.info(f"Grafana datasources: {names}")
    except Exception as e:  # noqa: BLE001 — the datasource is a convenience, not a blocker
        log.warning(f"Could not register the Tempo datasource: {e}")


def deploy_tracing() -> None:
    _deploy_tempo()
    _deploy_otel_collector()
    _wait_for_condition("Tempo + OTel Collector to be Ready", is_tracing_deployed, timeout=300, interval=5)
    _register_tempo_datasource()
    log.info(
        "[bold green]Tracing stack deployed.[/] RGW spans still need "
        "`minirook tracing enable` (it moves RGW onto hostNetwork).",
        extra={"markup": True},
    )


def rgw_tracing_supported() -> bool:
    """Whether this RGW build has the Jaeger exporter compiled in (WITH_JAEGER=ON).

    `config set` on a nonexistent option fails, so a successful get/set of
    jaeger_tracing_enable is the cheapest available proxy for build support.
    """
    return bool(ceph("ceph", "config", "get", "client.rgw", "jaeger_tracing_enable", check=False))


def enable_rgw_tracing(enable: bool = True) -> None:
    store = _object_store()
    if enable and not rgw_tracing_supported():
        log.warning(
            "jaeger_tracing_enable is not readable on this build — spans will not be emitted "
            "even with tracing enabled (needs a Ceph build with WITH_JAEGER=ON). "
            "Proceeding: the collector/Tempo path is still worth validating."
        )
    rgw_config = dict(RGW_AOP_CONFIG)
    rgw_config["jaeger_tracing_enable"] = "true" if enable else "false"
    rgw_config["jaeger_agent_port"] = str(JAEGER_AGENT_PORT)
    # hostNetwork is set explicitly to False rather than removed: `_apply` sends a merge
    # patch, so a dropped key would leave the live value in place.
    store.patch({"spec": {"gateway": {"hostNetwork": enable, "rgwConfig": rgw_config}}})
    state = "enabled" if enable else "disabled"
    log.info(
        f"[bold green]RGW tracing {state}[/] (gateway.hostNetwork={enable}). "
        f"Rook is restarting the RGW pod; port {RGW_PORT} now binds on the node.",
        extra={"markup": True},
    )
    if enable:
        log.warning(
            "While RGW is on hostNetwork, NetworkChaos cannot target it "
            "(`fault validate --target rgw` will refuse) — OSD-targeted faults are unaffected."
        )


# ==========================================
# Fault injection (Ceph built-in)
# ==========================================
# Faults are injected with Ceph's own debug injection options, applied over
# `ceph tell` from the toolbox. No chaos framework is involved. Why:
#
#  * Chaos Mesh's network-level injectors cannot run on this substrate at all. Every
#    NetworkChaos action installs a tc qdisc first, and minikube's Buildroot kernel
#    (6.6.95) ships only sch_cbs/etf/fq/mqprio/taprio — no sch_netem, no sch_tbf; the CR
#    then sits at AllInjected=False, injecting nothing while looking applied. HTTPChaos
#    needs `ebtables`, also absent. IOChaos is a FUSE shim and cannot touch a BlueStore
#    raw block device. dm-delay is missing too. The ISO kernel is not optional: it is what
#    provides the raw --extra-disks the OSDs are built on.
#  * What remained (PodChaos, StressChaos) was coarser than, and largely subsumed by, the
#    options below — for the cost of a privileged hostPID DaemonSet.
#  * These same commands work on vstart and under teuthology, so an experiment written
#    here ports to CI unchanged (docs/aop-fault-injection-testbench.md §9 step 8).
#
# Everything here is a `dev`/`debug`-level Ceph option: unsupported by definition, and
# the reason `fault validate` measures the injector's effect instead of trusting it.

# Injected option -> the value that means "off", so `fault clear` can reset the lot and
# `fault status` can tell injected from default. Runtime `tell` overrides are not undone by
# `ceph config rm`, so clearing means telling the defaults back.
# NOTE: ms_inject_delay_type is deliberately NOT in here. It must stay armed permanently
# (see _customize_cluster) or the per-connection delay queue never gets created and every
# later injection is a no-op against already-connected clients. Clearing means zeroing the
# probability, not removing the type.
_OSD_INJECT_DEFAULTS: dict[str, str] = {
    "ms_inject_delay_max": "1.000000",
    "ms_inject_delay_probability": "0.000000",
    "ms_inject_socket_failures": "0",
    "ms_inject_network_congestion": "0",
    "osd_debug_inject_dispatch_delay_probability": "0.000000",
    "osd_debug_inject_dispatch_delay_duration": "0.100000",
    "bluestore_debug_inject_read_err": "false",
    "objectstore_blackhole": "false",
    "heartbeat_inject_failure": "0",
}

# Which peer types' messages get delayed. This MUST include `client`: the option matches on
# the *peer* entity type, so the intuitive-looking "osd" delays only OSD<->OSD traffic — of
# which a size-1 pool has none. Measured on the live rig: type "osd" left rados bench
# untouched at 6869 IOPS, while "client,osd" dropped it to 591 IOPS (avg latency
# 2.3ms -> 26.7ms, max 14ms -> 249ms) with one of six OSDs injected.
MS_INJECT_PEER_TYPES = "client,osd"


def _osd_dump() -> dict[str, Any]:
    dump: dict[str, Any] = ceph_json("ceph", "osd", "dump")
    dump.setdefault("osds", [])
    return dump


def _all_osd_ids() -> list[int]:
    tree = ceph_json("ceph", "osd", "tree")
    return sorted(n["id"] for n in tree.get("nodes", []) if n.get("type") == "osd")


def _osds_for_percent(percent: int) -> list[int]:
    """Lowest-numbered OSDs making up `percent` of the cluster.

    Deterministic on purpose: a randomly chosen subset makes a run impossible to interpret
    afterwards ("which objects were degraded?"). With size-1 pools, a known OSD set plus
    `ceph pg ls-by-osd` answers that exactly.
    """
    ids = _all_osd_ids()
    if not ids:
        raise click.ClickException("No OSDs found.")
    count = max(1, round(len(ids) * percent / 100))
    return ids[:count]


def bucket_index_osds(bucket: str | None = None) -> dict[int, list[str]]:
    """Map {primary OSD -> index shard objects it is primary for}.

    The bucket index is the synchronous path every write funnels through (cls_rgw omap on the
    `.dir.*` shards), which makes its primary OSD the one that can park RGW worker threads
    rather than merely slow them — see docs/scenario-single-slow-osd.md. Slowing an arbitrary
    OSD mostly hits the async data path and yields latency without exhaustion.

    Resolved with `rados ls` + `ceph osd map` rather than `radosgw-admin bucket stats`, because
    in the toolbox radosgw-admin resolves the *default* zone (index pool
    `default.rgw.buckets.index`) while Rook's store uses `<store>.rgw.buckets.index`.
    """
    pool = f"{OBJECT_STORE_NAME}.rgw.buckets.index"
    objects = [o for o in ceph("rados", "-p", pool, "ls").splitlines() if o.startswith(".dir.")]
    if bucket:
        # Shard names embed the bucket's marker, not its name; callers who know the marker can
        # filter on it. A plain name filter is offered because it is what people reach for.
        objects = [o for o in objects if bucket in o] or objects
    mapping: dict[int, list[str]] = {}
    for obj in objects:
        info = ceph_json("ceph", "osd", "map", pool, obj)
        mapping.setdefault(int(info["acting_primary"]), []).append(str(info["objname"]))
    return mapping


def _resolve_osds(osd_ids: list[int] | None, percent: int | None) -> list[int]:
    if osd_ids:
        known = _all_osd_ids()
        missing = [i for i in osd_ids if i not in known]
        if missing:
            raise click.ClickException(f"No such OSD(s) {missing}; cluster has {known}.")
        return osd_ids
    if percent is not None:
        return _osds_for_percent(percent)
    return _all_osd_ids()


def osd_config(osd_id: int) -> dict[str, str]:
    """Every config option the OSD is actually running, as reported by the daemon.

    `config show` returns the lot in one call; `config get` accepts only a single field per
    invocation, and each call is a `kubectl exec` costing ~a second.
    """
    shown: dict[str, str] = ceph_json("ceph", "tell", f"osd.{osd_id}", "config", "show")
    return shown


def osd_configs(osd_ids: list[int] | None = None) -> dict[int, dict[str, str]]:
    """`osd_config` for several OSDs at once.

    Fetched concurrently: each read is a `kubectl exec` round trip, so a 6-OSD cluster went from
    ~6s of dead time per status call to ~1s.
    """
    ids = osd_ids if osd_ids is not None else _all_osd_ids()
    with ThreadPoolExecutor(max_workers=min(8, max(len(ids), 1))) as pool:
        return dict(zip(ids, pool.map(osd_config, ids), strict=True))


def _at_default(key: str, value: str | None) -> bool:
    """Whether `value` equals the option's default.

    Compared numerically when both sides parse as numbers: Ceph renders floats as "0.000000"
    here and "0.0" elsewhere, and a string comparison would report a fault that is not there.
    """
    default = _OSD_INJECT_DEFAULTS[key]
    if value is None:
        return True
    try:
        return float(value) == float(default)
    except ValueError:
        return value == default


def require_delay_path_armed() -> None:
    """Fail loudly if the messenger delay path is not armed on the OSDs.

    Without `ms_inject_delay_type` set *before* a client connects, that client's connections
    have no delay queue and no amount of probability/max will slow them — the fault applies
    cleanly, reads back correctly, and does nothing. `setup` arms the type via
    spec.cephConfig; an OSD that missed it needs a restart to pick it up.
    """
    unarmed = [
        osd_id
        for osd_id, config in osd_configs().items()
        if not config.get("ms_inject_delay_type")
    ]
    if unarmed:
        raise click.ClickException(
            f"ms_inject_delay_type is empty on osd {unarmed}, so latency injection would be a "
            f"silent no-op for already-connected clients. Run `minirook setup` (it sets the type "
            f"cluster-wide via cephConfig), then restart those OSDs and the RGW so their "
            f"connections are re-established with the delay queue in place."
        )


def osd_inject(osd_ids: list[int], settings: dict[str, str]) -> dict[int, dict[str, str]]:
    """Apply injection options to specific OSDs and report back what each daemon observed.

    The read-back matters: several of these options are not flagged `runtime` in Ceph's
    option schema, so a `config set` can be accepted without taking effect. Returned as
    {osd: {option: observed value}} so callers and run artifacts get structured state rather
    than a pre-formatted string.
    """
    log.info(
        f"Injecting into osd {osd_ids} — {len(settings)} option(s) per OSD, "
        f"run in the toolbox (kubectl exec -n rook-ceph {_toolbox_pod()} --):"
    )
    for osd_id in osd_ids:
        for key, value in settings.items():
            ceph("ceph", "tell", f"osd.{osd_id}", "config", "set", key, value, echo=True)
    return {
        osd_id: {key: config.get(key, "?") for key in settings}
        for osd_id, config in osd_configs(osd_ids).items()
    }


def injected_osds() -> dict[int, dict[str, str]]:
    """OSDs whose injection options differ from their defaults, for `fault status`."""
    return {
        osd_id: active
        for osd_id, config in osd_configs().items()
        if (active := {
            key: config[key]
            for key in _OSD_INJECT_DEFAULTS
            if key in config and not _at_default(key, config[key])
        })
    }


def clear_faults() -> dict[str, Any]:
    """Reset every injection option on every OSD, and undo the cluster-state faults.

    Broadcast via `osd.*` — one call per option instead of one per option per OSD, which
    made clearing take minutes on a 6-OSD cluster.
    """
    log.info(f"Resetting {len(_OSD_INJECT_DEFAULTS)} injection option(s) on all OSDs:")
    for key, value in _OSD_INJECT_DEFAULTS.items():
        ceph("ceph", "tell", "osd.*", "config", "set", key, value, echo=True)
    summary: dict[str, Any] = {"options_reset": len(_OSD_INJECT_DEFAULTS)}

    # `noup` would otherwise keep a downed OSD down forever, and an `out` OSD keeps draining.
    # Both are cluster-state rather than per-daemon config, so they need undoing separately.
    ceph("ceph", "osd", "unset", "noup", check=False, echo=True)
    out_osds = [osd["osd"] for osd in _osd_dump()["osds"] if osd.get("in") == 0]
    for osd_id in out_osds:
        ceph("ceph", "osd", "in", str(osd_id), echo=True)
    summary["osds_marked_in"] = out_osds

    restored = restore_rgw_mem_limit()
    if restored:
        summary["rgw_mem_limit_restored"] = restored
    return summary


def fault_status() -> dict[str, Any]:
    """Everything currently perturbing the cluster, for `fault status` and run metadata."""
    status: dict[str, Any] = {}
    if is_toolbox_deployed():
        status["injected_osds"] = injected_osds()
        dump = _osd_dump()
        status["osds_out"] = [o["osd"] for o in dump["osds"] if o.get("in") == 0]
        status["osds_down"] = [o["osd"] for o in dump["osds"] if o.get("up") == 0]
        status["osdmap_flags"] = dump.get("flags", "")
        status["health"] = ceph("ceph", "health")
    status["rgw"] = _rgw_pod_state()
    status["rgw_mem_limit"] = _rgw_mem_limit()
    status["rgw_host_network"] = _rgw_host_network()
    return status


# --- RGW memory pressure (k8s-side, no injector needed) -------------------------------
# The claim under test is that RGW's per-request buffers (~16 MiB x concurrency) exhaust
# its memory budget. Shrinking the cgroup limit so real load reaches it tests that claim;
# stealing memory with stress-ng would only shrink the budget from the outside without
# exercising the buffers at all.
def _object_store() -> APIObject:
    """The CephObjectStore this rig drives.

    A named accessor because six call sites had grown their own
    `list(kr8s.get("cephobjectstores", ...))` copy, in three different shapes.
    """
    stores = list(kr8s.get("cephobjectstores", OBJECT_STORE_NAME, namespace="rook-ceph"))
    if not stores:
        raise click.ClickException(f"CephObjectStore {OBJECT_STORE_NAME!r} not found — run `minirook setup`.")
    store: APIObject = stores[0]
    return store


def _gateway_spec() -> dict[str, Any]:
    """The live CephObjectStore's `spec.gateway`.

    Binding `.raw` to a typed dict first: kr8s exposes it untyped, so reading through it
    directly makes every `.get` an untyped call.
    """
    raw: dict[str, Any] = _object_store().raw
    gateway: dict[str, Any] = raw.get("spec", {}).get("gateway", {})
    return gateway


def _rgw_mem_limit() -> str | None:
    limit = _gateway_spec().get("resources", {}).get("limits", {}).get("memory")
    return str(limit) if limit else None


def set_rgw_mem_limit(limit: str) -> None:
    _object_store().patch({"spec": {"gateway": {"resources": {"limits": {"memory": limit}}}}})
    log.info(
        f"[bold red]RGW memory limit set to {limit}[/] (default {RGW_MEM_LIMIT}). "
        f"Rook is restarting the gateway; drive big-object load to reach it.",
        extra={"markup": True},
    )


def restore_rgw_mem_limit() -> str | None:
    current = _rgw_mem_limit()
    if current is None or current == RGW_MEM_LIMIT:
        return None
    set_rgw_mem_limit(RGW_MEM_LIMIT)
    return current


# ==========================================
# RGW pod control
# ==========================================
def restart_rgw() -> None:
    """Delete the RGW pod and wait for its replacement.

    Needed for start-up-only options (rgw_thread_pool_size) and after
    arming the messenger delay type, so the gateway's OSD connections are re-established with a
    delay queue in place.
    """
    pods = list(kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-rgw"}))
    old = {str(p.name) for p in pods}
    for pod in pods:
        pod.delete()
    log.info(f"Restarting RGW (deleted {sorted(old)})...")

    def _fresh_pod_ready() -> bool:
        for pod in kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-rgw"}):
            if str(pod.name) in old:
                continue
            statuses = pod.raw.get("status", {}).get("containerStatuses", [])
            if statuses and all(c.get("ready") for c in statuses):
                return True
        return False

    _wait_for_condition("a fresh RGW pod to be Ready", _fresh_pod_ready, timeout=300, interval=5)


def _rgw_host_network() -> bool:
    return bool(_gateway_spec().get("hostNetwork", False))


# ==========================================
# Keystone/Barbican Configuration
# ==========================================
def _ks_token(
    keystone_url: str,
    username: str,
    password: str,
    project_name: str,
    domain: str = "Default",
) -> str:
    resp = httpx.post(
        f"{keystone_url}/v3/auth/tokens",
        json={
            "auth": {
                "identity": {
                    "methods": ["password"],
                    "password": {
                        "user": {
                            "name": username,
                            "password": password,
                            "domain": {"name": domain},
                        }
                    },
                },
                "scope": {
                    "project": {
                        "name": project_name,
                        "domain": {"name": domain},
                    }
                },
            }
        },
    )
    resp.raise_for_status()
    return resp.headers["X-Subject-Token"]


def setup_keystone(keystone_url: str) -> dict[str, str]:
    log.info("Setting up Keystone users, roles, and EC2 credentials...")

    admin_token = None
    for attempt in range(5):
        try:
            admin_token = _ks_token(keystone_url, "admin", "password", "admin")
            break
        except Exception as e:
            log.warning(f"Keystone warmup attempt {attempt + 1}/5 failed: {e}")
            time.sleep(5)
    if admin_token is None:
        raise RuntimeError("Keystone did not become reachable after 5 attempts.")

    headers = {"X-Auth-Token": admin_token}

    def _get_or_create_project(name: str) -> str:
        r = httpx.get(f"{keystone_url}/v3/projects", headers=headers, params={"name": name, "domain_id": "default"})
        r.raise_for_status()
        projects = r.json()["projects"]
        if projects:
            return str(projects[0]["id"])
        r = httpx.post(
            f"{keystone_url}/v3/projects", headers=headers, json={"project": {"name": name, "domain_id": "default"}}
        )
        r.raise_for_status()
        return str(r.json()["project"]["id"])

    def _get_role_id(name: str) -> str:
        r = httpx.get(f"{keystone_url}/v3/roles", headers=headers, params={"name": name})
        r.raise_for_status()
        return str(r.json()["roles"][0]["id"])

    def _get_or_create_user(name: str, password: str) -> str:
        r = httpx.get(f"{keystone_url}/v3/users", headers=headers, params={"name": name})
        r.raise_for_status()
        users = r.json()["users"]
        if users:
            user_id = users[0]["id"]
            # Always reset password so re-runs work even if a prior run left stale state
            httpx.patch(
                f"{keystone_url}/v3/users/{user_id}", headers=headers, json={"user": {"password": password}}
            ).raise_for_status()
            return str(user_id)
        r = httpx.post(
            f"{keystone_url}/v3/users",
            headers=headers,
            json={"user": {"name": name, "password": password, "domain_id": "default"}},
        )
        r.raise_for_status()
        return str(r.json()["user"]["id"])

    def _assign_role(project_id: str, user_id: str, role_id: str) -> None:
        r = httpx.put(
            f"{keystone_url}/v3/projects/{project_id}/users/{user_id}/roles/{role_id}",
            headers=headers,
        )
        # 204 = assigned, 409 = already exists — both are fine
        if r.status_code not in (204, 409):
            r.raise_for_status()

    service_project_id = _get_or_create_project("service")
    admin_project_id = _get_or_create_project("admin")
    admin_role_id = _get_role_id("admin")
    member_role_id = _get_role_id("member")

    rgw_service_id = _get_or_create_user("rgw-service", "rgw-service-pass")
    rgwcrypt_id = _get_or_create_user("rgwcrypt", "rgwcrypt-pass")
    test_user_id = _get_or_create_user("test-user", "test-pass")

    _assign_role(service_project_id, rgw_service_id, admin_role_id)
    _assign_role(service_project_id, rgwcrypt_id, member_role_id)
    _assign_role(admin_project_id, test_user_id, member_role_id)

    # Create fresh EC2 credentials for test-user via the OS-EC2 extension
    # Use admin token — newer Keystone policies restrict OS-EC2 self-service
    # Delete any stale credentials from previous runs first
    r = httpx.get(f"{keystone_url}/v3/users/{test_user_id}/credentials/OS-EC2", headers=headers)
    r.raise_for_status()
    for old_cred in r.json()["credentials"]:
        httpx.delete(
            f"{keystone_url}/v3/users/{test_user_id}/credentials/OS-EC2/{old_cred['access']}", headers=headers
        ).raise_for_status()

    r = httpx.post(
        f"{keystone_url}/v3/users/{test_user_id}/credentials/OS-EC2",
        headers=headers,
        json={"tenant_id": admin_project_id},
    )
    r.raise_for_status()
    cred = r.json()["credential"]

    log.info("[bold green]Keystone setup complete.[/bold green]", extra={"markup": True})
    log.info(
        f"EC2 credentials for manual testing:\n"
        f"  AWS_ACCESS_KEY_ID={cred['access']}\n"
        f"  AWS_SECRET_ACCESS_KEY={cred['secret']}\n"
        f"  S3 endpoint: http://localhost:{RGW_LOCAL_PORT}"
    )
    return {
        "rgwcrypt_user_id": rgwcrypt_id,
        "ec2_access": cred["access"],
        "ec2_secret": cred["secret"],
    }


def setup_barbican(keystone_url: str, rgwcrypt_user_id: str, barbican_url: str) -> str:
    log.info("Setting up Barbican SSE-KMS key...")
    token = _ks_token(keystone_url, "admin", "password", "admin")
    headers = {"X-Auth-Token": token}

    r = httpx.get(f"{barbican_url}/v1/secrets", headers=headers, params={"name": "rgw-sse-kms-key"})
    r.raise_for_status()
    secrets = r.json().get("secrets", [])

    # Delete existing secrets that have no payload (broken from prior runs)
    for s in secrets:
        if "content_types" not in s:
            ref = s["secret_ref"].rsplit("/", 1)[-1]
            httpx.delete(f"{barbican_url}/v1/secrets/{ref}", headers=headers).raise_for_status()
            secrets = []
            break

    if secrets and "content_types" in secrets[0]:
        secret_ref = secrets[0]["secret_ref"]
    else:
        key_material = base64.b64encode(os.urandom(32)).decode()
        r = httpx.post(
            f"{barbican_url}/v1/secrets",
            headers=headers,
            json={
                "name": "rgw-sse-kms-key",
                "algorithm": "aes",
                "bit_length": 256,
                "mode": "cbc",
                "secret_type": "symmetric",
                "payload": key_material,
                "payload_content_type": "application/octet-stream",
                "payload_content_encoding": "base64",
            },
        )
        r.raise_for_status()
        secret_ref = r.json()["secret_ref"]

    key_uuid = secret_ref.rsplit("/", 1)[-1]

    httpx.put(
        f"{barbican_url}/v1/secrets/{key_uuid}/acl",
        headers=headers,
        json={"read": {"users": [rgwcrypt_user_id], "project-access": False}},
    ).raise_for_status()

    log.info(f"[bold green]Barbican key ready: {key_uuid}[/bold green]", extra={"markup": True})
    return str(key_uuid)


def reconfigure_object_store_for_keystone(keystone_url: str) -> None:
    log.info("Reconfiguring CephObjectStore for Keystone + Barbican...")

    config_ini = (
        "[client]\n"
        "rgw crypt require ssl = false\n"
        "rgw_crypt_s3_kms_backend = barbican\n"
        f"rgw_barbican_url = {BARBICAN_CLUSTER_URL}\n"
        "rgw_keystone_barbican_user = rgwcrypt\n"
        "rgw_keystone_barbican_password = rgwcrypt-pass\n"
        "rgw_keystone_barbican_project = service\n"
        "rgw_keystone_barbican_domain = Default\n"
        "\n"
        "[global]\n"
        "debug rgw = 20\n"
    )
    _apply(
        ConfigMap(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "rook-config-override", "namespace": "rook-ceph"},
                "data": {"config": config_ini},
            }
        )
    )

    def _b64(s: str) -> str:
        return base64.b64encode(s.encode()).decode()

    _apply(
        Secret(
            {
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {"name": "rgw-keystone-creds", "namespace": "rook-ceph"},
                "type": "Opaque",
                "data": {
                    "OS_AUTH_TYPE": _b64("password"),
                    "OS_IDENTITY_API_VERSION": _b64("3"),
                    "OS_AUTH_URL": _b64(keystone_url),
                    "OS_USERNAME": _b64("rgw-service"),
                    "OS_PASSWORD": _b64("rgw-service-pass"),
                    "OS_PROJECT_NAME": _b64("service"),
                    "OS_USER_DOMAIN_NAME": _b64("Default"),
                    "OS_PROJECT_DOMAIN_NAME": _b64("Default"),
                },
            }
        )
    )

    _apply(
        CephObjectStore(
            {
                "apiVersion": "ceph.rook.io/v1",
                "kind": "CephObjectStore",
                "metadata": {"name": "my-store", "namespace": "rook-ceph"},
                "spec": _object_store_spec(
                    auth={
                        "keystone": {
                            "url": keystone_url,
                            "serviceUserSecretName": "rgw-keystone-creds",
                            "acceptedRoles": ["admin", "member"],
                            "implicitTenants": "swift",
                            "revocationInterval": 1200,
                            "tokenCacheSize": 1000,
                        }
                    },
                    protocols={"s3": {"authUseKeystone": True}},
                ),
            }
        )
    )

    # Wait for the Rook operator to finish reconciling the CephObjectStore.
    # Rook writes the rgw_keystone_* settings to the central mon config DB
    # asynchronously (~10s of writes per reconcile). If we restart RGW pods
    # before that's done, the new pods read mon config without keystone
    # settings and never enable KeystoneEngine in their auth chain.
    log.info("Waiting for Rook to reconcile CephObjectStore (mon config writes)...")

    def _store_reconciled() -> bool:
        stores = list(kr8s.get("cephobjectstores", "my-store", namespace="rook-ceph"))
        if not stores:
            return False
        raw = stores[0].raw
        gen = raw.get("metadata", {}).get("generation")
        observed = raw.get("status", {}).get("observedGeneration")
        phase = raw.get("status", {}).get("phase")
        return gen is not None and gen == observed and phase == "Ready"

    _wait_for_condition("CephObjectStore reconciled", _store_reconciled, timeout=300, interval=5)

    # Now restart RGW pods so they read the up-to-date mon config.
    log.info("Restarting RGW pods to apply new configuration...")
    rgw_pods = list(kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-rgw"}))
    for pod in rgw_pods:
        pod.delete()
    time.sleep(5)

    def _rgw_pods_ready() -> bool:
        pods = list(kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-rgw"}))
        if not pods:
            return False
        return all(
            any(
                c.get("type") == "Ready" and c.get("status") == "True"
                for c in p.raw.get("status", {}).get("conditions", [])
            )
            for p in pods
        )

    _wait_for_condition("RGW pods to be Ready", _rgw_pods_ready, timeout=300, interval=5)


# ==========================================
# OpenStack Smoke Tests
# ==========================================
def run_openstack_smoke_tests(ec2_access: str, ec2_secret: str, key_uuid: str) -> None:
    log.info("Running OpenStack (Keystone + SSE-KMS) smoke tests...")
    log.info(f"  EC2 access key: {ec2_access}")
    log.info(f"  KMS key UUID:   {key_uuid}")

    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://localhost:{RGW_LOCAL_PORT}",
        aws_access_key_id=ec2_access,
        aws_secret_access_key=ec2_secret,
        region_name="us-east-1",
    )

    # Keystone auth test
    bucket = "keystone-smoke-test"
    key = "hello-ks.txt"
    body = b"Hello from Keystone-authenticated smoke test!"

    # After RGW restart, Keystone EC2 auth may not be ready immediately.
    # Retry the first S3 call until the RGW-Keystone integration is live.
    log.info("Waiting for RGW Keystone EC2 auth to be ready...")
    for attempt in range(30):
        try:
            s3.create_bucket(Bucket=bucket)
            break
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code in ("InvalidAccessKeyId", "SignatureDoesNotMatch") and attempt < 29:
                log.info(f"  attempt {attempt + 1}/30: {code}, retrying in 5s...")
                time.sleep(5)
            elif code == "BucketAlreadyOwnedByYou":
                break
            else:
                raise
    else:
        raise RuntimeError("RGW Keystone EC2 auth did not become ready in time")
    log.info(f"[green]✓ Keystone: Created bucket '{bucket}'[/]", extra={"markup": True})

    s3.put_object(Bucket=bucket, Key=key, Body=body)
    log.info(f"[green]✓ Keystone: Uploaded object '{key}'[/]", extra={"markup": True})

    got = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert got == body, f"Keystone body mismatch: {got!r}"
    log.info(f"[green]✓ Keystone: Downloaded and verified '{key}'[/]", extra={"markup": True})

    s3.delete_object(Bucket=bucket, Key=key)

    # SSE-KMS test
    kms_key = "hello-kms.txt"
    kms_body = b"Hello from SSE-KMS encrypted smoke test!"
    s3.put_object(
        Bucket=bucket,
        Key=kms_key,
        Body=kms_body,
        ServerSideEncryption="aws:kms",
        SSEKMSKeyId=key_uuid,
    )
    log.info(f"[green]✓ SSE-KMS: Uploaded encrypted object '{kms_key}'[/]", extra={"markup": True})

    got_kms = s3.get_object(Bucket=bucket, Key=kms_key)["Body"].read()
    assert got_kms == kms_body, f"SSE-KMS body mismatch: {got_kms!r}"
    log.info(f"[green]✓ SSE-KMS: Downloaded and verified '{kms_key}'[/]", extra={"markup": True})

    s3.delete_object(Bucket=bucket, Key=kms_key)
    s3.delete_bucket(Bucket=bucket)
    log.info(f"[green]✓ Cleaned up bucket '{bucket}'[/]", extra={"markup": True})

    log.info("[bold green]All OpenStack smoke tests passed![/bold green]", extra={"markup": True})


# ==========================================
# Task graph runner (parallel DAG rollout)
# ==========================================
# The setup pipeline's independent components (the Ceph track, the OpenStack
# track, and the monitoring branch) are modelled as a DAG and executed
# concurrently via graphlib.TopologicalSorter + a thread pool. The work is
# I/O-bound (kubectl/helm/HTTP waits) and kr8s' sync API is thread-safe (it
# marshals calls to a background event-loop thread), so threads fit well.
# Ordering hazards on shared objects (the rook-config-override ConfigMap, the
# CephObjectStore and CephCluster, and the minikube CLI) are avoided purely by
# the dependency EDGES declared in main() — no cross-task locking is needed.

Context = dict[str, Any]

_PENDING, _RUNNING, _DONE, _SKIPPED, _FAILED, _BLOCKED = (
    "pending", "running", "done", "skipped", "failed", "blocked",
)


@dataclass
class Task:
    name: str
    run: Callable[[Context], None]
    deps: tuple[str, ...] = ()
    guard: Callable[[], bool] | None = None  # if it returns True, skip run() (idempotency)
    # Extra attempts after the first, for transient failures. Defaults to 0: the
    # deploy_* functions already poll with generous _wait_for_* timeouts (the real
    # transient-tolerance layer) and are idempotent, so an outer retry would mostly
    # re-run long waits. Bump per-task where a quick external call warrants it.
    retries: int = 0
    track: str = ""  # label for grouping in the live view
    # Tasks that render their own interactive console UI (e.g. minikube start). run_dag
    # executes these BEFORE starting the live display so the two don't fight. They must
    # form a dependency prefix (roots) so they can all run first.
    no_live: bool = False
    state: str = field(default=_PENDING, init=False)
    started: float | None = field(default=None, init=False)
    ended: float | None = field(default=None, init=False)
    error: BaseException | None = field(default=None, init=False)

    @property
    def elapsed(self) -> float:
        if self.started is None:
            return 0.0
        return (self.ended or time.time()) - self.started


class RolloutError(RuntimeError):
    def __init__(self, failures: dict[str, BaseException]) -> None:
        self.failures = failures
        super().__init__("; ".join(f"{n}: {e}" for n, e in failures.items()))


def _task_ranks(tasks: list[Task]) -> dict[str, int]:
    """Longest-path depth from the roots; nodes at the same rank can run in parallel."""
    by_name = {t.name: t for t in tasks}
    memo: dict[str, int] = {}

    def rank(name: str) -> int:
        if name not in memo:
            memo[name] = 1 + max((rank(d) for d in by_name[name].deps), default=-1)
        return memo[name]

    return {t.name: rank(t.name) for t in tasks}


def render_dag_ascii(tasks: list[Task]) -> str:
    """ASCII rendering of the DAG, derived purely from the Task list (never drifts)."""
    ranks = _task_ranks(tasks)
    width = max(len(t.name) for t in tasks)
    lines = ["", "minirook setup — execution DAG  (nodes at the same rank run in parallel)", ""]
    for r in sorted(set(ranks.values())):
        members = [t for t in tasks if ranks[t.name] == r]
        for i, t in enumerate(members):
            connector = "└─" if i == len(members) - 1 else "├─"
            prefix = f"rank {r}" if i == 0 else ""
            deps = ", ".join(t.deps) if t.deps else "(root)"
            lines.append(f"{prefix:<7} {connector} {t.name:<{width}}  ← {deps}")
    lines.append("")
    return "\n".join(lines)


def _render_progress(tasks: list[Task]) -> Table:
    icons = {
        _PENDING: "[dim]·[/]", _RUNNING: "[yellow]▶[/]", _DONE: "[green]✓[/]",
        _SKIPPED: "[blue]↷[/]", _FAILED: "[red]✗[/]", _BLOCKED: "[dim]⊘[/]",
    }
    table = Table(title="Rollout progress")
    table.add_column("")
    table.add_column("task")
    table.add_column("track", style="dim")
    table.add_column("elapsed", justify="right")
    for t in tasks:
        secs = f"{t.elapsed:.0f}s" if t.state in (_RUNNING, _DONE, _FAILED) else ""
        table.add_row(icons.get(t.state, "?"), t.name, t.track, secs)
    return table


def _print_timing_summary(tasks: list[Task], total: float) -> None:
    table = Table(title=f"Rollout timing  (total {total:.0f}s wall-clock)")
    table.add_column("task")
    table.add_column("state")
    table.add_column("seconds", justify="right")
    for t in sorted(tasks, key=lambda x: -x.elapsed):
        table.add_row(t.name, t.state, f"{t.elapsed:.0f}")
    console.print(table)


def _run_one(task: Task, ctx: Context) -> None:
    """Execute one task body with guard + retries. Runs in a worker thread."""
    if task.guard is not None:
        try:
            if task.guard():
                task.state = _SKIPPED
                log.info(f"[blue]↷ {task.name}: already satisfied, skipping[/]", extra={"markup": True})
                return
        except Exception:  # noqa: BLE001 — a flaky guard just means "not satisfied, run it"
            pass
    attempts = task.retries + 1
    for attempt in range(1, attempts + 1):
        try:
            task.run(ctx)
            return
        except Exception as exc:  # noqa: BLE001
            if attempt >= attempts:
                raise
            log.warning(
                f"[yellow]{task.name}: attempt {attempt}/{attempts} failed ({exc}); retrying[/]",
                extra={"markup": True},
            )
            time.sleep(5)


def run_dag(tasks: list[Task], max_workers: int = 8) -> None:
    """Execute a task DAG concurrently. Fail-fast per branch: on a task failure,
    in-flight independent tasks finish, dependents are left blocked, and a
    RolloutError aggregating all failures is raised at the end."""
    by_name = {t.name: t for t in tasks}
    console.print(render_dag_ascii(tasks))

    ts: graphlib.TopologicalSorter[str] = graphlib.TopologicalSorter()
    for t in tasks:
        ts.add(t.name, *t.deps)
    ts.prepare()

    ctx: Context = {}
    failures: dict[str, BaseException] = {}
    started = time.time()

    def _finish(name: str, exc: BaseException | None) -> None:
        task = by_name[name]
        task.ended = time.time()
        if exc is not None:
            task.state = _FAILED
            task.error = exc
            failures[name] = exc
            log.error(f"[red]✗ {name} failed: {exc}[/]", extra={"markup": True})
        elif task.state != _SKIPPED:
            task.state = _DONE
        if exc is None:
            ts.done(name)

    # --- Phase 1 (no live display): run interactive/no_live tasks (e.g. minikube, which
    # renders its own console progress) inline and serially, before the live display
    # starts, so the two don't fight. no_live tasks must form a dependency prefix; any
    # ready live-tasks discovered here are carried into phase 2. ---
    carried: list[str] = []
    while ts.is_active() and not failures:
        ready = list(ts.get_ready())
        if not ready:
            break
        pre = [n for n in ready if by_name[n].no_live]
        carried.extend(n for n in ready if not by_name[n].no_live)
        if not pre:
            break
        for name in pre:
            task = by_name[name]
            task.state = _RUNNING
            task.started = time.time()
            exc: BaseException | None = None
            try:
                _run_one(task, ctx)
            except Exception as e:  # noqa: BLE001
                exc = e
            _finish(name, exc)

    # --- Phase 2 (live display): everything else runs concurrently. ---
    def _submit(ex: ThreadPoolExecutor, futs: dict[Future[None], str], names: list[str]) -> None:
        for name in names:
            task = by_name[name]
            task.state = _RUNNING
            task.started = time.time()
            futs[ex.submit(_run_one, task, ctx)] = name

    if not failures and (carried or ts.is_active()):
        with (
            Live(_render_progress(tasks), console=console, refresh_per_second=4) as live,
            ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="rollout") as ex,
        ):
            futs: dict[Future[None], str] = {}
            _submit(ex, futs, carried or list(ts.get_ready()))
            while futs:
                done, _ = wait(futs, timeout=1, return_when=FIRST_COMPLETED)
                for fut in done:
                    name = futs.pop(fut)
                    _finish(name, fut.exception())
                # Fail-fast: once anything has failed, stop scheduling new work and
                # just drain the in-flight (independent) tasks.
                if not failures and ts.is_active():
                    _submit(ex, futs, list(ts.get_ready()))
                live.update(_render_progress(tasks))

    if failures:
        for t in tasks:
            if t.state == _PENDING:
                t.state = _BLOCKED
        console.print(_render_progress(tasks))

    _print_timing_summary(tasks, time.time() - started)
    if failures:
        raise RolloutError(failures)


# ==========================================
# CLI
# ==========================================
@click.group(help="Automate Minikube & Rook + OpenStack test environment setup.")
def cli() -> None:
    pass


@cli.command("setup", help="Run the full setup pipeline.")
@click.argument("image_name", required=False, default=None)
@click.option(
    "--image-transfer",
    type=click.Choice(["auto", "load", "remote"], case_sensitive=False),
    default="auto",
    show_default=True,
    help=(
        "How to make the image available to the cluster. "
        "'auto': load if found in local Podman, otherwise pull remotely. "
        "'load': always export from Podman and load into Minikube. "
        "'remote': always let pods pull the image from a registry."
    ),
)
@click.option(
    "--ceph-image",
    default=CEPH_IMAGE,
    show_default=True,
    help=(
        "Ceph container image for the initial CephCluster deploy. "
        "Defaults to the latest Squid release. Pass e.g. quay.io/ceph/ceph:v19.2.4 to pin, "
        "or quay.io/ceph/ceph:v20.2.1 (or newer) for Tentacle."
    ),
)
@click.option(
    "--vm-memory",
    type=int,
    default=VM_MEMORY_MB,
    show_default=True,
    help="Minikube VM memory in MiB. Only applied when creating the VM (`minikube delete` first).",
)
@click.option(
    "--cpus",
    type=int,
    default=VM_CPUS,
    show_default=True,
    help="Minikube VM vCPUs. Only applied when creating the VM.",
)
@click.option(
    "--osds",
    type=int,
    default=OSD_COUNT,
    show_default=True,
    help=(
        "Number of OSDs (one --extra-disk each). With size-1 pools this is the granularity "
        "of partial degradation: 6 OSDs means 'slow one OSD' stalls ~1/6 of requests. "
        "Only applied when creating the VM."
    ),
)
@click.option(
    "--openstack/--no-openstack",
    default=True,
    show_default=True,
    help="Deploy Keystone/Barbican. --no-openstack frees ~3 GiB when only the RADOS path is under test.",
)
def setup_cmd(
    image_name: str | None,
    image_transfer: str,
    ceph_image: str,
    vm_memory: int,
    cpus: int,
    osds: int,
    openstack: bool,
) -> None:
    """
    IMAGE_NAME: Optional container image to use for Ceph daemons.
    If provided, the image will be loaded and configured.
    If omitted, the stock image is used.
    """
    main(image_name, image_transfer, ceph_image, vm_memory, cpus, osds, openstack)


def build_setup_tasks(
    image_name: str | None,
    image_transfer: str,
    ceph_image: str = CEPH_IMAGE,
    vm_memory: int = VM_MEMORY_MB,
    cpus: int = VM_CPUS,
    osds: int = OSD_COUNT,
    openstack: bool = True,
) -> list[Task]:
    """Build the setup DAG. Pure construction with no side effects, so the graph can be
    rendered/inspected (render_dag_ascii) or validated without running the pipeline."""

    # --- Task bodies (each receives the shared Context; see run_dag). Existing
    # deploy_*/setup_* functions are reused unchanged; these are thin wrappers
    # that add the idempotency short-circuits and cross-task data hand-off. ---

    def t_minikube(ctx: Context) -> None:
        if is_minikube_running():
            log.info("Minikube already running.")
            # memory/cpus/extra-disks are baked in at VM creation, so a running VM keeps
            # whatever shape it was created with — say so rather than silently ignoring
            # the flags (a 3-OSD VM behaves very differently under partial faults).
            log.info("Note: VM sizing flags apply only to a fresh VM (`minikube delete` first).")
            # The resolver override doesn't survive a `minikube stop/start`, so re-apply
            # it on every run rather than only at VM creation.
            _fix_minikube_dns()
        else:
            start_minikube(memory_mb=vm_memory, cpus=cpus, osds=osds)
            kr8s.api()  # initialise the client once minikube's kubeconfig exists

    def t_rook(ctx: Context) -> None:
        # optional custom Ceph image (folded in here so the only CephCluster
        # mutations are serialised before `monitoring`)
        if is_rook_deployed() and is_ceph_healthy():
            log.info("Rook + Ceph already healthy, skipping deploy.")
        else:
            deploy_rook(ceph_image)
            _wait_for_condition("Ceph HEALTH_OK", is_ceph_healthy, timeout=300, interval=10)
            if image_name is not None:
                if image_transfer == "load" or (image_transfer == "auto" and is_local_image(image_name)):
                    log.info(f"Loading image [bold]{image_name}[/] into Minikube from Podman.", extra={"markup": True})
                    load_image_to_minikube(image_name)
                else:
                    log.info(f"Image [bold]{image_name}[/] will be pulled by the pods.", extra={"markup": True})
                set_ceph_image(image_name)
                _wait_for_condition("Ceph HEALTH_OK", is_ceph_healthy, timeout=300, interval=10)

    def t_toolbox(ctx: Context) -> None:
        deploy_toolbox()

    def t_object_store(ctx: Context) -> None:
        deploy_object_store()

    def t_basic_smoke(ctx: Context) -> None:
        with port_forward("rook-ceph-rgw-my-store", "rook-ceph", RGW_LOCAL_PORT, RGW_PORT):
            run_smoke_tests()

    def t_os_ns(ctx: Context) -> None:
        setup_openstack_namespace()

    def t_mariadb(ctx: Context) -> None:
        deploy_mariadb()

    def t_keystone(ctx: Context) -> None:
        deploy_keystone_native()

    def t_barbican(ctx: Context) -> None:
        deploy_barbican_native()

    def t_setup_ks(ctx: Context) -> None:
        with port_forward("keystone-api", "openstack", KEYSTONE_LOCAL_PORT, 5000):
            ctx["ks_result"] = setup_keystone(f"http://localhost:{KEYSTONE_LOCAL_PORT}")

    def t_setup_barb(ctx: Context) -> None:
        with (
            port_forward("keystone-api", "openstack", KEYSTONE_LOCAL_PORT, 5000),
            port_forward("barbican-api", "openstack", BARBICAN_LOCAL_PORT, 9311),
        ):
            ctx["key_uuid"] = setup_barbican(
                keystone_url=f"http://localhost:{KEYSTONE_LOCAL_PORT}",
                rgwcrypt_user_id=ctx["ks_result"]["rgwcrypt_user_id"],
                barbican_url=f"http://localhost:{BARBICAN_LOCAL_PORT}",
            )

    def t_prom_stack(ctx: Context) -> None:
        deploy_prom_stack()

    def t_rook_monitoring(ctx: Context) -> None:
        deploy_rook_monitoring()

    def t_mtail(ctx: Context) -> None:
        deploy_mtail()

    def t_k6(ctx: Context) -> None:
        install_k6_operator()

    def t_tracing(ctx: Context) -> None:
        deploy_tracing()

    def t_reconfigure(ctx: Context) -> None:
        reconfigure_object_store_for_keystone(KEYSTONE_CLUSTER_URL)

    def t_openstack_smoke(ctx: Context) -> None:
        with port_forward("rook-ceph-rgw-my-store", "rook-ceph", RGW_LOCAL_PORT, RGW_PORT):
            _wait_for_condition(
                "RGW API to be reachable",
                lambda: httpx.get(f"http://localhost:{RGW_LOCAL_PORT}").status_code in (200, 403),
                timeout=60,
                interval=3,
            )
            run_openstack_smoke_tests(
                ctx["ks_result"]["ec2_access"], ctx["ks_result"]["ec2_secret"], ctx["key_uuid"]
            )

    # --- The DAG. Edges are the single source of truth for ordering; the ASCII
    # graph and the concurrency both derive from `deps`. ---
    tasks = [
        Task("minikube", t_minikube, track="core", no_live=True),
        # Ceph track
        Task("rook", t_rook, deps=("minikube",), track="ceph"),
        Task("toolbox", t_toolbox, deps=("rook",), guard=is_toolbox_deployed, track="ceph"),
        # Deliberately unguarded: `is_object_store_ready` would short-circuit the task and
        # silently drop spec changes — and this rig exists to change that spec (gateway
        # rgwConfig for the fix matrix, hostNetwork for tracing, pool parameters). The body
        # is idempotent (_apply + wait), so re-running costs ~30s and converges.
        Task("object_store", t_object_store, deps=("rook",), track="ceph"),
        # basic S3 smoke is skipped once the store is Keystone-configured (matches prior behaviour)
        Task("basic_smoke", t_basic_smoke, deps=("object_store",),
             guard=is_object_store_keystone_configured, track="ceph"),
        # Monitoring branch. The prom stack install is independent of Rook —
        # it runs in parallel with the Ceph track. Rook-Ceph gets wired into
        # the stack once both are up.
        Task("prom_stack", t_prom_stack, deps=("minikube",),
             guard=is_prom_stack_deployed, track="monitoring"),
        Task("rook_monitoring", t_rook_monitoring, deps=("prom_stack", "rook"),
             guard=is_rook_monitoring_deployed, track="monitoring"),
        Task("mtail", t_mtail, deps=("prom_stack",), guard=is_mtail_deployed, track="monitoring"),
        # k6 operator: the dashboard ConfigMap lands in MONITORING_NAMESPACE, so
        # depend on prom_stack for the namespace to exist. The operator itself
        # would install without it, but this way the dashboard actually gets picked up.
        Task("k6", t_k6, deps=("prom_stack",), guard=is_k6_operator_deployed, track="monitoring"),
        # Collector + Tempo + datasource only. Emitting RGW spans additionally requires
        # `minirook tracing enable`, which moves RGW onto hostNetwork — too invasive to
        # do implicitly during setup.
        Task("tracing", t_tracing, deps=("prom_stack",), guard=is_tracing_deployed, track="monitoring"),
    ]

    if openstack:
        tasks += [
            # OpenStack track
            Task("os_ns", t_os_ns, deps=("minikube",),
                 guard=lambda: is_namespace_exists("openstack"), track="openstack"),
            Task("mariadb", t_mariadb, deps=("os_ns",), guard=is_mariadb_deployed, track="openstack"),
            Task("keystone", t_keystone, deps=("mariadb",), guard=is_keystone_native_deployed, track="openstack"),
            Task("barbican", t_barbican, deps=("mariadb",), guard=is_barbican_native_deployed, track="openstack"),
            Task("setup_ks", t_setup_ks, deps=("keystone",), track="openstack"),
            Task("setup_barb", t_setup_barb, deps=("setup_ks", "barbican"), track="openstack"),
            # Join + final verification
            Task("reconfigure", t_reconfigure, deps=("object_store", "setup_ks", "setup_barb"), track="join"),
            Task("openstack_smoke", t_openstack_smoke, deps=("reconfigure",), track="join"),
        ]

    return tasks


def main(
    image_name: str | None,
    image_transfer: str,
    ceph_image: str = CEPH_IMAGE,
    vm_memory: int = VM_MEMORY_MB,
    cpus: int = VM_CPUS,
    osds: int = OSD_COUNT,
    openstack: bool = True,
) -> None:
    log.info("[bold magenta]Starting Rook-Ceph Test Environment Setup (parallel DAG)[/]", extra={"markup": True})
    run_dag(build_setup_tasks(image_name, image_transfer, ceph_image, vm_memory, cpus, osds, openstack))
    log.info("[bold green]All done![/bold green]", extra={"markup": True})


def _get_ec2_credentials(keystone_url: str, user_name: str = "test-user") -> tuple[str, str]:
    """Fetch EC2 access/secret for a Keystone user. Raises if user or credential is missing."""
    token = _ks_token(keystone_url, "admin", "password", "admin")
    headers = {"X-Auth-Token": token}

    r = httpx.get(f"{keystone_url}/v3/users", headers=headers, params={"name": user_name})
    r.raise_for_status()
    users = r.json()["users"]
    if not users:
        raise RuntimeError(f"Keystone user '{user_name}' not found")
    user_id = users[0]["id"]

    r = httpx.get(f"{keystone_url}/v3/users/{user_id}/credentials/OS-EC2", headers=headers)
    r.raise_for_status()
    creds = r.json()["credentials"]
    if not creds:
        raise RuntimeError(f"No EC2 credentials for Keystone user '{user_name}'")
    return creds[0]["access"], creds[0]["secret"]


def _get_barbican_kms_key(keystone_url: str, barbican_url: str, name: str = "rgw-sse-kms-key") -> str | None:
    """Look up a Barbican secret UUID by name. Returns None if not present."""
    token = _ks_token(keystone_url, "admin", "password", "admin")
    headers = {"X-Auth-Token": token}
    r = httpx.get(f"{barbican_url}/v1/secrets", headers=headers, params={"name": name})
    r.raise_for_status()
    secrets = r.json().get("secrets", [])
    if not secrets:
        return None
    return str(secrets[0]["secret_ref"].rsplit("/", 1)[-1])


def _create_barbican_secret(
    barbican_url: str, token: str, name: str, rgwcrypt_user_id: str
) -> str:
    """Create a new Barbican AES-256 secret and grant rgwcrypt read access.
    Without the ACL grant, RGW (which authenticates to Barbican as the
    rgwcrypt user when serving SSE-KMS) gets 403 on the key fetch, which
    surfaces to S3 callers as PUT/GET 403 AccessDenied."""
    payload_b64 = base64.b64encode(os.urandom(32)).decode("ascii")
    body = {
        "name": name,
        "payload": payload_b64,
        "payload_content_type": "application/octet-stream",
        "payload_content_encoding": "base64",
        "algorithm": "aes",
        "bit_length": 256,
        "mode": "cbc",
    }
    r = httpx.post(
        f"{barbican_url}/v1/secrets",
        headers={"X-Auth-Token": token, "Content-Type": "application/json"},
        json=body,
    )
    r.raise_for_status()
    secret_ref = r.json()["secret_ref"]
    uuid = str(secret_ref.rsplit("/", 1)[-1])

    httpx.put(
        f"{barbican_url}/v1/secrets/{uuid}/acl",
        headers={"X-Auth-Token": token, "Content-Type": "application/json"},
        json={"read": {"users": [rgwcrypt_user_id], "project-access": False}},
    ).raise_for_status()
    return uuid


def _fetch_forward_info() -> dict[str, str | None]:
    """Fetch EC2 credentials and Barbican KMS key UUID for manual testing."""
    info: dict[str, str | None] = {"access": None, "secret": None, "kms_key": None}
    keystone_url = f"http://localhost:{KEYSTONE_LOCAL_PORT}"
    barbican_url = f"http://localhost:{BARBICAN_LOCAL_PORT}"
    try:
        info["access"], info["secret"] = _get_ec2_credentials(keystone_url)
    except Exception as e:
        log.warning(f"Could not fetch EC2 credentials: {e}")
    try:
        info["kms_key"] = _get_barbican_kms_key(keystone_url, barbican_url)
    except Exception as e:
        log.warning(f"Could not fetch Barbican KMS key: {e}")
    return info


ENV_FILE = "minirook-env.sh"


def _write_env_file(access: str, secret: str, kms_key: str | None) -> None:
    content = (
        f"# Generated by minirook.py forward — source this file:\n"
        f"#   source {ENV_FILE}\n"
        f"export ACCESS_KEY='{access}'\n"
        f"export SECRET_KEY='{secret}'\n"
    )
    if kms_key:
        content += f"export KMS_KEY='{kms_key}'\n"
    content += (
        f"\n"
        f"s3() {{\n"
        f"  s3cmd \\\n"
        f'    --access_key="$ACCESS_KEY" \\\n'
        f'    --secret_key="$SECRET_KEY" \\\n'
        f"    --host=localhost:{RGW_LOCAL_PORT} \\\n"
        f"    --host-bucket=localhost:{RGW_LOCAL_PORT} \\\n"
        f"    --no-ssl \\\n"
        f'    "$@"\n'
        f"}}\n"
    )
    with open(ENV_FILE, "w") as f:
        f.write(content)


@cli.command(
    "push-image",
    # short_help (not help) so the command list stays a one-liner while `push-image --help`
    # still shows the docstring's same-tag caveat, which is the whole point of the command.
    short_help="Transfer an image from local Podman into Minikube and point the Ceph daemons at it.",
)
@click.argument("image_name")
@click.option(
    "--force-restart",
    is_flag=True,
    help="Restart the Ceph daemons even when the image name changed (normally Rook rolls them itself).",
)
@click.option(
    "--wait/--no-wait",
    default=True,
    show_default=True,
    help="Wait for the daemons to come back Ready and the cluster to report HEALTH_OK.",
)
@click.option("--timeout", type=int, default=600, show_default=True, help="Seconds to wait per condition.")
def push_image_cmd(image_name: str, force_restart: bool, wait: bool, timeout: int) -> None:
    """Transfer an image from local Podman into Minikube and point the Ceph daemons at it.

    IMAGE_NAME: image in the local Podman store, e.g. localhost/ceph:dev.

    Rebuild-loop shortcut for an already-running cluster: `podman save` the image, load it
    into Minikube, and patch the CephCluster's cephVersion.image so mon/mgr/osd/rgw run it.

    Rebuilding under the same tag leaves the spec unchanged, so Rook has no reason to roll
    anything -- in that case the daemon pods are deleted to force them onto the new layer.
    """
    if not is_local_image(image_name):
        raise click.ClickException(
            f"'{image_name}' is not in the local Podman store (check `podman images`). "
            f"This command only transfers local images; to have the pods pull from a "
            f"registry instead, use `setup {image_name} --image-transfer remote`."
        )

    if not is_minikube_running():
        raise click.ClickException("Minikube is not running. Run `minirook setup` first.")

    kr8s.api()

    if not list(kr8s.get("cephclusters", namespace="rook-ceph")):
        raise click.ClickException("No CephCluster found in namespace 'rook-ceph'. Run `minirook setup` first.")

    image_id = local_image_id(image_name)
    if image_id:
        log.info(f"Pushing [bold]{image_name}[/] (image ID [bold]{image_id[:12]}[/])", extra={"markup": True})
    else:
        log.warning(f"Could not read the image ID for {image_name}; skipping the post-roll ID check.")

    load_image_to_minikube(image_name)
    previous = set_ceph_image(image_name)

    unchanged = previous == image_name
    if unchanged or force_restart:
        reason = (
            f"image name unchanged ({image_name}) — Rook sees no spec change, so it won't roll them"
            if unchanged
            else "--force-restart given"
        )
        log.info(f"Restarting Ceph daemons: {reason}.")
        restart_ceph_daemons()
        # We deleted the pods ourselves and the image name is already on their specs, so
        # readiness alone proves the restart completed — no image check needed.
        expected_image = None
    else:
        log.info(
            f"Image changed from [bold]{previous or '<unset>'}[/] to [bold]{image_name}[/]; leaving the roll to Rook.",
            extra={"markup": True},
        )
        expected_image = image_name

    if wait:
        _wait_for_condition(
            "Ceph daemon pods to be Ready",
            lambda: are_ceph_daemons_ready(expected_image),
            timeout=timeout,
            interval=5,
        )
        _wait_for_condition("Ceph HEALTH_OK", is_ceph_healthy, timeout=timeout, interval=10)
        log.info("Ceph daemon image IDs:")
        log_ceph_daemon_image_ids(image_id)
        log_rgw_version()
    else:
        log.info("Skipping the health wait (--no-wait); check with `kubectl -n rook-ceph get cephcluster`.")
        # The daemons are mid-roll, so their current IDs would be a snapshot of a moving
        # target — report the ID to look for instead of a misleading reading.
        if image_id:
            log.info(f"Expect the daemons to land on image ID {image_id[:12]}.")


@cli.command("forward", help="Port-forward all endpoints for manual testing. Ctrl+C to stop.")
def forward_cmd() -> None:
    kr8s.api()
    forwards: list[subprocess.Popen[bytes]] = []
    endpoints = [
        ("rook-ceph-rgw-my-store", "rook-ceph", RGW_LOCAL_PORT, RGW_PORT),
        ("keystone-api", "openstack", KEYSTONE_LOCAL_PORT, 5000),
        ("barbican-api", "openstack", BARBICAN_LOCAL_PORT, 9311),
    ]
    try:
        for svc, ns, local_port, remote_port in endpoints:
            log.info(f"Port-forwarding svc/{svc} in {ns} -> localhost:{local_port}...")
            pf = subprocess.Popen(
                ["kubectl", "port-forward", f"svc/{svc}", f"{local_port}:{remote_port}", "-n", ns],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            forwards.append(pf)

        # Wait for port-forwards to be ready before fetching creds
        import socket

        for port in (KEYSTONE_LOCAL_PORT, BARBICAN_LOCAL_PORT):
            for _ in range(30):
                time.sleep(1)
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except OSError:
                    pass

        info = _fetch_forward_info()

        log.info("")
        log.info("[bold green]All port-forwards active:[/]", extra={"markup": True})
        log.info(f"  RGW S3:    http://localhost:{RGW_LOCAL_PORT}")
        log.info(f"  Keystone:  http://localhost:{KEYSTONE_LOCAL_PORT}")
        log.info(f"  Barbican:  http://localhost:{BARBICAN_LOCAL_PORT}")

        access, secret, kms_key = info["access"], info["secret"], info["kms_key"]
        if access and secret:
            _write_env_file(access, secret, kms_key)
            log.info("")
            log.info("[bold green]EC2 credentials:[/]", extra={"markup": True})
            log.info(f"  ACCESS_KEY={info['access']}")
            log.info(f"  SECRET_KEY={info['secret']}")
            if info["kms_key"]:
                log.info(f"  KMS_KEY={info['kms_key']}")
            log.info("")
            log.info(f"Shell helper written to [bold]{ENV_FILE}[/]. Usage:", extra={"markup": True})
            log.info(f"  source {ENV_FILE}")
            log.info("  s3 ls")
            log.info("  s3 mb s3://my-bucket")
            log.info("  s3 put ./file.txt s3://my-bucket/")
            if info["kms_key"]:
                log.info(
                    "  s3 put --server-side-encryption --server-side-encryption-kms-id=$KMS_KEY ./file.txt s3://my-bucket/encrypted.txt"
                )
        else:
            log.warning("No EC2 credentials found. Run 'setup' first.")

        log.info("")
        log.info("Press Ctrl+C to stop.")

        # Block until Ctrl+C or a port-forward dies
        while True:
            for pf in forwards:
                if pf.poll() is not None:
                    log.warning(f"A port-forward exited (pid {pf.pid}, code {pf.returncode}), shutting down.")
                    raise KeyboardInterrupt
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Stopping port-forwards...")
    finally:
        for pf in forwards:
            pf.terminate()
        for pf in forwards:
            pf.wait()
        log.info("All port-forwards stopped.")


@cli.command("monitoring", help="Deploy Prometheus + Grafana + mtail for Ceph/RGW observability.")
def monitoring_cmd() -> None:
    kr8s.api()
    # Always reconcile: `helm upgrade --install` is idempotent, and reconciling
    # is the only way to apply new flag changes (e.g. enableRemoteWriteReceiver,
    # native-histograms) to an existing deployment without manual intervention.
    deploy_prom_stack()
    if is_rook_deployed():
        deploy_rook_monitoring()
    else:
        log.info("Rook not deployed — skipping Rook/Ceph monitoring integration.")
    # Always reconcile the full mtail stack — every _apply is idempotent,
    # the readiness wait is fast when already Ready, and unconditionally
    # re-applying self-heals partial deployments (e.g. a prior run that
    # died before creating the PodMonitor).
    deploy_mtail()
    log.info(
        f"Run `python minirook.py forward-monitoring` to expose Grafana on "
        f"localhost:{GRAFANA_LOCAL_PORT} (admin / admin)."
    )


@cli.command("forward-monitoring", help="Port-forward Grafana, Prometheus, and (if present) mtail. Ctrl+C to stop.")
def forward_monitoring_cmd() -> None:
    kr8s.api()
    if not is_prom_stack_deployed():
        log.warning("Monitoring stack is not deployed. Run `monitoring` first.")
        return
    forwards: list[subprocess.Popen[bytes]] = []
    endpoints = [
        ("kube-prometheus-stack-grafana", MONITORING_NAMESPACE, GRAFANA_LOCAL_PORT, 80),
        ("kube-prometheus-stack-prometheus", MONITORING_NAMESPACE, PROMETHEUS_LOCAL_PORT, 9090),
    ]
    mtail_active = is_mtail_deployed()
    if mtail_active:
        endpoints.append(("mtail", MONITORING_NAMESPACE, MTAIL_METRICS_PORT, MTAIL_METRICS_PORT))
    try:
        for svc, ns, local_port, remote_port in endpoints:
            log.info(f"Port-forwarding svc/{svc} in {ns} -> localhost:{local_port}...")
            pf = subprocess.Popen(
                ["kubectl", "port-forward", f"svc/{svc}", f"{local_port}:{remote_port}", "-n", ns],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            forwards.append(pf)

        log.info("")
        log.info("[bold green]Monitoring port-forwards active:[/]", extra={"markup": True})
        log.info(f"  Grafana:    http://localhost:{GRAFANA_LOCAL_PORT}  (admin / admin)")
        log.info(f"  Prometheus: http://localhost:{PROMETHEUS_LOCAL_PORT}")
        if mtail_active:
            log.info(f"  mtail:      http://localhost:{MTAIL_METRICS_PORT}/metrics")
        log.info("")
        log.info("Press Ctrl+C to stop.")

        while True:
            for pf in forwards:
                if pf.poll() is not None:
                    log.warning(f"A port-forward exited (pid {pf.pid}, code {pf.returncode}), shutting down.")
                    raise KeyboardInterrupt
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Stopping port-forwards...")
    finally:
        for pf in forwards:
            pf.terminate()
        for pf in forwards:
            pf.wait()
        log.info("All port-forwards stopped.")


@cli.group("k6", help="Drive k6 load tests via the k6-operator.")
def k6_cmd() -> None:
    pass


@k6_cmd.command("install", help="Install k6-operator and import the k6 Grafana dashboard.")
def k6_install_cmd() -> None:
    kr8s.api()
    if not is_prom_stack_deployed():
        log.warning("Monitoring stack is not deployed. Run `monitoring` first to enable Prometheus remote-write.")
        return
    if is_k6_operator_deployed():
        log.info("k6-operator already deployed, refreshing dashboard only.")
        try:
            _apply(_k6_dashboard_configmap(_fetch_k6_dashboard()))
        except Exception as e:
            log.warning(f"Could not import k6 Grafana dashboard: {e}")
        return
    install_k6_operator()


@k6_cmd.command("run", help="Run a k6 scenario against the live stack.")
@click.argument("target", type=click.Choice(list(_K6_RUN_TARGETS), case_sensitive=False))
@click.option("--vus", type=int, default=5, show_default=True, help="Virtual users (ignored when --scenario is set).")
@click.option(
    "--duration", type=str, default="30s", show_default=True,
    help="Test duration (ignored when --scenario is set).",
)
@click.option("--parallelism", type=int, default=1, show_default=True, help="Number of k6-operator runner pods.")
@click.option("--keep", is_flag=True, help="Leave the TestRun resource around after completion.")
@click.option(
    "--weights", type=str, default=None,
    help="[mixed] op weights, e.g. 'get=60,put=30,delete=10' or 'put=100'.",
)
@click.option(
    "--preseed",
    type=str,
    default=None,
    help="[mixed] preseed mode: 'none', '<duration>' (e.g. '30s'), or 'existing' (LIST the bucket).",
)
@click.option("--preseed-list-max", type=int, default=None, help="[mixed] cap for PRESEED=existing LIST pagination.")
@click.option("--object-size", type=int, default=None, help="[mixed] PUT body size in bytes.")
@click.option(
    "--scenario",
    type=click.Choice(list(_MIXED_SCENARIOS), case_sensitive=False),
    default=None,
    help="[mixed] use a load-shape preset instead of --vus/--duration. 'constant' requires --rate.",
)
@click.option(
    "--rate",
    type=int,
    default=None,
    help="[mixed] constant-arrival-rate iter/s. Implies --scenario constant; --duration sets how long.",
)
@click.option(
    "--buckets",
    type=int,
    default=1,
    show_default=True,
    help="[mixed] Number of buckets to spread load across (named k6-bench, or k6-bench-0..N-1).",
)
@click.option(
    "--sse",
    type=click.Choice(["none", "request", "bucket"], case_sensitive=False),
    default=None,
    help=(
        "[mixed] SSE-KMS mode. 'none': no encryption. 'request': per-PUT SSE-KMS "
        "headers with one Barbican secret per bucket. 'bucket': PutBucketEncryption "
        "default-encryption per bucket. Default: 'bucket' if keystone+barbican are "
        "deployed, else 'none'."
    ),
)
@click.option(
    "--skip-setup",
    is_flag=True,
    help=(
        "[mixed] Skip bucket/Barbican setup; assume `k6 prepare-buckets` already ran. "
        "Reads bucket names from --buckets; relies on bucket-level encryption being "
        "already configured server-side."
    ),
)
@click.option(
    "--request-timeout",
    default=None,
    help="[mixed] per-request timeout (e.g. '5s'). Short timeouts + retries drive the retry-storm case.",
)
@click.option(
    "--max-retries",
    type=int,
    default=None,
    help="[mixed] client retries per request on timeout/5xx. 0 (default) = no retries.",
)
@click.option(
    "--retry-backoff",
    "retry_backoff_ms",
    type=int,
    default=None,
    help="[mixed] base backoff in ms; doubles per attempt.",
)
@click.option(
    "--retry-jitter",
    type=float,
    default=None,
    help="[mixed] fraction of each backoff removed at random (0 = synchronised storm, 1 = full jitter).",
)
def k6_run_cmd(
    target: str,
    vus: int,
    duration: str,
    parallelism: int,
    keep: bool,
    weights: str | None,
    preseed: str | None,
    preseed_list_max: int | None,
    object_size: int | None,
    scenario: str | None,
    rate: int | None,
    buckets: int,
    sse: str | None,
    skip_setup: bool,
    request_timeout: str | None,
    max_retries: int | None,
    retry_backoff_ms: int | None,
    retry_jitter: float | None,
) -> None:
    kr8s.api()
    if not is_k6_operator_deployed():
        log.warning("k6-operator is not deployed. Run `k6 install` first.")
        return
    run_k6_scenario(
        target,
        vus,
        duration,
        keep,
        parallelism=parallelism,
        weights=weights,
        preseed=preseed,
        preseed_list_max=preseed_list_max,
        object_size=object_size,
        scenario=scenario,
        rate=rate,
        buckets=buckets,
        sse_mode=sse,
        skip_setup=skip_setup,
        request_timeout=request_timeout,
        max_retries=max_retries,
        retry_backoff_ms=retry_backoff_ms,
        retry_jitter=retry_jitter,
    )


@k6_cmd.command(
    "prepare-buckets",
    help=(
        "Pre-create k6-bench bucket(s) and (optionally) per-bucket default "
        "SSE-KMS encryption. Idempotent: re-running reuses existing buckets "
        "and the KMSMasterKeyID currently set on them."
    ),
)
@click.option(
    "--buckets",
    type=int,
    default=1,
    show_default=True,
    help="Number of buckets to create (k6-bench, or k6-bench-0..N-1).",
)
@click.option(
    "--sse",
    type=click.Choice(["none", "bucket"], case_sensitive=False),
    default=None,
    help=(
        "SSE-KMS mode. 'bucket' = PutBucketEncryption default encryption with "
        "one Barbican secret per bucket. Default: 'bucket' if keystone+barbican "
        "are deployed, else 'none'."
    ),
)
def k6_prepare_buckets_cmd(buckets: int, sse: str | None) -> None:
    kr8s.api()
    if sse is None:
        sse = (
            "bucket"
            if is_keystone_native_deployed() and is_barbican_native_deployed()
            else "none"
        )
    _setup_mixed_workload(buckets, sse)


@k6_cmd.command(
    "teardown-buckets",
    help=(
        "Empty and delete k6-bench bucket(s). With --purge-secrets, also "
        "deletes the Barbican secrets referenced by each bucket's encryption "
        "config (does not chase orphaned secrets)."
    ),
)
@click.option(
    "--buckets",
    type=int,
    default=1,
    show_default=True,
    help="Number of buckets to remove (matches --buckets used at prepare time).",
)
@click.option(
    "--purge-secrets",
    is_flag=True,
    help="Also delete the per-bucket Barbican secrets discovered via get_bucket_encryption.",
)
def k6_teardown_buckets_cmd(buckets: int, purge_secrets: bool) -> None:
    kr8s.api()
    _teardown_mixed_workload(buckets, purge_secrets)


# ==========================================
# Experiments (orchestration + signal capture)
# ==========================================
# One command per run: baseline -> fault -> recover, with every candidate signal captured
# to a directory so the analysis is offline and repeatable.
#
# Why this exists rather than a shell loop: an ad-hoc `kubectl exec ... ceph tell` sequence
# silently left a fault half-armed (delay type unset, so nothing was delayed) and the run
# looked like "the fault has no effect" for 20 minutes. Every fault here is armed through
# `osd_inject`, which reads the options back from each daemon, and the run records what it
# observed — so a null result can be trusted as a null result.
#
# Ordering matters too: the fault must land *after* the workload's setup phase. Injecting
# first makes k6's own bucket creation time out, and the run dies in setup having generated
# no load at all.

RUNS_DIR = Path(__file__).parent / "runs"

# How much of the pre-fault period counts as steady-state baseline. Everything earlier is the
# workload's setup/preseed and must not be compared against the fault window (see meta.json
# "phases"). Long enough to average out a 1m rate window, short enough to exclude warmup.
STEADY_WINDOW_SECONDS = 45

# The Job-1 candidates plus the ground truth to score them against (§8). Names are the
# column names in signals.csv; every one was verified present on the live rig.
_SIGNALS: dict[str, str] = {
    # --- client-side end-to-end (the signal that should FAIL the "flat under benign
    # slowness" test on big transfers) ---
    "k6_e2e_p50": 'histogram_quantile(0.50, sum(rate(k6_http_req_duration_seconds[1m])) by (le))',
    "k6_e2e_p95": 'histogram_quantile(0.95, sum(rate(k6_http_req_duration_seconds[1m])) by (le))',
    "k6_req_failed_rate": "k6_http_req_failed_rate",
    # --- server-side end-to-end, from the RGW log via mtail ---
    "rgw_beast_lat_p50": 'histogram_quantile(0.50, sum(rate(rgw_beast_latency_seconds_bucket[1m])) by (le))',
    "rgw_beast_lat_p95": 'histogram_quantile(0.95, sum(rate(rgw_beast_latency_seconds_bucket[1m])) by (le))',
    # --- per-op server latency, from RGW's own perf counters ---
    "rgw_get_lat_avg": (
        "rate(ceph_rgw_op_get_obj_lat_sum[1m]) / clamp_min(rate(ceph_rgw_op_get_obj_lat_count[1m]), 0.001)"
    ),
    "rgw_put_lat_avg": (
        "rate(ceph_rgw_op_put_obj_lat_sum[1m]) / clamp_min(rate(ceph_rgw_op_put_obj_lat_count[1m]), 0.001)"
    ),
    # --- admission / queueing: the doc's "qlen -> 512" signal ---
    "rgw_qlen": "ceph_rgw_qlen",
    "rgw_qactive": "ceph_rgw_qactive",
    "rgw_req_rate": "rate(ceph_rgw_req[1m])",
    "rgw_failed_req_rate": "rate(ceph_rgw_failed_req[1m])",
    # --- RADOS sojourn candidates. The objecter counters embed the objecter's *pointer* in
    # the metric name (ceph_objecter_0xaaaad1c94140_op_active), which changes on every RGW
    # restart — so they must be matched by regex, never by exact name. ---
    # The obvious `sum(rate({__name__=~...}[1m]))` is rejected with "vector cannot contain
    # metrics with the same labelset": rate() strips __name__, and these series differ by
    # nothing else, so they collapse into duplicates. Aggregating first (last_over_time
    # keeps __name__) and rating the sum via a subquery is the form Prometheus accepts.
    "objecter_op_active": 'sum({__name__=~"ceph_objecter_.*_op_active"})',
    "objecter_op_r_rate": 'rate(sum(last_over_time({__name__=~"ceph_objecter_.*_op_r"}[1m]))[5m:1m])',
    "objecter_op_w_rate": 'rate(sum(last_over_time({__name__=~"ceph_objecter_.*_op_w"}[1m]))[5m:1m])',
    # --- OSD-side truth. Measured: these DO track an injected messenger delay (osd_op_r
    # latency 0.3ms -> 361ms under a 2s injection on 2 of 6 OSDs), because the delayed
    # delivery is counted inside the op's latency. Useful as ground truth for "is the
    # backend actually slow", independent of anything RGW reports. ---
    "osd_op_lat_avg": (
        "sum(rate(ceph_osd_op_latency_sum[1m])) / clamp_min(sum(rate(ceph_osd_op_latency_count[1m])), 0.001)"
    ),
    "osd_op_r_lat_avg": (
        "sum(rate(ceph_osd_op_r_latency_sum[1m])) / clamp_min(sum(rate(ceph_osd_op_r_latency_count[1m])), 0.001)"
    ),
    "osd_op_w_lat_avg": (
        "sum(rate(ceph_osd_op_w_latency_sum[1m])) / clamp_min(sum(rate(ceph_osd_op_w_latency_count[1m])), 0.001)"
    ),
    "osd_op_in_progress": "sum(ceph_osd_op)",
    # --- the queue-vs-service split, which is what actually discriminates overload from
    # benign slowness. Measured on the healthy control: switching from 4KiB to 4MiB objects
    # raised total op latency 76x with nothing wrong, so total latency conflates "slow
    # because the op is big" with "slow because the OSD is saturated". Queue wait should rise
    # only in the second case, while service time rises in both — so the pair separates them
    # in a way neither alone can. ---
    "osd_op_queue_lat_avg": (
        "sum(rate(ceph_osd_op_before_queue_op_lat_sum[1m])) / "
        "clamp_min(sum(rate(ceph_osd_op_before_queue_op_lat_count[1m])), 0.001)"
    ),
    "osd_op_prepare_lat_avg": (
        "sum(rate(ceph_osd_op_prepare_latency_sum[1m])) / "
        "clamp_min(sum(rate(ceph_osd_op_prepare_latency_count[1m])), 0.001)"
    ),
    "osd_op_process_lat_avg": (
        "sum(rate(ceph_osd_op_process_latency_sum[1m])) / "
        "clamp_min(sum(rate(ceph_osd_op_process_latency_count[1m])), 0.001)"
    ),
    # --- k8s-level view of a wedged gateway, from kube-state-metrics. This replaces the
    # injected liveness probe: Rook's own readiness probe already fails when RGW stops
    # answering, which drops the pod from the Service endpoints (ready -> 0) and is visible
    # here. Restarts are included so a genuine crash loop is still distinguishable from a
    # gateway that is merely unready. ---
    "rgw_pod_ready": 'kube_pod_container_status_ready{container="rgw"}',
    "rgw_pod_restarts": 'kube_pod_container_status_restarts_total{container="rgw"}',
    # --- goodput vs offered, for the "shed vs hang" distinction ---
    "rgw_get_bytes_rate": "rate(ceph_rgw_op_get_obj_bytes[1m])",
    "rgw_put_bytes_rate": "rate(ceph_rgw_op_put_obj_bytes[1m])",
}


# Fault profiles usable by `experiment run`. Each returns a human-readable description of
# what it armed. "healthy" arms nothing: it is the control run every comparison needs.
def _profile_healthy(**_: Any) -> str:
    return "no fault (control)"


def _profile_partial_osd(delay: str = "300ms", percent: int = 20, probability: float = 1.0, **_: Any) -> str:
    require_delay_path_armed()
    targets = _osds_for_percent(percent)
    osd_inject(targets, {
        "ms_inject_delay_max": str(_duration_seconds(delay)),
        "ms_inject_delay_probability": str(probability),
    })
    return f"messenger delay <= {delay} (p={probability}) on osd {targets}"


def _profile_aggregate(delay: str = "300ms", probability: float = 1.0, **_: Any) -> str:
    require_delay_path_armed()
    targets = _all_osd_ids()
    osd_inject(targets, {
        "ms_inject_delay_max": str(_duration_seconds(delay)),
        "ms_inject_delay_probability": str(probability),
    })
    return f"messenger delay <= {delay} (p={probability}) on all OSDs {targets}"


def _profile_dispatch_delay(delay: str = "300ms", percent: int = 20, probability: float = 0.2, **_: Any) -> str:
    targets = _osds_for_percent(percent)
    osd_inject(targets, {
        "osd_debug_inject_dispatch_delay_duration": str(_duration_seconds(delay)),
        "osd_debug_inject_dispatch_delay_probability": str(probability),
    })
    return f"dispatch delay {delay} (p={probability}) on osd {targets}"


def _profile_read_errors(percent: int = 20, **_: Any) -> str:
    targets = _osds_for_percent(percent)
    osd_inject(targets, {"bluestore_debug_inject_read_err": "true"})
    return f"BlueStore read errors on osd {targets}"


def _profile_osd_down(percent: int = 20, heartbeats: int = 300, **_: Any) -> str:
    targets = _osds_for_percent(percent)
    osd_inject(targets, {"heartbeat_inject_failure": str(heartbeats)})
    return f"heartbeat failure x{heartbeats} on osd {targets}"


def _profile_slow_index(delay: str = "400ms", probability: float = 1.0, **_: Any) -> str:
    mapping = bucket_index_osds()
    if not mapping:
        raise click.ClickException("No bucket index shards found — run the workload's setup first.")
    target = [max(mapping, key=lambda osd: len(mapping[osd]))]
    osd_inject(target, {
        "osd_debug_inject_dispatch_delay_duration": str(_duration_seconds(delay)),
        "osd_debug_inject_dispatch_delay_probability": str(probability),
    })
    return f"index dispatch delay {delay} (p={probability}) on osd {target} (index primary)"


EXPERIMENT_PROFILES: dict[str, Callable[..., str]] = {
    "slow-index": _profile_slow_index,
    "healthy": _profile_healthy,
    "partial-osd": _profile_partial_osd,
    "aggregate": _profile_aggregate,
    "dispatch-delay": _profile_dispatch_delay,
    "read-errors": _profile_read_errors,
    "osd-down": _profile_osd_down,
}


# Cap on bytes in flight across all VUs. The transfer-heavy arm is what pushes this rig over:
# object_size x VUs of payload sits in RGW, the client and the kernel at once, and exceeding
# the VM's headroom stops the VM rather than degrading it.
INFLIGHT_BUDGET_BYTES = 64 * 1024 * 1024

# The load generator runs *inside* the cluster, so it competes with RGW and the OSDs for the
# VM's vCPUs — and the kube-apiserver loses that fight before anything else does. Measured: at
# 150 VUs the node's load average hit 9 on 8 vCPUs and the apiserver stopped answering (memory
# was fine, 16 GiB free), taking the run's own kubectl calls down with it. Past ~2x vCPU count
# the rig measures its own scheduler rather than RGW.
SAFE_VUS_PER_VCPU = 8


def _warn_if_vus_exceed_cpu(vus: int) -> None:
    """Warn when the requested load is enough to starve the control plane (see SAFE_VUS_PER_VCPU).

    A warning rather than a hard cap: the right VU count depends on object size and op mix, and
    a deliberate overload of the *rig* is occasionally the point. But it should never be a
    surprise, because the failure mode is the apiserver going away mid-run.
    """
    try:
        nodes = list(kr8s.get("nodes"))
        cpus = int(nodes[0].raw["status"]["capacity"]["cpu"]) if nodes else 0
    except Exception:  # noqa: BLE001
        return
    if cpus and vus > cpus * SAFE_VUS_PER_VCPU:
        log.warning(
            f"{vus} VUs on a {cpus}-vCPU node exceeds ~{cpus * SAFE_VUS_PER_VCPU}: k6 runs in-cluster, "
            f"so this can starve the kube-apiserver and abort the run. Prefer lowering "
            f"rgw_thread_pool_size (`minirook fault rgw-threads --size 16`) to reach saturation "
            f"at a load this rig can actually generate."
        )


def _warn_if_inflight_exceeds_budget(vus: int, object_size: int | None) -> None:
    """Warn when object_size x VUs of payload exceeds what this rig survives.

    Measured the hard way: 4 MiB objects at 30 VUs stopped the VM outright, and the unclean
    shutdown corrupted the mon store into a full rebuild. Big-object arms want either smaller
    objects or fewer VUs.
    """
    if not object_size:
        return
    inflight = object_size * vus
    if inflight > INFLIGHT_BUDGET_BYTES:
        log.warning(
            f"{vus} VUs x {object_size}B = {inflight / 1e6:.0f} MB in flight, over the "
            f"~{INFLIGHT_BUDGET_BYTES / 1e6:.0f} MB this rig has been shown to survive. "
            f"Consider fewer VUs or smaller objects — exceeding it has stopped the VM."
        )


# Signals worth printing at the end of a run: enough to tell "it degraded" from "nothing
# happened" without opening the CSV, and no more.
_HEADLINE_SIGNALS = (
    "rgw_req_rate",
    "rgw_put_bytes_rate",
    "k6_e2e_p95",
    "k6_req_failed_rate",
    "rgw_qlen",
    "objecter_op_active",
    "osd_op_queue_lat_avg",
    "rgw_pod_ready",
)


def _phase_medians(csv_path: Path, phases: dict[str, list[float]]) -> dict[str, dict[str, float]]:
    """Median of each signal within each phase, read back from the run's own signals.csv.

    Read from the artifact rather than kept in memory so the numbers printed are exactly the
    numbers a later analysis will see.
    """
    buckets: dict[str, dict[str, list[float]]] = {}
    with csv_path.open(newline="") as fh:
        for row in csv.DictReader(fh):
            try:
                value = float(row["value"])
                ts = float(row["timestamp"])
            except ValueError:
                continue  # NaN / +Inf: Prometheus emits these for empty rate windows
            if not math.isfinite(value):
                continue
            for phase, (begin, end) in phases.items():
                if begin <= ts <= end:
                    buckets.setdefault(row["signal"], {}).setdefault(phase, []).append(value)
    return {
        signal: {phase: statistics.median(values) for phase, values in by_phase.items()}
        for signal, by_phase in buckets.items()
    }


def _print_run_summary(medians: dict[str, dict[str, float]]) -> None:
    """Print steady-vs-fault for the headline signals.

    `steady` deliberately excludes warmup — comparing the whole pre-fault period against the
    fault window makes a no-fault control look like a 3.6x regression.
    """
    table = Table(title="Steady -> fault (medians)")
    table.add_column("signal")
    table.add_column("steady", justify="right")
    table.add_column("fault", justify="right")
    table.add_column("change", justify="right")
    for signal in _HEADLINE_SIGNALS:
        phases = medians.get(signal, {})
        steady, fault = phases.get("steady"), phases.get("fault")
        if steady is None or fault is None:
            table.add_row(signal, "-" if steady is None else f"{steady:.4g}",
                          "-" if fault is None else f"{fault:.4g}", "-")
            continue
        change = f"{fault / steady:.2f}x" if steady else ("--" if not fault else "0 -> +")
        table.add_row(signal, f"{steady:.4g}", f"{fault:.4g}", change)
    console.print(table)


def _write_json(path: Path, payload: Any) -> None:
    """Write a run artifact. `default=str` so a stray non-serialisable value degrades to its
    repr instead of losing the whole file at the end of a long run."""
    path.write_text(json.dumps(payload, indent=2, default=str))


def _prom_query_range(client: httpx.Client, query: str, start: float, end: float, step: str) -> list[Any]:
    resp = client.get(
        "/api/v1/query_range",
        params={"query": query, "start": start, "end": end, "step": step},
        timeout=60,
    )
    resp.raise_for_status()
    return list(resp.json()["data"]["result"])


def _write_signals_csv(path: Path, start: float, end: float, step: str) -> dict[str, int]:
    """Capture every signal over the run window into tidy long-format CSV.

    Long format (timestamp, signal, labels, value) rather than one column per signal: the
    series have different label sets and cardinalities, and pandas can pivot whatever the
    analysis needs.
    """
    counts: dict[str, int] = {}
    with (
        service_url("kube-prometheus-stack-prometheus", MONITORING_NAMESPACE, 9090, PROMETHEUS_LOCAL_PORT) as base,
        httpx.Client(base_url=base) as client,
        path.open("w", newline="") as fh,
    ):
        writer = csv.writer(fh)
        writer.writerow(["timestamp", "signal", "labels", "value"])
        for name, query in _SIGNALS.items():
            try:
                results = _prom_query_range(client, query, start, end, step)
            except Exception as e:  # noqa: BLE001 — one bad query must not lose the whole run
                log.warning(f"signal {name}: query failed ({e})")
                counts[name] = 0
                continue
            rows = 0
            for series in results:
                labels = ",".join(f"{k}={v}" for k, v in sorted(series["metric"].items()) if k != "__name__")
                for ts, value in series["values"]:
                    writer.writerow([ts, name, labels, value])
                    rows += 1
            counts[name] = rows
            if rows == 0:
                # Loud, because a silently empty signal is indistinguishable from a flat one
                # in the analysis — and "flat under load" is exactly what Job 1 scores.
                log.warning(f"signal {name}: NO DATA over the run window")
    return counts


def _grafana_annotate(text: str, tags: list[str], when: float | None = None) -> None:
    """Mark an event on the Grafana timeline.

    Posted directly to Grafana's API rather than scraped from k8s events, because the Ceph
    injections produce no k8s events at all — and because the exact fault-arm timestamp is
    what makes the metric excursion readable.
    """
    payload: dict[str, Any] = {"text": text, "tags": tags}
    if when is not None:
        payload["time"] = int(when * 1000)
    try:
        with service_url("kube-prometheus-stack-grafana", MONITORING_NAMESPACE, 80, GRAFANA_LOCAL_PORT) as base:
            resp = httpx.post(
                f"{base}/api/annotations",
                json=payload,
                auth=("admin", "admin"),
                timeout=20,
            )
            resp.raise_for_status()
    except Exception as e:  # noqa: BLE001 — annotations are a convenience, never a run blocker
        log.warning(f"Could not annotate Grafana: {e}")


def _rgw_pod_state() -> dict[str, Any]:
    pods = list(kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-rgw"}))
    out: dict[str, Any] = {"pods": []}
    for pod in pods:
        statuses = pod.raw.get("status", {}).get("containerStatuses", [])
        out["pods"].append({
            "name": str(pod.name),
            "phase": pod.raw.get("status", {}).get("phase"),
            "restarts": {c.get("name"): c.get("restartCount") for c in statuses},
            "ready": {c.get("name"): c.get("ready") for c in statuses},
        })
    return out


def _capture_cluster_state() -> dict[str, Any]:
    # fault_status() already includes the RGW pod state, so it is not repeated here.
    state: dict[str, Any] = {"faults": fault_status()}
    try:
        state["ceph_status"] = ceph_json("ceph", "status")
        state["ceph_health_detail"] = ceph("ceph", "health", "detail")
    except Exception as e:  # noqa: BLE001
        state["ceph_error"] = str(e)
    return state


_RGW_SNAPSHOT_KEYS = (
    "rgw_thread_pool_size",
    "rgw_max_concurrent_requests",
    "rados_osd_op_timeout",
    "rgw_beast_enable_async",
    "jaeger_tracing_enable",
)


def rgw_admin_socket_json(*args: str) -> dict[str, Any]:
    """Run `ceph daemon <rgw asok> <args>` in the gateway pod and parse the JSON.

    The socket is globbed as `ceph-client.rgw*.asok` on purpose: the pod also holds
    ceph-client.ceph-exporter.asok, and taking the first *.asok alphabetically silently queries
    the exporter instead — which reports RGW options at their defaults and looks plausible.
    """
    pods = list(kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-rgw"}))
    if not pods:
        raise RuntimeError("no RGW pod found")
    script = f'ceph daemon "$(ls /var/run/ceph/ceph-client.rgw*.asok | head -1)" {" ".join(args)}'
    result = subprocess.run(
        ["kubectl", "exec", "-n", "rook-ceph", str(pods[0].name), "-c", "rgw", "--", "sh", "-c", script],
        capture_output=True, text=True, timeout=120,
    )
    if result.returncode != 0:
        raise RuntimeError(f"rgw admin socket {args} failed: {result.stderr.strip()}")
    parsed: dict[str, Any] = json.loads(result.stdout)
    return parsed


def _rgw_config_snapshot() -> dict[str, str]:
    """The RGW knobs that define which row of the fix matrix a run belongs to.

    Read from the gateway's admin socket, i.e. what the daemon is *actually* running. Two
    cheaper-looking routes are both wrong: `ceph config get client.rgw <key>` reads the generic
    section while Rook writes the daemon-specific `client.rgw.<store>.<instance>` one (observed:
    a run recorded thread_pool_size 512 while the daemon was running 16), and the mon config DB
    cannot see values passed on the daemon's command line at all.
    """
    try:
        # `config show` returns every option in one exec; asking per key cost six.
        config = rgw_admin_socket_json("config", "show")
    except Exception as e:  # noqa: BLE001 — metadata must never fail a run
        log.warning(f"Could not read RGW effective config: {e}")
        return {}
    return {key: str(config.get(key, "?")) for key in _RGW_SNAPSHOT_KEYS}


def _git_sha() -> str:
    result = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"],
        capture_output=True, text=True, cwd=str(Path(__file__).parent),
    )
    return result.stdout.strip() or "unknown"


def wait_for_rgw_serving(timeout: int = 180) -> None:
    """Block until the RGW service actually answers.

    A pod can report Ready before its Service endpoints have propagated, and the window is
    exactly when an experiment tends to start — after `fault rgw-threads` restarted the gateway.
    Observed: the load generator failed to connect 34s after the restart, and the run then spent
    five minutes measuring an idle cluster.
    """
    with service_url("rook-ceph-rgw-my-store", "rook-ceph", RGW_PORT, RGW_LOCAL_PORT) as base:
        def _serving() -> bool:
            return httpx.get(f"{base}/", timeout=10).status_code in (200, 403)

        _wait_for_condition("RGW to serve requests", _serving, timeout=timeout, interval=5)


def run_experiment(
    profile: str,
    workload: str = "mixed",
    vus: int = 40,
    duration: str = "5m",
    baseline: int = 90,
    fault_duration: int = 120,
    step: str = "10s",
    started_at: float | None = None,
    **profile_kwargs: Any,
) -> Path:
    """Run one experiment and return its artifact directory.

    Timeline: load starts -> `baseline` seconds of healthy traffic (long enough to cover the
    workload's own setup+preseed) -> fault armed -> `fault_duration` seconds -> fault cleared
    -> drain until the load run ends -> capture.
    """
    if profile not in EXPERIMENT_PROFILES:
        raise click.ClickException(f"Unknown profile {profile!r}; choose from {sorted(EXPERIMENT_PROFILES)}")
    _require_toolbox()
    _warn_if_vus_exceed_cpu(vus)
    _warn_if_inflight_exceeds_budget(vus, profile_kwargs.get("object_size"))

    wait_for_rgw_serving()

    started = started_at if started_at is not None else time.time()
    run_dir = RUNS_DIR / f"{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(started))}-{profile}"
    run_dir.mkdir(parents=True, exist_ok=True)
    log.info(f"[bold]Experiment {profile}[/] -> {run_dir}", extra={"markup": True})

    # Always start from a clean slate: a leftover injection from an aborted run poisons the
    # baseline, and a poisoned baseline reads exactly like "the fault did nothing".
    journal_start = len(_CEPH_JOURNAL)
    console.rule(f"[bold]{profile}[/] — preparing (clearing any leftover fault)")
    clear_faults()
    _write_json(run_dir / "state-before.json", _capture_cluster_state())

    def _load() -> dict[str, Any]:
        try:
            run_k6_scenario(
                workload, vus, duration,
                keep=False,
                # object_size is how the "benign slowness" arm of Job 1 is built: big
                # transfers are slow *without* the backend being overloaded, which is the
                # case end-to-end latency is expected to fail (§8 criterion b).
                object_size=profile_kwargs.get("object_size"),
                preseed=profile_kwargs.get("preseed", "20s"),
                weights=profile_kwargs.get("weights"),
                request_timeout=profile_kwargs.get("request_timeout", "30s"),
                max_retries=profile_kwargs.get("max_retries", 3),
                retry_backoff_ms=profile_kwargs.get("retry_backoff_ms", 200),
                sse_mode=profile_kwargs.get("sse_mode", "none"),
            )
            return {"ok": True}
        except Exception as e:  # noqa: BLE001 — the run's artifacts are still worth keeping
            log.warning(f"Load generator failed: {e}")
            return {"error": str(e)}

    with ThreadPoolExecutor(max_workers=1) as pool:
        load_future = pool.submit(_load)

        console.rule(f"[bold]{profile}[/] — baseline ({baseline}s, covers workload setup + preseed)")
        _grafana_annotate(f"experiment {profile}: baseline", ["experiment", f"profile:{profile}"])
        time.sleep(baseline)

        if load_future.done() and (early := load_future.result()).get("error"):
            # No point arming a fault against no load: the run would produce a full set of
            # flat signals that look like "the fault did nothing".
            clear_faults()
            raise click.ClickException(
                f"Load generator failed before the fault was armed ({early['error']}); "
                f"aborting instead of measuring an idle cluster."
            )

        fault_start = time.time()
        console.rule(f"[bold red]{profile}[/] — fault ({fault_duration}s)")
        description = EXPERIMENT_PROFILES[profile](**profile_kwargs)
        log.info(f"[bold red]Fault armed:[/] {description}", extra={"markup": True})
        _grafana_annotate(f"fault armed: {description}", ["experiment", "fault", f"profile:{profile}"])
        _write_json(run_dir / "state-fault.json", _capture_cluster_state())

        time.sleep(fault_duration)

        fault_end = time.time()
        console.rule(f"[bold]{profile}[/] — recovery (clearing fault, draining load)")
        clear_faults()
        _grafana_annotate(f"fault cleared: {profile}", ["experiment", "fault", f"profile:{profile}"])

        k6_result = load_future.result()

    ended = time.time()
    _write_json(run_dir / "state-after.json", _capture_cluster_state())

    console.rule(f"[bold]{profile}[/] — capture")
    rows = _write_signals_csv(run_dir / "signals.csv", started, ended, step)

    phases: dict[str, list[float]] = {
        "warmup": [started, max(started, fault_start - STEADY_WINDOW_SECONDS)],
        "steady": [max(started, fault_start - STEADY_WINDOW_SECONDS), fault_start],
        "fault": [fault_start, fault_end],
        "recovery": [fault_end, ended],
    }
    meta: dict[str, Any] = {
        "profile": profile,
        "description": description,
        "workload": workload,
        "vus": vus,
        "duration": duration,
        "baseline_seconds": baseline,
        "fault_seconds": fault_duration,
        "profile_kwargs": profile_kwargs,
        "window": {
            "start": started, "fault_start": fault_start, "fault_end": fault_end, "end": ended,
        },
        # Explicit phases, because comparing "everything before the fault" against the fault
        # window is wrong: the early part of a run is the workload's setup and preseed, whose
        # traffic shape differs completely from steady state. Measured consequence — a healthy
        # control run (no fault at all) showed request rate "rising 3.59x" purely from warmup.
        # Analysis should compare `steady` against `fault`, and ignore `warmup`.
        "phases": phases,
        "signal_rows": rows,
        "empty_signals": [name for name, count in rows.items() if count == 0],
        "rgw_config": _rgw_config_snapshot(),
        "osd_count": len(_all_osd_ids()),
        "ceph_version": ceph("ceph", "version", check=False),
        "minirook_sha": _git_sha(),
        "k6": k6_result,
    }
    medians = _phase_medians(run_dir / "signals.csv", phases)
    meta["headline_medians"] = {s: medians.get(s, {}) for s in _HEADLINE_SIGNALS}
    _write_json(run_dir / "meta.json", meta)

    # Exactly what this run did to the cluster, replayable and diffable between runs.
    commands = _CEPH_JOURNAL[journal_start:]
    (run_dir / "commands.sh").write_text(
        "#!/bin/sh\n"
        f"# Ceph commands issued by experiment '{profile}' ({description}).\n"
        "# Run inside the Rook toolbox:\n"
        "#   kubectl exec -it -n rook-ceph deploy/rook-ceph-tools -- sh commands.sh\n"
        "# On a vstart tree, prefix each with ./bin/ and drop the `ceph tell osd.*` broadcasts\n"
        "# you do not want.\n"
        + "".join(f"{c}\n" for c in commands)
    )
    log.info(f"{len(commands)} Ceph command(s) recorded in {run_dir / 'commands.sh'}")

    try:
        rgw = list(kr8s.get("pods", namespace="rook-ceph", label_selector={"app": "rook-ceph-rgw"}))[0]
        logs = subprocess.run(
            ["kubectl", "logs", "-n", "rook-ceph", str(rgw.name), "-c", "rgw", "--tail", "4000"],
            capture_output=True, text=True, timeout=120,
        )
        (run_dir / "rgw.log").write_text(logs.stdout)
    except Exception as e:  # noqa: BLE001
        log.warning(f"Could not capture RGW log: {e}")

    log.info(
        "Phases: "
        + ", ".join(
            f"{name} {end - begin:.0f}s" for name, (begin, end) in phases.items()
        )
    )
    _print_run_summary(medians)
    log.info(f"[bold green]Experiment complete:[/] {run_dir}", extra={"markup": True})
    if meta["empty_signals"]:
        log.warning(f"Signals with NO data: {meta['empty_signals']}")
    return run_dir


# ==========================================
# CLI: fault injection
# ==========================================
# Two things every fault here shares, both consequences of using Ceph's own injection
# rather than a chaos controller: there is no `duration` field that expires on its own, so
# a fault lasts until `fault clear` (or the end of an `experiment run`); and the options are
# runtime overrides, so they also vanish if the daemon restarts.
_OSD_OPT = click.option(
    "--osd", default=None,
    help="Comma-separated OSD ids to target (e.g. '2,3'). Overrides --percent.",
)
_PERCENT_OPT = click.option(
    "--percent", type=int, default=20, show_default=True,
    help="Percentage of OSDs to affect when --osd is not given (lowest ids first).",
)
_PROBABILITY_OPT = click.option(
    "--probability", type=float, default=1.0, show_default=True,
    help="Fraction of operations affected (1.0 = all).",
)


def _parse_osd_ids(osd: str | None) -> list[int] | None:
    if not osd:
        return None
    try:
        return [int(part) for part in osd.split(",") if part.strip()]
    except ValueError as e:
        raise click.ClickException(f"--osd expects comma-separated integers, got {osd!r}") from e


def _require_toolbox() -> None:
    if not is_toolbox_deployed():
        raise click.ClickException(
            "The Rook toolbox is required to inject faults — run `minirook setup` (or "
            "`minirook toolbox`) first."
        )


def _annotate_fault(text: str) -> None:
    """Put a hand-injected fault on the Grafana timeline.

    `experiment` annotates its own arm/clear points, but the `fault` subcommands used to
    inject silently — so driving the rig by hand left the metric excursion unlabelled and
    indistinguishable from noise. Tagged `fault` so the dashboard's existing Faults layer
    picks it up, plus `manual` to tell it apart from a profile run.
    """
    _grafana_annotate(text, ["fault", "manual"])


def _report_injection(what: str, targets: list[int], observed: dict[int, dict[str, str]]) -> None:
    log.info(f"[bold red]Injected:[/] {what} on osd {targets}", extra={"markup": True})
    for osd_id, state in observed.items():
        log.info("  osd.%d: %s", osd_id, ", ".join(f"{k}={v}" for k, v in state.items()))
    log.info("No auto-expiry — clear with `minirook fault clear`.")
    _annotate_fault(f"fault armed: {what} on osd {targets}")


@cli.group("tracing", help="Distributed tracing: OTel Collector + Tempo, and the RGW span switch.")
def tracing_cmd() -> None:
    pass


@tracing_cmd.command("install", help="Deploy Tempo, the OTel Collector and the Grafana datasource.")
def tracing_install_cmd() -> None:
    kr8s.api()
    deploy_tracing()


@tracing_cmd.command(
    "enable",
    help="Turn on RGW spans. Moves RGW to hostNetwork (Ceph's jaeger exporter only talks to localhost).",
)
@click.option("--enable/--disable", "enable", default=True, show_default=True, help="Enable or revert.")
def tracing_enable_cmd(enable: bool) -> None:
    kr8s.api()
    if enable and not is_tracing_deployed():
        raise click.ClickException("Tracing stack is not deployed — run `minirook tracing install` first.")
    enable_rgw_tracing(enable)


@tracing_cmd.command("status", help="Show whether the stack is up and whether RGW is emitting spans.")
def tracing_status_cmd() -> None:
    kr8s.api()
    log.info(f"Tempo + collector deployed: {is_tracing_deployed()}")
    log.info(f"RGW on hostNetwork: {_rgw_host_network()}")
    log.info(f"gateway.rgwConfig: {_gateway_spec().get('rgwConfig', {})}")
    if is_toolbox_deployed():
        log.info(f"jaeger_tracing_enable readable on this build: {rgw_tracing_supported()}")


@cli.group("fault", help="Inject faults with Ceph's built-in injection options.")
def fault_cmd() -> None:
    pass


@fault_cmd.command(
    "partial-osd",
    help="Delay message dispatch on a subset of OSDs — partial RADOS degradation (headline profile).",
)
@_PERCENT_OPT
@_OSD_OPT
@click.option("--delay", default="300ms", show_default=True, help="Maximum injected delay.")
@_PROBABILITY_OPT
def fault_partial_osd_cmd(percent: int, osd: str | None, delay: str, probability: float) -> None:
    """Ceph delays each affected message by a random interval in [0, --delay]. With size-1
    pools the blast radius is exactly the PGs on the targeted OSDs — `ceph pg ls-by-osd N`
    lists them."""
    kr8s.api()
    _require_toolbox()
    require_delay_path_armed()
    targets = _resolve_osds(_parse_osd_ids(osd), percent)
    observed = osd_inject(targets, {
        "ms_inject_delay_max": str(_duration_seconds(delay)),
        "ms_inject_delay_probability": str(probability),
    })
    _report_injection(f"messenger delay <= {delay} (p={probability})", targets, observed)


@fault_cmd.command("aggregate", help="Delay ALL OSDs — cluster-wide slowdown, for contrast with partial.")
@click.option("--delay", default="200ms", show_default=True, help="Maximum injected delay.")
@_PROBABILITY_OPT
def fault_aggregate_cmd(delay: str, probability: float) -> None:
    kr8s.api()
    _require_toolbox()
    require_delay_path_armed()
    targets = _all_osd_ids()
    observed = osd_inject(targets, {
        "ms_inject_delay_max": str(_duration_seconds(delay)),
        "ms_inject_delay_probability": str(probability),
    })
    _report_injection(f"messenger delay <= {delay} (p={probability})", targets, observed)


@fault_cmd.command(
    "dispatch-delay",
    help="Delay OSD op dispatch — slowness inside the OSD's op path rather than its messenger.",
)
@_PERCENT_OPT
@_OSD_OPT
@click.option("--delay", default="300ms", show_default=True, help="Fixed delay per affected op.")
@click.option("--probability", type=float, default=0.2, show_default=True,
              help="Fraction of ops delayed. Unlike the messenger delay this one is a fixed stall, "
                   "so a probability below 1.0 is what makes it a tail-latency fault.")
def fault_dispatch_delay_cmd(percent: int, osd: str | None, delay: str, probability: float) -> None:
    """A second, independent slowness origin: useful for showing RGW behaves the same
    whether the delay comes from the messenger or from op dispatch (§4)."""
    kr8s.api()
    _require_toolbox()
    targets = _resolve_osds(_parse_osd_ids(osd), percent)
    observed = osd_inject(targets, {
        "osd_debug_inject_dispatch_delay_duration": str(_duration_seconds(delay)),
        "osd_debug_inject_dispatch_delay_probability": str(probability),
    })
    _report_injection(f"dispatch delay {delay} (p={probability})", targets, observed)


@fault_cmd.command("read-errors", help="Return EIO from BlueStore reads on the targeted OSDs — failing drive.")
@_PERCENT_OPT
@_OSD_OPT
def fault_read_errors_cmd(percent: int, osd: str | None) -> None:
    """The faithful failing-drive fault on this rig. (IOChaos cannot be used: it is a FUSE
    shim and BlueStore writes a raw block device. dm-delay is absent from the ISO kernel.)"""
    kr8s.api()
    _require_toolbox()
    targets = _resolve_osds(_parse_osd_ids(osd), percent)
    observed = osd_inject(targets, {"bluestore_debug_inject_read_err": "true"})
    _report_injection("BlueStore read errors", targets, observed)


@fault_cmd.command("socket-failures", help="Drop a socket every Nth operation — connection churn and reconnects.")
@_PERCENT_OPT
@_OSD_OPT
@click.option("--every", type=int, default=100, show_default=True, help="Fail one socket op in N.")
def fault_socket_failures_cmd(percent: int, osd: str | None, every: int) -> None:
    kr8s.api()
    _require_toolbox()
    targets = _resolve_osds(_parse_osd_ids(osd), percent)
    observed = osd_inject(targets, {"ms_inject_socket_failures": str(every)})
    _report_injection(f"socket failure every {every} ops", targets, observed)


@fault_cmd.command("blackhole", help="Silently discard objectstore writes on the targeted OSDs.")
@_OSD_OPT
@click.option("--percent", type=int, default=None, help="Percentage of OSDs to affect (default: require --osd).")
def fault_blackhole_cmd(osd: str | None, percent: int | None) -> None:
    """Writes are acknowledged and thrown away — the OSD looks healthy while losing data.
    Deliberately requires an explicit target: there is no scenario where blackholing every
    OSD by accident is useful."""
    kr8s.api()
    _require_toolbox()
    osd_ids = _parse_osd_ids(osd)
    if not osd_ids and percent is None:
        raise click.ClickException("Pass --osd (or an explicit --percent) — this fault destroys writes.")
    targets = _resolve_osds(osd_ids, percent)
    observed = osd_inject(targets, {"objectstore_blackhole": "true"})
    _report_injection("objectstore blackhole (writes discarded)", targets, observed)


@fault_cmd.command("osd-down", help="Take OSDs down: heartbeat failure, a sustained down, or out for real backfill.")
@click.option("--count", type=int, default=1, show_default=True, help="Number of OSDs to affect.")
@_OSD_OPT
@click.option(
    "--mode",
    type=click.Choice(["heartbeat", "down", "out"]),
    default="heartbeat",
    show_default=True,
    help=(
        "'heartbeat': OSD stops answering heartbeats and its peers report it down (closest "
        "to a hung OSD). 'down': mark it down with noup set so it stays down. "
        "'out': mark it out, which triggers real data migration."
    ),
)
@click.option(
    "--heartbeats",
    type=int,
    default=100,
    show_default=True,
    help=(
        "[--mode heartbeat] how many heartbeats to drop. This is a countdown, not a switch: "
        "the OSD resets it to 0 once spent, so it must exceed osd_heartbeat_grace's worth of "
        "beats (~20s) or the OSD is never reported down."
    ),
)
def fault_osd_down_cmd(count: int, osd: str | None, mode: str, heartbeats: int) -> None:
    kr8s.api()
    _require_toolbox()
    targets = _parse_osd_ids(osd) or _all_osd_ids()[:count]
    if mode == "heartbeat":
        observed = osd_inject(targets, {"heartbeat_inject_failure": str(heartbeats)})
        _report_injection(f"heartbeat failure x{heartbeats}", targets, observed)
        log.info("Detection needs mon_osd_reporter_subtree_level=osd (set by `setup`) on a single-node rig.")
        return
    if mode == "down":
        # Without `noup` the OSD reasserts itself within seconds and the fault evaporates.
        ceph("ceph", "osd", "set", "noup", echo=True)
        for osd_id in targets:
            ceph("ceph", "osd", "down", str(osd_id), echo=True)
        log.info(f"[bold red]OSD {targets} marked down with noup set.[/]", extra={"markup": True})
        _annotate_fault(f"fault armed: osd {targets} marked down (noup)")
    else:
        for osd_id in targets:
            ceph("ceph", "osd", "out", str(osd_id), echo=True)
        log.info(f"[bold red]OSD {targets} marked out[/] — backfill is running.", extra={"markup": True})
        _annotate_fault(f"fault armed: osd {targets} marked out (backfill)")
    log.info("Undo with `minirook fault clear`.")


@fault_cmd.command(
    "rgw-mem-limit",
    help="Shrink RGW's memory limit so real load reaches it (memory-pressure experiment).",
)
@click.option("--limit", default="512Mi", show_default=True, help="New cgroup memory limit for the gateway.")
def fault_rgw_mem_limit_cmd(limit: str) -> None:
    """Tests the actual claim — that per-request buffers (~16 MiB x concurrency) exhaust
    RGW's budget — by lowering the ceiling until load hits it. Restored by `fault clear`."""
    kr8s.api()
    set_rgw_mem_limit(limit)
    _annotate_fault(f"fault armed: RGW memory limit {limit}")


@fault_cmd.command(
    "validate",
    help="Prove the injector actually injects: bench clean, then injected, and print both.",
)
@click.option("--delay", default="300ms", show_default=True, help="Latency to inject.")
@click.option("--seconds", type=int, default=10, show_default=True, help="rados bench duration per sample.")
def fault_validate_cmd(delay: str, seconds: int) -> None:
    """Self-checking canary. Injection can fail silently — an option that exists but is
    never read, or a peer type that matches no traffic — so this measures rather than
    trusts."""
    kr8s.api()
    _require_toolbox()
    pool = "my-store.rgw.buckets.data"

    def bench() -> str:
        out = ceph("rados", "-p", pool, "bench", str(seconds), "write", "-b", "65536",
                   "--no-cleanup", timeout=seconds + 120)
        return " | ".join(
            line.strip() for line in out.splitlines()
            if line.startswith(("Average IOPS", "Average Latency", "Max latency"))
        )

    # Clear first, always. A leftover injection from an aborted run silently poisons the
    # baseline — observed: a stale 300ms delay on osd.0 made baseline and injected samples
    # both read ~600 IOPS, which looks exactly like "the injector does nothing".
    clear_faults()
    log.info("Baseline (no fault)...")
    log.info(f"  {bench()}")

    require_delay_path_armed()
    target = _all_osd_ids()[:1]
    osd_inject(target, {
        "ms_inject_delay_max": str(_duration_seconds(delay)),
        "ms_inject_delay_probability": "1.0",
    })
    log.info(f"Injected {delay} messenger delay on osd {target}.")
    log.info("Under fault...")
    log.info(f"  {bench()}")

    clear_faults()
    log.info(
        f"[bold]Compare the two lines above.[/] A 1-of-6 OSD injection at {delay} moved "
        "6869 -> 591 IOPS (avg 2.3ms -> 26.7ms) on the reference rig. If nothing moved, the "
        "injection is a no-op — check that ms_inject_delay_type includes 'client'.",
        extra={"markup": True},
    )


@fault_cmd.command(
    "slow-index",
    help="Delay ONE OSD that is primary for the bucket index — the synchronous path that parks threads.",
)
@click.option("--bucket", default=None, help="Restrict to one bucket's index shards (marker substring).")
@click.option("--delay", default="400ms", show_default=True, help="Dispatch delay per affected op.")
@click.option("--probability", type=float, default=1.0, show_default=True, help="Fraction of ops delayed.")
@click.option("--all-primaries", is_flag=True,
              help="Delay every index-primary OSD instead of just the busiest one.")
def fault_slow_index_cmd(bucket: str | None, delay: str, probability: float, all_primaries: bool) -> None:
    """Tests the single-slow-OSD hypothesis (docs/scenario-single-slow-osd.md): thread
    exhaustion needs a *synchronous* librados path, and the bucket index is the one every
    write funnels through. Uses the dispatch-delay injector, which needs no pre-arming — unlike
    the messenger delay, which only affects connections opened after it was armed."""
    kr8s.api()
    _require_toolbox()
    mapping = bucket_index_osds(bucket)
    if not mapping:
        raise click.ClickException(
            "No bucket index shards found — create a bucket first (e.g. `minirook k6 prepare-buckets`)."
        )
    for osd_id, objects in sorted(mapping.items()):
        log.info(f"  osd.{osd_id} is primary for {len(objects)} index shard(s)")
    # Default to the OSD holding the most index shards: the single most effective victim, and
    # keeping it to one OSD is the point — the claim under test is that *one* slow OSD suffices.
    busiest = max(mapping, key=lambda osd: len(mapping[osd]))
    targets = sorted(mapping) if all_primaries else [busiest]
    observed = osd_inject(targets, {
        "osd_debug_inject_dispatch_delay_duration": str(_duration_seconds(delay)),
        "osd_debug_inject_dispatch_delay_probability": str(probability),
    })
    _report_injection(f"index dispatch delay {delay} (p={probability})", targets, observed)
    log.info(
        "Blast-radius check: read from a bucket whose *data* is elsewhere — if it stalls too, "
        "worker threads are parked on this OSD's index ops."
    )


@fault_cmd.command(
    "rgw-threads",
    help="Set rgw_thread_pool_size and restart RGW (start-up only), so exhaustion is reachable.",
)
@click.option("--size", type=int, default=64, show_default=True, help="Frontend thread pool size.")
def fault_rgw_threads_cmd(size: int) -> None:
    """`rgw_thread_pool_size` is read once at frontend start-up, so this restarts the gateway.
    Shrinking it is how thread exhaustion becomes reachable at a load this rig can generate —
    the mechanism is unchanged, just cheaper to hit.

    `rgw_beast_enable_async` is deliberately left alone: it is a Ceph developer setting, and
    turning it off would change how RGW is built rather than how hard it is pushed. The run's
    config snapshot records its value so the default is on the record."""
    kr8s.api()
    settings = {"rgw_thread_pool_size": str(size)}
    rgw_config = _gateway_spec().get("rgwConfig", {}) | settings
    _object_store().patch({"spec": {"gateway": {"rgwConfig": rgw_config}}})
    log.info(f"[bold]Set {settings}[/] in the mon config database.", extra={"markup": True})
    # Rook writes rgwConfig to the mon config DB without touching the pod spec, so it does NOT
    # restart the gateway — and rgw_thread_pool_size is read once at frontend start-up.
    # Verified: patching alone left the running daemon on 512 while `ceph config dump` showed 64.
    restart_rgw()
    _annotate_fault(f"fault armed: {settings}")
    log.info("Restore with `minirook fault rgw-threads --size 512`.")


@fault_cmd.command("status", help="Show everything currently perturbing the cluster.")
def fault_status_cmd() -> None:
    kr8s.api()
    status = fault_status()
    injected = status.get("injected_osds", {})
    if injected:
        table = Table(title="Injected OSDs")
        table.add_column("osd")
        table.add_column("options")
        for osd_id, state in injected.items():
            table.add_row(str(osd_id), ", ".join(f"{k}={v}" for k, v in state.items()))
        console.print(table)
    else:
        log.info("No OSD injection active.")
    for key in ("osds_out", "osds_down", "osdmap_flags", "health"):
        if status.get(key):
            log.info(f"{key}: {status[key]}")
    for pod in status.get("rgw", {}).get("pods", []):
        # Rook's own readiness probe is the real k8s-level hang signal: a wedged gateway fails
        # it, drops out of the Service endpoints and shows up here as ready=False.
        if not all(pod.get("ready", {}).values()):
            log.warning(f"RGW {pod['name']} is NOT ready: {pod['ready']} (restarts {pod['restarts']})")
    if status.get("rgw_mem_limit") not in (None, RGW_MEM_LIMIT):
        log.warning(f"RGW memory limit is {status['rgw_mem_limit']} (default {RGW_MEM_LIMIT}).")
    if status.get("rgw_host_network"):
        log.info("RGW is on hostNetwork (tracing enabled).")


@fault_cmd.command("clear", help="Reset every injection option, mark OSDs back in, restore RGW limits.")
def fault_clear_cmd() -> None:
    kr8s.api()
    _require_toolbox()
    summary = clear_faults()
    log.info(f"[bold green]Cleared:[/] {summary}", extra={"markup": True})
    # Annotated here rather than inside clear_faults(): `experiment` calls that directly and
    # posts its own arm/clear pair, and two annotations on the same instant read as two events.
    _annotate_fault("fault cleared (manual)")


@cli.group("experiment", help="Run overload experiments and capture every candidate signal.")
def experiment_cmd() -> None:
    pass


@experiment_cmd.command("list", help="List available fault profiles.")
def experiment_list_cmd() -> None:
    for name in sorted(EXPERIMENT_PROFILES):
        console.print(f"  {name}")


@experiment_cmd.command("run", help="Run one experiment: baseline -> fault -> recover, with signal capture.")
@click.argument("profile", type=click.Choice(sorted(EXPERIMENT_PROFILES)))
@click.option("--workload", default="mixed", show_default=True, help="k6 target to drive load with.")
@click.option("--vus", type=int, default=40, show_default=True, help="Virtual users.")
@click.option("--duration", default="5m", show_default=True, help="Total load duration.")
@click.option("--baseline", type=int, default=90, show_default=True,
              help="Seconds of healthy load before the fault. Must exceed the workload's setup+preseed, "
                   "or the fault lands during setup and the run dies having generated no load.")
@click.option("--fault-duration", type=int, default=120, show_default=True, help="Seconds to hold the fault.")
@click.option("--delay", default="300ms", show_default=True, help="[latency profiles] injected delay.")
@click.option("--percent", type=int, default=20, show_default=True, help="[partial profiles] percentage of OSDs.")
@click.option("--probability", type=float, default=1.0, show_default=True, help="Fraction of ops affected.")
@click.option("--object-size", type=int, default=None, help="Workload object size in bytes (benign-slowness arm).")
@click.option(
    "--weights",
    default=None,
    help=(
        "Workload op mix, e.g. 'put=100'. Write-heavy load concentrates synchronous bucket-index "
        "ops, which is what the slow-index profile needs."
    ),
)
@click.option("--step", default="10s", show_default=True, help="Prometheus sampling step for signals.csv.")
def experiment_run_cmd(
    profile: str, workload: str, vus: int, duration: str, baseline: int, fault_duration: int,
    delay: str, percent: int, probability: float, object_size: int | None, weights: str | None, step: str,
) -> None:
    kr8s.api()
    extra: dict[str, Any] = {"delay": delay, "percent": percent, "probability": probability}
    if object_size is not None:
        extra["object_size"] = object_size
    if weights is not None:
        extra["weights"] = weights
    run_experiment(
        profile, workload=workload, vus=vus, duration=duration, baseline=baseline,
        fault_duration=fault_duration, step=step, **extra,
    )


if __name__ == "__main__":
    cli()
