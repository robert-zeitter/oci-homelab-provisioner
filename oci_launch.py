"""One launch request per invocation. Public state contains no OCI identifiers."""
import hashlib
import hmac
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

import oci

REGION = "eu-frankfurt-1"
ADS = [f"IycB:EU-FRANKFURT-1-AD-{i}" for i in range(1, 4)]
NAME = "homelab-serv"
SHAPE = "VM.Standard.A1.Flex"
STATE = Path("homelab-state.json")
MODELS = oci.core.models


def save(state):
    STATE.write_text(json.dumps(state, sort_keys=True) + "\n")
    for args in [
        ["add", "--", str(STATE)],
        ["-c", "user.name=homelab-workflow", "-c", "user.email=workflow@users.noreply.github.com",
         "commit", "-m", "Update OCI launch state", "--", str(STATE)],
        ["push", "origin", "HEAD:refs/heads/" + os.environ["GITHUB_REF_NAME"]],
    ]:
        subprocess.run(["git", *args], check=True, stdout=subprocess.DEVNULL)


def stop(state, phase, message):
    if state["phase"] != phase:
        state["phase"] = phase
        save(state)
    print(message, flush=True)
    subprocess.run(["gh", "workflow", "disable", "oci-launch.yml"], check=True)
    if phase == "paused":
        raise SystemExit(1)


def attempt():
    state = json.loads(STATE.read_text())
    phase = state["phase"]
    if phase in ("done", "paused"):
        return stop(state, phase, "Suche beendet oder pausiert.")
    if phase not in ("new", "ready", "pending"):
        raise SystemExit("Unbekannter Zustand. Bitte prüfen.")
    if phase == "new" and os.environ["GITHUB_EVENT_NAME"] != "workflow_dispatch":
        print("Wartet auf den ersten manuellen Start.")
        return
    now = int(time.time())
    if now < state.get("after", 0):
        print("Backoff aktiv.")
        return

    def secret(name):
        value = os.environ["OCI_" + name].strip()
        if not value:
            raise ValueError("Secret fehlt")
        return value

    root = secret("TENANCY_OCID")
    key = secret("API_PRIVATE_KEY")
    config = dict(region=REGION, tenancy=root, user=secret("USER_OCID"),
                  fingerprint=secret("FINGERPRINT"), key_content=key)
    clients = dict(retry_strategy=oci.retry.NoneRetryStrategy(), timeout=(10, 40))
    compute = oci.core.ComputeClient(config, **clients)
    storage = oci.core.BlockstorageClient(config, **clients)

    def listed(method, **kwargs):
        return oci.pagination.list_call_get_all_results(
            method, compartment_id=root, retry_strategy=clients["retry_strategy"], **kwargs
        ).data

    instances = listed(compute.list_instances)
    for vm in instances:
        if vm.lifecycle_state == "TERMINATED":
            continue
        if vm.display_name == NAME or vm.shape == SHAPE:
            ours = (vm.display_name == NAME and vm.shape == SHAPE and
                    (vm.freeform_tags or {}).get("homelab-job") == "github-a1-v1")
            return stop(state, "done" if ours else "paused",
                        "Projekt-VM gefunden." if ours else "Bestehende VM prüfen.")

    volumes = listed(storage.list_volumes)
    for ad in ADS:
        volumes.extend(listed(storage.list_boot_volumes, availability_domain=ad))
    used = sum(v.size_in_gbs for v in volumes if v.lifecycle_state != "TERMINATED")
    if used + 80 > 200:
        return stop(state, "paused", "Speicherbudget würde überschritten.")

    ssh = secret("SSH_PUBLIC_KEY")
    if not ssh.startswith("ssh-ed25519 ") or "\n" in ssh:
        raise ValueError("SSH-Schlüssel prüfen")
    ad_index = state["ad"]
    details = MODELS.LaunchInstanceDetails(
        compartment_id=root, availability_domain=ADS[ad_index], display_name=NAME,
        shape=SHAPE, shape_config=MODELS.LaunchInstanceShapeConfigDetails(
            ocpus=2, memory_in_gbs=12),
        source_details=MODELS.InstanceSourceViaImageDetails(
            image_id=secret("IMAGE_ID"), boot_volume_size_in_gbs=80,
            boot_volume_vpus_per_gb=10),
        create_vnic_details=MODELS.CreateVnicDetails(
            subnet_id=secret("SUBNET_ID"), assign_public_ip=True, assign_ipv6_ip=False),
        metadata={"ssh_authorized_keys": ssh},
        instance_options=MODELS.InstanceOptions(are_legacy_imds_endpoints_disabled=True),
        is_pv_encryption_in_transit_enabled=True,
        availability_config=MODELS.LaunchInstanceAvailabilityConfigDetails(
            recovery_action="RESTORE_INSTANCE"),
        freeform_tags={"homelab-job": "github-a1-v1"},
    )
    payload = json.dumps(oci.util.to_dict(details), sort_keys=True).encode()
    digest = hmac.new(key.encode(), payload, hashlib.sha256).hexdigest()
    if phase == "pending":
        if digest != state["digest"] or now - state["since"] >= 23 * 3600:
            return stop(state, "paused", "Offener Versuch abgelaufen oder Konfiguration geändert.")
    else:
        state = dict(phase="pending", ad=ad_index, since=now, digest=digest,
                     nonce=uuid.uuid4().hex)
        save(state)  # Git push must succeed before Oracle receives any request.
    token = hmac.new(key.encode(), state["nonce"].encode(), hashlib.sha256).hexdigest()
    try:
        compute.launch_instance(details, opc_retry_token=token,
                                retry_strategy=clients["retry_strategy"])
    except oci.exceptions.ServiceError as err:
        if err.status == 500 and err.code == "InternalError" and (
                err.message or "").lower().strip().rstrip(".") == "out of host capacity":
            save(dict(phase="ready", ad=(ad_index + 1) % len(ADS)))
            print("Keine Hostkapazität. Nächster Lauf versucht die nächste AD.")
            return
        if err.status == 429:
            delay = min(86400, 3600 * 2 ** min(state.get("throttles", 0), 5))
            header = (err.headers or {}).get("retry-after", "")
            if str(header).isdigit():
                delay = max(delay, int(header))
            state.update(after=now + delay, throttles=state.get("throttles", 0) + 1)
            save(state)
            print("Rate-Limit. Versuch und Wartefrist gespeichert.")
            return
        if err.status in (408, 409) or err.status >= 500:
            raise  # Keep the original payload, AD and token on ambiguous responses.
        return stop(state, "paused", f"Start abgelehnt: HTTP {err.status} ({err.code}).")
    stop(state, "done", "Oracle hat den Start angenommen. Suche beendet.")


if __name__ == "__main__":
    try:
        attempt()
    except oci.exceptions.ServiceError as err:
        sys.exit(f"OCI: HTTP {err.status} ({err.code}). Zustand bleibt gespeichert.")
    except Exception as err:
        sys.exit(f"Abbruch: {type(err).__name__}. Zustand vor erneutem Start prüfen.")
