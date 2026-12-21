#!/usr/bin/env bash
#
# Copyright (c) 2014-2019 Appsicle
# Copyright (c) 2019-2026 QuestDB
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

set -euo pipefail

usage() {
    echo "usage: $0 <preflight|publish> <release-version> [us-east-1-ami-id]" >&2
    exit 2
}

[[ "$#" -ge 2 && "$#" -le 3 ]] || usage

command="$1"
release_version="$2"

if [[ ! "${release_version}" =~ ^[0-9]+\.[0-9]+\.[0-9]+(\.[0-9]+)*$ ]]; then
    echo "invalid release version: ${release_version}" >&2
    exit 1
fi

product_id="${MARKETPLACE_PRODUCT_ID:-4f5319bd-6c55-47f6-86d8-c1786f470cc6}"
if [[ ! "${product_id}" =~ ^[0-9a-zA-Z-]+$ ]]; then
    echo "invalid MARKETPLACE_PRODUCT_ID: ${product_id}" >&2
    exit 1
fi

ami_name="questdb-${release_version}-al2023-x86_64-ebs"
marketplace_region="us-east-1"

tmp_dir="$(mktemp -d)"
cleanup() {
    rm -rf "${tmp_dir}"
}
trap cleanup EXIT

resolve_access_role_arn() {
    local role_arn="${MARKETPLACE_ACCESS_ROLE_ARN:-}"
    if [[ -z "${role_arn}" ]]; then
        local account_id
        account_id="$(aws sts get-caller-identity --region "${marketplace_region}" --query 'Account' --output text)"
        if [[ ! "${account_id}" =~ ^[0-9]{12}$ ]]; then
            echo "sts get-caller-identity returned unexpected account ID: ${account_id:-empty}" >&2
            exit 1
        fi
        role_arn="arn:aws:iam::${account_id}:role/aws-marketplace-ami-ingestion"
    fi
    if [[ ! "${role_arn}" =~ ^arn:aws:iam::[0-9]{12}:role/.+$ ]]; then
        echo "invalid MARKETPLACE_ACCESS_ROLE_ARN: ${role_arn}" >&2
        exit 1
    fi
    printf '%s\n' "${role_arn}"
}

resolve_release_ami() {
    local images_file="${tmp_dir}/ec2-images.json"
    aws ec2 describe-images \
        --region "${marketplace_region}" \
        --owners self \
        --filters "Name=name,Values=${ami_name}" "Name=state,Values=available" \
        --output json > "${images_file}"

    python3 - "${images_file}" "${ami_name}" "${marketplace_region}" <<'PY'
import json
import re
import sys

images_file, expected_name, region = sys.argv[1:4]
with open(images_file, encoding="utf-8") as fh:
    data = json.load(fh)

images = data.get("Images")
if not isinstance(images, list) or len(images) != 1:
    found = [
        img.get("ImageId") if isinstance(img, dict) else img
        for img in images
    ] if isinstance(images, list) else images
    raise SystemExit(
        f"expected exactly 1 available AMI named {expected_name} in {region}, found: {found or 'none'}"
    )

img = images[0]
if not isinstance(img, dict):
    raise SystemExit("malformed EC2 describe-images response")

ami_id = str(img.get("ImageId") or "")
if not re.fullmatch(r"ami-(?:[0-9a-f]{8}|[0-9a-f]{17})", ami_id):
    raise SystemExit(f"invalid AMI ID returned by EC2: {ami_id!r}")
if img.get("Name") != expected_name:
    raise SystemExit(f"EC2 AMI name mismatch: expected {expected_name!r}, got {img.get('Name')!r}")
if img.get("State") != "available":
    raise SystemExit(f"EC2 AMI {ami_id} is not available (state={img.get('State')!r})")
if img.get("Architecture") != "x86_64":
    raise SystemExit(f"EC2 AMI {ami_id} has unexpected architecture {img.get('Architecture')!r} (expected x86_64)")

print(ami_id)
PY
}

fetch_product_entity() {
    local out_file="$1"
    aws marketplace-catalog describe-entity \
        --region "${marketplace_region}" \
        --catalog AWSMarketplace \
        --entity-id "${product_id}" \
        --output json > "${out_file}"
}

check_no_inflight_changesets() {
    local inflight_file="${tmp_dir}/inflight.json"
    local filter_json
    filter_json="$(python3 - "${product_id}" <<'PY'
import json
import sys

print(json.dumps([
    {"Name": "EntityId", "ValueList": [sys.argv[1]]},
    {"Name": "Status", "ValueList": ["PREPARING", "APPLYING"]},
]))
PY
)"
    aws marketplace-catalog list-change-sets \
        --region "${marketplace_region}" \
        --catalog AWSMarketplace \
        --filter-list "${filter_json}" \
        --output json > "${inflight_file}"

    python3 - "${inflight_file}" "${product_id}" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as fh:
    data = json.load(fh)

active = data.get("ChangeSetSummaryList") or []
if active:
    summary = ", ".join(
        f"{item.get('ChangeSetId')} ({item.get('Status')}: {item.get('ChangeSetName')})"
        for item in active
    )
    raise SystemExit(f"in-flight Marketplace change set already active for {sys.argv[2]}: {summary}")
PY
}

build_or_validate_payload() {
    local entity_file="$1"
    local ami_id="$2"
    local access_role_arn="$3"
    local out_file="$4"

    python3 - "${entity_file}" "${product_id}" "${release_version}" "${ami_id}" "${access_role_arn}" "${out_file}" <<'PY'
from datetime import datetime
import json
import sys

entity_file, product_id, release_version, ami_id, access_role_arn, out_file = sys.argv[1:7]

def parse_iso_utc(raw: object) -> datetime:
    if not isinstance(raw, str) or not raw.strip():
        raise SystemExit(f"Template Marketplace version is missing CreationDate: {raw!r}")
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise SystemExit(f"Template Marketplace version has invalid CreationDate {raw!r}: {exc}")
    if dt.tzinfo is None:
        raise SystemExit(f"Template Marketplace version has naive CreationDate without timezone: {raw!r}")
    return dt

def is_valid_port(val: object) -> bool:
    return type(val) is int and 1 <= val <= 65535

def is_valid_icmp_value(val: object) -> bool:
    return type(val) is int and -1 <= val <= 255

with open(entity_file, encoding="utf-8") as fh:
    entity = json.load(fh)

details_raw = entity.get("Details")
if isinstance(details_raw, str):
    try:
        details = json.loads(details_raw)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"Marketplace product entity has invalid Details JSON: {exc}")
    if not isinstance(details, dict):
        raise SystemExit("Marketplace product entity Details JSON did not decode to an object")
elif isinstance(details_raw, dict):
    details = details_raw
elif isinstance(entity.get("DetailsDocument"), dict):
    details = entity["DetailsDocument"]
else:
    raise SystemExit("Marketplace product entity is missing Details")

versions = details.get("Versions")
if not isinstance(versions, list) or not versions:
    raise SystemExit("Marketplace product entity has no existing Versions to use as template")

for version in versions:
    if not isinstance(version, dict):
        continue
    if str(version.get("VersionTitle", "")).strip() == release_version:
        raise SystemExit(f"Marketplace version already exists on {product_id}: {release_version}")
    for src in (version.get("Sources") or []):
        if isinstance(src, dict) and str(src.get("Image", "")).strip() == ami_id:
            raise SystemExit(
                f"AMI {ami_id} is already referenced by version {version.get('VersionTitle')} on {product_id}"
            )

candidates = []
for version in versions:
    if not isinstance(version, dict):
        continue
    sources_by_id = {
        src.get("Id"): src
        for src in (version.get("Sources") or [])
        if isinstance(src, dict)
        and src.get("Id")
        and src.get("Type") == "AmazonMachineImage"
        and (src.get("Architecture") in (None, "x86_64"))
    }
    for opt in (version.get("DeliveryOptions") or []):
        if not isinstance(opt, dict):
            continue
        if opt.get("Type") != "AmazonMachineImage" or opt.get("Visibility") != "Public":
            continue
        src = sources_by_id.get(opt.get("SourceId"))
        if src is None:
            continue
        created_at = parse_iso_utc(version.get("CreationDate"))
        candidates.append((created_at, version, src, opt))

if not candidates:
    raise SystemExit(f"No Public x86_64 AmazonMachineImage delivery option found on {product_id} to use as template")

max_created = max(item[0] for item in candidates)
top_candidates = [item for item in candidates if item[0] == max_created]
if len(top_candidates) != 1:
    titles = [str(item[1].get("VersionTitle")) for item in top_candidates]
    raise SystemExit(
        f"Ambiguous template selection on {product_id}: {len(top_candidates)} Public delivery options share CreationDate {max_created.isoformat()} ({titles})"
    )

_, template_version, template_source, template_opt = top_candidates[0]

instructions = template_opt.get("Instructions")
if not isinstance(instructions, dict) or not isinstance(instructions.get("Usage"), str) or not instructions["Usage"].strip():
    raise SystemExit("Template Marketplace delivery option is missing Instructions.Usage")
usage_instructions = instructions["Usage"].strip()

recommendations = template_opt.get("Recommendations")
if not isinstance(recommendations, dict):
    raise SystemExit("Template Marketplace delivery option is missing Recommendations")
recommended_instance = str(recommendations.get("InstanceType") or "").strip()
raw_security_groups = recommendations.get("SecurityGroups")

os_info = template_source.get("OperatingSystem")
if not isinstance(os_info, dict):
    raise SystemExit("Template Marketplace source is missing OperatingSystem metadata")
os_name = str(os_info.get("Name") or "").strip()
os_version = str(os_info.get("Version") or "").strip()
username = str(os_info.get("Username") or "").strip()
scanning_port = os_info.get("ScanningPort")

if not recommended_instance:
    raise SystemExit("Template Marketplace delivery option is missing Recommendations.InstanceType")
if not isinstance(raw_security_groups, list) or not raw_security_groups:
    raise SystemExit("Template Marketplace delivery option is missing Recommendations.SecurityGroups")
if not os_name or not os_version or not username or not is_valid_port(scanning_port):
    raise SystemExit("Template Marketplace source is missing valid OperatingSystem metadata")

security_groups = []
for sg in raw_security_groups:
    if not isinstance(sg, dict):
        raise SystemExit("Malformed SecurityGroups entry in template delivery option")
    ip_protocol = str(sg.get("Protocol") or sg.get("IpProtocol") or "").strip().lower()
    ip_ranges = sg.get("CidrIps") if "CidrIps" in sg else sg.get("IpRanges")
    from_port = sg.get("FromPort")
    to_port = sg.get("ToPort")
    if ip_protocol not in {"tcp", "udp", "icmp"}:
        raise SystemExit(f"Invalid SecurityGroups protocol in template delivery option: {ip_protocol!r}")
    if not isinstance(ip_ranges, list) or not ip_ranges or not all(isinstance(c, str) and c.strip() for c in ip_ranges):
        raise SystemExit(f"Invalid SecurityGroups IpRanges in template delivery option: {ip_ranges!r}")
    if ip_protocol == "icmp":
        if not is_valid_icmp_value(from_port) or not is_valid_icmp_value(to_port):
            raise SystemExit(f"Invalid SecurityGroups ICMP type/code in template delivery option: {from_port!r}/{to_port!r}")
    elif not is_valid_port(from_port) or not is_valid_port(to_port) or from_port > to_port:
        raise SystemExit(f"Invalid SecurityGroups port range in template delivery option: {from_port!r}-{to_port!r}")
    security_groups.append({
        "IpProtocol": ip_protocol,
        "IpRanges": [c.strip() for c in ip_ranges],
        "FromPort": from_port,
        "ToPort": to_port,
    })

entity_identifier = str(entity.get("EntityIdentifier") or "").strip() or product_id

changeset = [
    {
        "ChangeType": "AddDeliveryOptions",
        "Entity": {
            "Type": "AmiProduct@1.0",
            "Identifier": entity_identifier,
        },
        "DetailsDocument": {
            "Version": {
                "VersionTitle": release_version,
                "ReleaseNotes": f"QuestDB {release_version}. Release notes: https://github.com/questdb/questdb/releases/tag/{release_version}",
            },
            "DeliveryOptions": [
                {
                    "Details": {
                        "AmiDeliveryOptionDetails": {
                            "UsageInstructions": usage_instructions,
                            "RecommendedInstanceType": recommended_instance,
                            "SecurityGroups": security_groups,
                            "AmiSource": {
                                "AmiId": ami_id,
                                "AccessRoleArn": access_role_arn,
                                "UserName": username,
                                "OperatingSystemName": os_name,
                                "OperatingSystemVersion": os_version,
                                "ScanningPort": scanning_port,
                            },
                        }
                    }
                }
            ],
        },
    }
]

if out_file:
    with open(out_file, "w", encoding="utf-8") as fh:
        json.dump(changeset, fh, indent=2)

print(
    f"Validated Marketplace template from version {template_version.get('VersionTitle')} "
    f"(EntityIdentifier={entity_identifier}, RecommendedInstanceType={recommended_instance}, SecurityGroups={len(security_groups)})",
    file=sys.stderr,
)
PY
}

case "${command}" in
    preflight)
        [[ "$#" -eq 2 ]] || usage
        ami_id="$(resolve_release_ami)"
        access_role_arn="$(resolve_access_role_arn)"
        check_no_inflight_changesets

        entity_file="${tmp_dir}/entity.json"
        fetch_product_entity "${entity_file}"
        build_or_validate_payload "${entity_file}" "${ami_id}" "${access_role_arn}" ""

        printf '%s\n' "${ami_id}"
        ;;
    publish)
        [[ "$#" -eq 3 ]] || usage
        supplied_ami_id="$3"
        if [[ ! "${supplied_ami_id}" =~ ^ami-([0-9a-f]{8}|[0-9a-f]{17})$ ]]; then
            echo "invalid us-east-1 AMI ID: ${supplied_ami_id}" >&2
            exit 1
        fi

        resolved_ami_id="$(resolve_release_ami)"
        if [[ "${supplied_ami_id}" != "${resolved_ami_id}" ]]; then
            echo "supplied AMI ID ${supplied_ami_id} does not match ${ami_name} in ${marketplace_region} (${resolved_ami_id})" >&2
            exit 1
        fi

        access_role_arn="$(resolve_access_role_arn)"
        check_no_inflight_changesets

        entity_file="${tmp_dir}/entity.json"
        payload_file="${tmp_dir}/changeset.json"
        response_file="${tmp_dir}/response.json"
        fetch_product_entity "${entity_file}"
        build_or_validate_payload "${entity_file}" "${resolved_ami_id}" "${access_role_arn}" "${payload_file}"

        if ! aws marketplace-catalog start-change-set \
            --region "${marketplace_region}" \
            --catalog AWSMarketplace \
            --change-set-name "QuestDB Open Source - Add version ${release_version}" \
            --change-set "file://${payload_file}" \
            --output json > "${response_file}"; then
            echo "start-change-set failed; inspect AWS Marketplace change sets for ${product_id} before retrying" >&2
            if [[ -f "${payload_file}" ]]; then
                echo "rejected change-set payload follows:" >&2
                cat "${payload_file}" >&2
                echo >&2
            fi
            exit 1
        fi

        if ! python3 - "${response_file}" "${release_version}" "${resolved_ami_id}" "${GITHUB_STEP_SUMMARY:-}" <<'PY'
import json
import sys

response_file, release_version, ami_id, summary_path = sys.argv[1:5]
with open(response_file, encoding="utf-8") as fh:
    resp = json.load(fh)

cs_id = str(resp.get("ChangeSetId") or "").strip()
cs_arn = str(resp.get("ChangeSetArn") or "").strip()
if not cs_id:
    raise SystemExit(f"start-change-set returned no ChangeSetId: {resp}")

portal_url = f"https://aws.amazon.com/marketplace/management/requests/{cs_id}"
print(f"Submitted AWS Marketplace change set for QuestDB {release_version} ({ami_id})")
print(f"ChangeSetId: {cs_id}")
if cs_arn:
    print(f"ChangeSetArn: {cs_arn}")
print(f"Portal: {portal_url}")

if summary_path:
    try:
        with open(summary_path, "a", encoding="utf-8") as sf:
            sf.write(f"### AWS Marketplace Submission ({release_version})\n\n")
            sf.write(f"- **us-east-1 AMI:** `{ami_id}`\n")
            sf.write(f"- **ChangeSetId:** `{cs_id}`\n")
            if cs_arn:
                sf.write(f"- **ChangeSetArn:** `{cs_arn}`\n")
            sf.write(f"- **Portal:** {portal_url}\n")
    except OSError as exc:
        print(f"warning: failed to append Marketplace submission summary to {summary_path}: {exc}", file=sys.stderr)
PY
        then
            echo "failed to parse start-change-set response; raw payload follows:" >&2
            cat "${response_file}" >&2
            exit 1
        fi
        ;;
    *) usage ;;
esac
