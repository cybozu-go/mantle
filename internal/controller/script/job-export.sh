#!/bin/bash

# This shell script is forked from:
#
#     https://github.com/rook/rook/blob/fb02f500be4e0b80478366e973abf4e6870693a9/images/ceph/toolbox.sh
#
# It is distributed under Apache-2.0 license:
#
#     Copyright 2016 The Rook Authors. All rights reserved.
#
#     Licensed under the Apache License, Version 2.0 (the "License");
#     you may not use this file except in compliance with the License.
#     You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#     Unless required by applicable law or agreed to in writing, software
#     distributed under the License is distributed on an "AS IS" BASIS,
#     WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#     See the License for the specific language governing permissions and
#     limitations under the License.

set -e
set -o pipefail

CEPH_CONFIG="${CEPH_CONFIG:-/etc/ceph/ceph.conf}"
MON_CONFIG="${MON_CONFIG:-/etc/rook/mon-endpoints}"
KEYRING_FILE="${KEYRING_FILE:-/etc/ceph/keyring}"
# create a ceph config file in its default location so ceph/rados tools can be used
# without specifying any arguments
write_endpoints() {
  endpoints=$(cat "${MON_CONFIG}")
  # filter out the mon names
  # external cluster can have numbers or hyphens in mon names, handling them in regex
  # shellcheck disable=SC2001
  mon_endpoints=$(echo "${endpoints}"| sed 's/[a-z0-9_-]\+=//g')
  DATE=$(date)
  echo "$DATE writing mon endpoints to ${CEPH_CONFIG}: ${endpoints}"
    cat <<EOF > "${CEPH_CONFIG}"
[global]
mon_host = ${mon_endpoints}
[client.admin]
keyring = ${KEYRING_FILE}
EOF
}
# read the secret from an env var (for backward compatibility), or from the secret file
ceph_secret=${ROOK_CEPH_SECRET}
if [[ "$ceph_secret" == "" ]]; then
  ceph_secret=$(cat /var/lib/rook-ceph-mon/secret.keyring)
fi
# create the keyring file
cat <<EOF > "${KEYRING_FILE}"
[${ROOK_CEPH_USERNAME}]
key = ${ceph_secret}
EOF
# write the initial config file
write_endpoints

# export diff
export_dir="${EXPORT_DIR:-/mantle}"
termination_log="${TERMINATION_LOG:-/dev/termination-log}"
export_file="${export_dir}/export-${PART_NUM}.bin"
if [ "${TRANSFER_COMPRESSION}" = "zstd" ]; then
  export_file="${export_file}.zst"
fi
# The controller reads the sizes of the exported part from the termination message.
sizes_file="${export_dir}/export-${PART_NUM}.sizes.json"
# The sizes are only for the metrics, so failing to write them must not fail the export.
write_termination_log() {
  echo "$1" > "${termination_log}" || echo "failed to write the termination log" >&2
}
if [ -e "${export_file}" ]; then
  # Older versions created export_file without sizes_file.
  if [ -e "${sizes_file}" ]; then
    write_termination_log "$(cat "${sizes_file}")"
  fi
  exit
fi
export_diff() {
  if [ -z "${FROM_SNAP_NAME}" ]; then
    rbd export-diff \
      -p ${POOL_NAME} \
      --read-offset $((${PART_NUM} * ${TRANSFER_PART_SIZE_IN_BYTES})) \
      --read-length ${TRANSFER_PART_SIZE_IN_BYTES} \
      --mid-snap-prefix ${EXPORT_TARGET_MANTLE_BACKUP_UID} \
      ${SRC_IMAGE_NAME}@${SRC_SNAP_NAME} \
      -
  else
    rbd export-diff \
      -p ${POOL_NAME} \
      --read-offset $((${PART_NUM} * ${TRANSFER_PART_SIZE_IN_BYTES})) \
      --read-length ${TRANSFER_PART_SIZE_IN_BYTES} \
      --from-snap ${FROM_SNAP_NAME} \
      --mid-snap-prefix ${EXPORT_TARGET_MANTLE_BACKUP_UID} \
      ${SRC_IMAGE_NAME}@${SRC_SNAP_NAME} \
      -
  fi
}
# The export-diff output is first saved to a temporary file and then renamed to the final file used for
# uploading. This makes it easy to detect whether the job was interrupted during export when the export
# job is restarted after an interruption.
tmp_export_file="${export_dir}/tmp.bin"
tmp_sizes_file="${export_dir}/tmp.sizes.json"
# sizes_file may remain if the previous run was interrupted just before export_file was put in place.
rm -f "${tmp_export_file}" "${tmp_sizes_file}" "${sizes_file}"
# The count is not written to a file so that a full filesystem does not fail the export.
uncompressed_size="$({
  if [ "${TRANSFER_COMPRESSION}" = "zstd" ]; then
    export_diff | tee /dev/fd/3 | zstd -q -c > "${tmp_export_file}"
  else
    # By default, tee reads the rest of the export-diff output even after it fails to write to the file.
    export_diff | tee --output-error=exit /dev/fd/3 > "${tmp_export_file}"
  fi
} 3>&1 | wc -c)"
# If stat were in the arguments of printf, set -e would not catch its failure.
size="$(stat -c %s "${tmp_export_file}")"
sizes="$(printf '{"uncompressedSize":%d,"size":%d}' "${uncompressed_size}" "${size}")"
# sizes_file must be in place before export_file: the early exit above checks only export_file.
{ echo "${sizes}" > "${tmp_sizes_file}" && mv "${tmp_sizes_file}" "${sizes_file}"; } ||
  echo "failed to save the sizes" >&2
mv "${tmp_export_file}" "${export_file}"
write_termination_log "${sizes}"
