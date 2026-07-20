#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)
ENV_FILE="${SCRIPT_DIR}/.env"
JAR_FILE="${SCRIPT_DIR}/target/scala-2.13/spark-data-transformer-0.3.1.jar"
DEVICES_PATH=${1:-"${SCRIPT_DIR}/devices.json"}
DESCRIPTION_PATH=${2:-"${SCRIPT_DIR}/device_metadata_description.txt"}

if [[ ! -f "${ENV_FILE}" ]]; then
    echo "Environment file not found at ${ENV_FILE}." >&2
    exit 1
fi

if [[ ! -f "${JAR_FILE}" ]] || find "${SCRIPT_DIR}/src" "${SCRIPT_DIR}/project" "${SCRIPT_DIR}/build.sbt" -newer "${JAR_FILE}" -print -quit | grep -q .; then
    bash "${SCRIPT_DIR}/compile_app.sh"
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

JAVA_OPENS="--add-opens=java.base/java.nio=ALL-UNNAMED"
java ${JAVA_OPENS} ${JAVA_RUN_OPTS:-} -cp "${JAR_FILE}" \
    data.app.DeviceMetadataUploader "${DEVICES_PATH}" "${DESCRIPTION_PATH}"
