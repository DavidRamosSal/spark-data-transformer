#!/bin/bash

CURRENT_DIR=$(pwd)
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" &> /dev/null && pwd)
ENV_FILE=${SCRIPT_DIR}/.env

LOG_FILE_CURRENT=$(pwd)/data-transformer-output.log
LOG_FILE_HISTORY=$(pwd)/data-transformer-history.log
CONSTANTS_FILE=${SCRIPT_DIR}/src/main/scala/data/info/Constants.scala
BUILD_SBT_FILE=${SCRIPT_DIR}/build.sbt
LOG_IDENTIFIER=$(cat ${CONSTANTS_FILE} | grep "logPrefix" | cut --delimiter '"' --fields 2)

# Use build.sbt to extract required information
MAIN_CLASS=$(cat ${BUILD_SBT_FILE} | grep "MainClass" --max-count=1 | cut --delimiter '"' --fields 2)
SCALA_VERSION=$(cat ${BUILD_SBT_FILE} | grep "scalaVersion" --max-count=1 | grep ":=" | cut --delimiter '"' --fields 2 | cut --delimiter '.' --fields 1,2)
APP_NAME=$(cat ${BUILD_SBT_FILE} | grep "name" --max-count=1 | grep ":=" | cut --delimiter '"' --fields 2)
APP_VERSION=$(cat ${BUILD_SBT_FILE} | grep "version" --max-count=1 | grep ":=" | cut --delimiter '"' --fields 2)
COMPILE_TARGET=${SCRIPT_DIR}/target/scala-${SCALA_VERSION}/${APP_NAME}-${APP_VERSION}.jar

cd ${SCRIPT_DIR}

# Compile when the JAR is missing or any build input is newer than it.
NEEDS_COMPILE=false
if [ ! -f "${COMPILE_TARGET}" ]
then
    NEEDS_COMPILE=true
elif [ "${BUILD_SBT_FILE}" -nt "${COMPILE_TARGET}" ]
then
    NEEDS_COMPILE=true
elif find "${SCRIPT_DIR}/src" "${SCRIPT_DIR}/project" -type f -newer "${COMPILE_TARGET}" -print -quit | grep -q .
then
    NEEDS_COMPILE=true
fi

if [ "${NEEDS_COMPILE}" = true ]
then
    bash compile_app.sh
    RETURN_CODE=$?
    if [ ${RETURN_CODE} -ne 0 ]
    then
        echo "Compilation failed with return code ${RETURN_CODE}. Exiting."
        exit ${RETURN_CODE}
    fi
fi

if [ ! -f ${ENV_FILE} ]
then
    echo "Environment file not found at ${ENV_FILE}. Exiting."
    exit 1
fi

# export environment variables from .env file
set -a
source .env
set +a

# Required by Arrow when running on Java 17+ (used by Spark Connect client).
JAVA_OPENS="--add-opens=java.base/java.nio=ALL-UNNAMED"
JAVA_RUN_OPTS="${JAVA_OPENS} ${JAVA_RUN_OPTS}"

java ${JAVA_RUN_OPTS} -jar ${COMPILE_TARGET} "$@" > ${LOG_FILE_CURRENT} 2>&1
RETURN_CODE=$?

# Append current log to history and print relevant lines to console
cat ${LOG_FILE_CURRENT} >> ${LOG_FILE_HISTORY}
grep "${LOG_IDENTIFIER}" "${LOG_FILE_CURRENT}" | while IFS= read -r line
do
    echo "${line#${LOG_IDENTIFIER}}"
done

cd ${CURRENT_DIR}
exit ${RETURN_CODE}
