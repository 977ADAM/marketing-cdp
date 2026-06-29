#!/usr/bin/env bash
set -euo pipefail

JAR_VERSION="0.6.5"
# Use the "shaded" classifier: in clickhouse-jdbc 0.6.x it is the complete standalone
# uber-jar. The "all" classifier is NOT self-contained (missing com.clickhouse.client
# classes), which breaks the Spark JDBC driver with NoClassDefFoundError at runtime.
JAR_NAME="clickhouse-jdbc-${JAR_VERSION}-shaded.jar"
JAR_URL="https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/${JAR_VERSION}/${JAR_NAME}"
DEST_DIR="$(dirname "$0")/../jars"

mkdir -p "${DEST_DIR}"
if [ -f "${DEST_DIR}/${JAR_NAME}" ]; then
    echo "Already present: ${DEST_DIR}/${JAR_NAME}"
    exit 0
fi
echo "Downloading ${JAR_URL}"
curl -fSL "${JAR_URL}" -o "${DEST_DIR}/${JAR_NAME}"
echo "Saved to ${DEST_DIR}/${JAR_NAME}"
