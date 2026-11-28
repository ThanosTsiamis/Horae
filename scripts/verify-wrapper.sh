#!/usr/bin/env bash
# Verify the Gradle wrapper before running any build.
# Official checksums: https://gradle.org/release-checksums/
set -euo pipefail
cd "$(dirname "$0")/.."

EXPECTED_JAR="2db75c40782f5e8ba1fc278a5574bab070adccb2d21ca5a6e5ed840888448046"
ACTUAL_JAR="$(sha256sum gradle/wrapper/gradle-wrapper.jar | awk '{print $1}')"
if [ "$ACTUAL_JAR" != "$EXPECTED_JAR" ]; then
  echo "FAIL: gradle-wrapper.jar sha256=$ACTUAL_JAR expected=$EXPECTED_JAR" >&2
  exit 1
fi

EXPECTED_DIST="$(grep '^distributionSha256Sum=' gradle/wrapper/gradle-wrapper.properties | cut -d= -f2)"
if [ "$EXPECTED_DIST" != "8d97a97984f6cbd2b85fe4c60a743440a347544bf18818048e611f5288d46c94" ]; then
  echo "FAIL: distributionSha256Sum in wrapper properties does not match Gradle 8.12.1" >&2
  exit 1
fi

echo "OK: Gradle wrapper JAR and distribution checksum are pinned to official Gradle 8.12.1 values."
