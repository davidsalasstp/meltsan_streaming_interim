#!/usr/bin/env bash
# Build MSK Connect custom-plugin ZIPs for the Meltsan CDC staging PoC.
# Produces (under OUT_DIR):
#   debezium-postgres.zip
#   jdbc-sink.zip
#   iceberg-sink.zip
#
# Compatible with Kafka Connect 3.7.x (connector kafkaconnect_version in live).
# Optional: --upload copies them to the PoC S3 bucket (mx-central-1).
#
# Usage:
#   ./scripts/build_msk_connect_plugins.sh
#   ./scripts/build_msk_connect_plugins.sh --out ~/meltsan-cdc-plugins
#   ./scripts/build_msk_connect_plugins.sh --upload
set -euo pipefail

DEBEZIUM_VERSION="${DEBEZIUM_VERSION:-2.7.4.Final}"
MSK_CONFIG_PROVIDERS_VERSION="${MSK_CONFIG_PROVIDERS_VERSION:-0.4.0}"
JDBC_VERSION="${JDBC_VERSION:-10.7.16}"
POSTGRES_JDBC_VERSION="${POSTGRES_JDBC_VERSION:-42.7.4}"
# Fat runtime from Databricks (Tabular) Iceberg Kafka Connect — includes AWS/Glue deps.
# connector.class = io.tabular.iceberg.connect.IcebergSinkConnector
ICEBERG_KC_VERSION="${ICEBERG_KC_VERSION:-0.6.19}"

BUCKET="${BUCKET:-s3://stp-staging-mx-central-1-s3-meltsan-cdc-poc}"
REGION="${AWS_DEFAULT_REGION:-mx-central-1}"

OUT_DIR="${OUT_DIR:-$HOME/meltsan-cdc-plugins}"
UPLOAD=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --out) OUT_DIR="$2"; shift 2 ;;
    --upload) UPLOAD=1; shift ;;
    -h|--help)
      sed -n '2,20p' "$0"
      exit 0
      ;;
    *)
      echo "Unknown arg: $1" >&2
      exit 1
      ;;
  esac
done

need() { command -v "$1" >/dev/null 2>&1 || { echo "Need $1 on PATH" >&2; exit 1; }; }
need curl
need unzip
need zip
need tar

WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/meltsan-mskc-plugins.XXXXXX")"
trap 'rm -rf "$WORKDIR"' EXIT

mkdir -p "$OUT_DIR"
echo "Work dir: $WORKDIR"
echo "Output:   $OUT_DIR"

download() {
  local url="$1" dest="$2"
  echo "GET $url"
  curl -fsSL --retry 3 --retry-delay 2 -o "$dest" "$url"
}

# --- shared: AWS MSK config providers (Secrets Manager) ---
CFG_ZIP="$WORKDIR/msk-config-providers-${MSK_CONFIG_PROVIDERS_VERSION}-with-dependencies.zip"
download \
  "https://github.com/aws-samples/msk-config-providers/releases/download/r${MSK_CONFIG_PROVIDERS_VERSION}/msk-config-providers-${MSK_CONFIG_PROVIDERS_VERSION}-with-dependencies.zip" \
  "$CFG_ZIP"
CFG_DIR="$WORKDIR/msk-config-providers"
mkdir -p "$CFG_DIR"
unzip -q "$CFG_ZIP" -d "$CFG_DIR"

pack_zip() {
  local src_dir="$1" out_zip="$2"
  # MSK Connect expects jar layout at the root of the zip (not a nested single folder only).
  # Always remove the destination first: `zip -q` updates an existing archive in place, so
  # deleted jars (e.g. iceberg-aws-bundle) would otherwise remain inside the zip.
  rm -f "$out_zip"
  (cd "$src_dir" && zip -qr "$out_zip" .)
  echo "Wrote $out_zip ($(du -h "$out_zip" | cut -f1))"
}

# --- 1) Debezium PostgreSQL + config providers ---
DBZ_TGZ="$WORKDIR/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz"
download \
  "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
  "$DBZ_TGZ"
DBZ_DIR="$WORKDIR/debezium-postgres"
mkdir -p "$DBZ_DIR"
tar -xzf "$DBZ_TGZ" -C "$DBZ_DIR"
# Flat-copy config provider jars next to Debezium jars
find "$CFG_DIR" -type f \( -name '*.jar' -o -name '*.properties' \) -exec cp -n {} "$DBZ_DIR"/ \; 2>/dev/null || true
# If tar extracted a single subfolder, prefer packing that folder's contents + cfg
if [[ "$(find "$DBZ_DIR" -maxdepth 1 -type d ! -path "$DBZ_DIR" | wc -l)" -eq 1 ]]; then
  SUB="$(find "$DBZ_DIR" -maxdepth 1 -type d ! -path "$DBZ_DIR" | head -1)"
  find "$CFG_DIR" -type f -name '*.jar' -exec cp -n {} "$SUB"/ \; 2>/dev/null || true
  pack_zip "$SUB" "$OUT_DIR/debezium-postgres.zip"
else
  pack_zip "$DBZ_DIR" "$OUT_DIR/debezium-postgres.zip"
fi

# --- 2) Confluent JDBC sink + Postgres driver + config providers ---
JDBC_DIR="$WORKDIR/jdbc-sink"
mkdir -p "$JDBC_DIR"
download \
  "https://packages.confluent.io/maven/io/confluent/kafka-connect-jdbc/${JDBC_VERSION}/kafka-connect-jdbc-${JDBC_VERSION}.jar" \
  "$JDBC_DIR/kafka-connect-jdbc-${JDBC_VERSION}.jar"
download \
  "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
  "$JDBC_DIR/postgresql-${POSTGRES_JDBC_VERSION}.jar"
find "$CFG_DIR" -type f -name '*.jar' -exec cp -n {} "$JDBC_DIR"/ \; 2>/dev/null || true
pack_zip "$JDBC_DIR" "$OUT_DIR/jdbc-sink.zip"

# --- 3) Iceberg Kafka Connect fat runtime + thin MSK config provider ---
# Worker config always loads SecretsManagerConfigProvider, so the Iceberg plugin
# ZIP must ship that class even when the sink config has no secret refs.
# - with-dependencies uber + iceberg-aws-bundle → IllegalAccessError (dual AWS SDK)
# - thin jar + loose awssdk jars (no bundle) → missing Secrets Manager classes
# Keep iceberg-aws-bundle, drop duplicate loose AWS SDK module jars, add thin provider.
# After upload: MSK Connect custom plugins are immutable copies of the S3 object at
# create time — bump plugin name (vN) and recreate the connector to pick up a new ZIP.
ICE_ZIP="$WORKDIR/iceberg-kafka-connect-runtime-${ICEBERG_KC_VERSION}.zip"
download \
  "https://github.com/databricks/iceberg-kafka-connect/releases/download/v${ICEBERG_KC_VERSION}/iceberg-kafka-connect-runtime-${ICEBERG_KC_VERSION}.zip" \
  "$ICE_ZIP"
ICE_UNPACK="$WORKDIR/iceberg-unpack"
mkdir -p "$ICE_UNPACK"
unzip -q "$ICE_ZIP" -d "$ICE_UNPACK"
ICE_DIR="$WORKDIR/iceberg-sink"
mkdir -p "$ICE_DIR"
find "$ICE_UNPACK" -type f -name '*.jar' -exec cp {} "$ICE_DIR"/ \;
# Drop loose AWS SDK v2 module jars that collide with iceberg-aws-bundle.
find "$ICE_DIR" -type f -name '*.jar' ! -name 'iceberg-aws-bundle*.jar' \
  \( -name 's3-*.jar' -o -name 'sts-*.jar' -o -name 'glue-*.jar' -o -name 'dynamodb-*.jar' \
     -o -name 'kms-*.jar' -o -name 'lakeformation-*.jar' -o -name 'aws-core-*.jar' \
     -o -name 'sdk-core-*.jar' -o -name 'auth-*.jar' -o -name 'regions-*.jar' \
     -o -name 'http-client-spi-*.jar' -o -name 'url-connection-client-*.jar' \
     -o -name 'apache-client-*.jar' -o -name 'protocol-core-*.jar' \
     -o -name 'aws-xml-protocol-*.jar' -o -name 'aws-query-protocol-*.jar' \
     -o -name 'json-utils-*.jar' -o -name 'annotations-*.jar' -o -name 'utils-*.jar' \
     -o -name 'metrics-spi-*.jar' -o -name 'profiles-*.jar' -o -name 'endpoints-spi-*.jar' \
     -o -name 'http-auth*.jar' -o -name 'identity-spi-*.jar' -o -name 'retries*.jar' \
     -o -name 'checksums*.jar' -o -name 'third-party-jackson-core-*.jar' \
     -o -name 'crt-core-*.jar' -o -name 'netty-nio-client-*.jar' -o -name 'aws-crt-client-*.jar' \
  \) -delete
find "$CFG_DIR" -type f -name "msk-config-providers-${MSK_CONFIG_PROVIDERS_VERSION}.jar" ! -name '*dependencies*' \
  -exec cp -n {} "$ICE_DIR"/ \; 2>/dev/null || true
if ! compgen -G "$ICE_DIR/msk-config-providers*.jar" >/dev/null; then
  echo "WARN: thin msk-config-providers jar not found; Iceberg worker may fail SecretsManager provider load" >&2
fi
pack_zip "$ICE_DIR" "$OUT_DIR/iceberg-sink.zip"

echo
echo "Pinned versions:"
echo "  Debezium PostgreSQL  $DEBEZIUM_VERSION"
echo "  MSK config providers $MSK_CONFIG_PROVIDERS_VERSION"
echo "  Confluent JDBC       $JDBC_VERSION"
echo "  PostgreSQL driver    $POSTGRES_JDBC_VERSION"
echo "  Iceberg KC runtime   $ICEBERG_KC_VERSION (io.tabular.iceberg.connect.IcebergSinkConnector)"
echo
ls -lh "$OUT_DIR"/debezium-postgres.zip "$OUT_DIR"/jdbc-sink.zip "$OUT_DIR"/iceberg-sink.zip

if [[ "$UPLOAD" -eq 1 ]]; then
  need aws
  export AWS_DEFAULT_REGION="$REGION"
  echo
  echo "Uploading to $BUCKET/plugins/ (region=$REGION)"
  aws s3 cp "$OUT_DIR/debezium-postgres.zip" "$BUCKET/plugins/debezium-postgres.zip"
  aws s3 cp "$OUT_DIR/jdbc-sink.zip"         "$BUCKET/plugins/jdbc-sink.zip"
  aws s3 cp "$OUT_DIR/iceberg-sink.zip"      "$BUCKET/plugins/iceberg-sink.zip"
  aws s3 ls "$BUCKET/plugins/"
  echo "Upload done."
else
  echo
  echo "Next (upload when ready):"
  echo "  $0 --out $OUT_DIR --upload"
  echo "Or:"
  echo "  aws s3 cp $OUT_DIR/debezium-postgres.zip $BUCKET/plugins/debezium-postgres.zip --region $REGION"
fi
