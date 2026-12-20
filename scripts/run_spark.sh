#!/usr/bin/env bash
# Lancement reproductible du JAR Spark (mode client).
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

if [[ $# -lt 2 ]]; then
    echo "Usage : $0 profile|audit|check|clean|run|verify-keys|benchmark-stage YYYY-MM [YYYY-MM ...]" >&2
    exit 2
fi
if [[ ! -f .env ]]; then
    echo "Configuration .env absente." >&2
    exit 1
fi
set -a
source .env
set +a

# Permet un test de lecture sur un bucket isole sans modifier .env.
if [[ -n "${NYC_SPARK_BUCKET_OVERRIDE:-}" ]]; then
    case "$1" in
        check|audit|profile) export S3_BUCKET="$NYC_SPARK_BUCKET_OVERRIDE" ;;
        *) echo "Override du bucket reserve aux modes sans ecriture." >&2; exit 2 ;;
    esac
fi

if [[ -n "${SPARK_HOME:-}" ]]; then
    submit="$SPARK_HOME/bin/spark-submit"
elif command -v spark-submit >/dev/null 2>&1; then
    submit="$(command -v spark-submit)"
else
    submit="$HOME/opt/spark-4.2.0-bin-hadoop3/bin/spark-submit"
fi
if [[ ! -x "$submit" ]]; then
    echo "Spark 4.2.0 introuvable : definir SPARK_HOME." >&2
    exit 1
fi
spark_dir="$(cd "$(dirname "$(readlink -f "$submit")")/.." && pwd)"
if [[ ! -f "$spark_dir/jars/spark-core_2.13-4.2.0.jar" ||
      ! -f "$spark_dir/jars/hadoop-client-api-3.5.0.jar" ]]; then
    echo "Distribution Spark 4.2.0 / Scala 2.13 / Hadoop 3.5.0 attendue." >&2
    exit 1
fi
jar="$root/spark_data_integration_exercice2/target/scala-2.13/nyc-taxi-integration.jar"
if [[ ! -f "$jar" ]]; then
    echo "JAR absent : executer sbt -batch test assembly dans l'exercice 2." >&2
    exit 1
fi

master="${SPARK_MASTER:-local[3]}"
deps=(--packages org.apache.hadoop:hadoop-aws:3.5.0)

# Sur un poste unique, reutiliser les JARs resolves par SBT evitant le
# transfert du bundle AWS. Sinon, Spark resout et distribue les dependances.
if [[ "$master" == local || "$master" == local\[*\] ]]; then
    export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
    cache="${COURSIER_CACHE:-$HOME/.cache/coursier}"
    locate() {
        if [[ -d "$cache" ]]; then
            find "$cache" -type f -name "$1" -print -quit
        fi
    }
    hadoop_aws="$(locate hadoop-aws-3.5.0.jar)"
    aws_bundle="$(locate bundle-2.35.4.jar)"
    accelerator="$(locate analyticsaccelerator-s3-1.3.1.jar)"
    wildfly="$(locate wildfly-openssl-2.2.5.Final.jar)"
    if [[ -f "$hadoop_aws" && -f "$aws_bundle" &&
          -f "$accelerator" && -f "$wildfly" ]]; then
        cp_s3="$hadoop_aws:$aws_bundle:$accelerator:$wildfly"
        deps=(--driver-class-path "$cp_s3"
              --conf "spark.executor.extraClassPath=$cp_s3")
        echo "Connecteur S3A : cache local SBT/Coursier."
    fi
fi
if [[ -n "${SPARK_IVY_DIR:-}" ]]; then
    deps+=(--conf "spark.jars.ivy=$SPARK_IVY_DIR")
fi
main_class=fr.cytech.integration.Main
case "$1" in
    verify-keys) main_class=fr.cytech.integration.KeyParity; shift ;;
    benchmark-stage) main_class=fr.cytech.integration.StageBenchmark; shift ;;
esac
echo "Master : $master"
exec "$submit" --class "$main_class" \
    --master "$master" --driver-memory "${SPARK_DRIVER_MEMORY:-4g}" \
    "${deps[@]}" "$jar" "$@"
