# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
start_time=$(date +%s)
#
INPUT_PATH="${INPUT_PATH:-$HOME/Downloads/rs_chY.fas}"
$SPARK_HOME/bin/spark-submit "$HERE/dna_base_count_inmapper_combiner_using_combinebykey.py" $INPUT_PATH
#
end_time=$(date +%s)
# elapsed time with second resolution
elapsed=$(( end_time - start_time ))
echo "elapsed time (in seconds):  $elapsed"
