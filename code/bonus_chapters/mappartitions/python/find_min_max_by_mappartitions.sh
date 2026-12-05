# set SPARK_HOME
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"

# define your input path
INPUT_PATH="$HERE/../SAMPLE_INPUT_FILES"

# define your PySpark program
PROG="$HERE/find_min_max_by_mappartitions.py"

# run your program
$SPARK_HOME/bin/spark-submit  ${PROG}  ${INPUT_PATH}

