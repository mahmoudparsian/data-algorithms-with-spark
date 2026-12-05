# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
#
# define your input path
# (any text file works, for example $SPARK_HOME/NOTICE of a Spark download)
INPUT_PATH="${INPUT_PATH:-$HERE/data/sample_document.txt}"
#
# define your PySpark program
PROG="$HERE/wordcount_by_reducebykey_with_filter.py"

# drop words if its length are less than 3
WORD_LENGTH_THRESHOLD=3

# drop words (after reduction) if its frequency is less than 2
FREQUENCY_THRESHOLD=2

# submit your spark application
$SPARK_HOME/bin/spark-submit ${PROG} ${INPUT_PATH} ${WORD_LENGTH_THRESHOLD} ${FREQUENCY_THRESHOLD}
