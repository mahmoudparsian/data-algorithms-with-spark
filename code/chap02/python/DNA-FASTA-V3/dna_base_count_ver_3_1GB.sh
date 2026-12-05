#!/bin/bash
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
# NOTE: the large input below is not in the repository; download it
# and change the path (see the chapter README).
SECONDS=0
/bin/date
# do some work
#
# define Spark's installed directory
#
# define your input path
INPUT_PATH="${INPUT_PATH:-file:///book/code/chap02/data/*.fa}"
#
# define your PySpark program
PROG="$HERE/dna_base_count_ver_3.py"
#
# submit your spark application
$SPARK_HOME/bin/spark-submit $PROG $INPUT_PATH
#
#
duration=$SECONDS
echo ""
echo "$(($duration / 60)) minutes and $(($duration % 60)) seconds elapsed."
