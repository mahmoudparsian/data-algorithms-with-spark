#---------------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
begin=`/bin/date`
echo "begin=${begin}"
START_TIME=$(date +%s)
#command block that takes time to complete...
#---------------------------------------------------------
#
export PROG="$HERE/Top_N_movies_RDD_using_combineByKey.py"
export INPUT_PATH="${INPUT_PATH:-$HOME/Downloads/ml-25m}"
export ratings="${INPUT_PATH}/ratings.csv"
export movies="${INPUT_PATH}/movies.csv"
export rating_threshold="0"
#
# for top 10
export N=10
#
# sys.argv[x]                        1     2          3         4
$SPARK_HOME/bin/spark-submit ${PROG} ${N}  ${ratings} ${movies} ${rating_threshold}
#
#---------------------------------------------------------
end=`/bin/date`
echo "end=${end}"
END_TIME=$(date +%s)
echo "elapsed time: $((${END_TIME} - ${START_TIME})) seconds to complete this task."
