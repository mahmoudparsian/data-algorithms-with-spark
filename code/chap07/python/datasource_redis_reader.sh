#--------------------------------------------------------
# This is a shell script to run datasource_redis_reader.py
#--------------------------------------------------------
# @author Mahmoud Parsian
#--------------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export SPARK_PROG="$HERE/datasource_redis_reader.py"
#
# define the required redis database connection parameters
export REDIS_HOST="localhost"
export REDIS_PORT="6379"
# you may add password
#export REDIS_PASSWORD="<your-password>"
#
# define the required JAR file for redis database access
export JAR="$HERE/../../jars/spark-redis-2.3.1-SNAPSHOT-jar-with-dependencies.jar"
#
# run the PySpark program:
$SPARK_HOME/bin/spark-submit --jars ${JAR}  ${SPARK_PROG} ${REDIS_HOST} ${REDIS_PORT} 
