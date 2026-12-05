#--------------------------------------------------------
# This is a shell script to run datasource_jdbc_writer.py
#--------------------------------------------------------
# @author Mahmoud Parsian
#--------------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export SPARK_PROG="$HERE/datasource_jdbc_writer.py"
#
# define the required MySQL database connection parameters
export JDBC_URL="jdbc:mysql://localhost/metadb"
export JDBC_DRIVER="com.mysql.cj.jdbc.Driver"
export JDBC_USER="root"
export JDBC_PASSWORD="mp22_password"
export JDBC_TARGET_TABLE_NAME="people"
#
# MySQL JDBC driver (downloaded by --packages)
export MYSQL_DRIVER="com.mysql:mysql-connector-j:9.4.0"
#
# run the PySpark program:
$SPARK_HOME/bin/spark-submit --packages "${MYSQL_DRIVER}"  ${SPARK_PROG} ${JDBC_URL} ${JDBC_DRIVER} ${JDBC_USER} ${JDBC_PASSWORD} ${JDBC_TARGET_TABLE_NAME}
