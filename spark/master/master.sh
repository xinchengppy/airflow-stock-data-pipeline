#!/bin/bash

export SPARK_MASTER_HOST=${SPARK_MASTER_HOST:-`hostname`}

export SPARK_HOME=/spark

. "/spark/sbin/spark-config.sh"

. "/spark/bin/load-spark-env.sh"

# The dot (.) loads (sources) another script, importing its settings. This sets up Spark's environment (e.g., paths, configs) without running it separately.

mkdir -p $SPARK_MASTER_LOG
# Makes a directory for logs if it doesn't exist. -p ensures parent directories are created too.

ln -sf /dev/stdout $SPARK_MASTER_LOG/spark-master.out
# Creates a shortcut (symlink) so logs go to the container's console output (stdout), making them visible in Docker logs.

cd /spark/bin && /spark/sbin/../bin/spark-class org.apache.spark.deploy.master.Master \
    --ip $SPARK_MASTER_HOST --port $SPARK_MASTER_PORT --webui-port $SPARK_MASTER_WEBUI_PORT >> $SPARK_MASTER_LOG/spark-master.out
# Calls Spark's class to start the master.
# Options like --webui-port set the web UI port.
# $SPARK_MASTER is a variable (e.g., the master's URL).
# >> appends output to the log file.