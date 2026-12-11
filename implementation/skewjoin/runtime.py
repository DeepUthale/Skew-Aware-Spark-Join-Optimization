"""Local Spark session and reproducibility configuration."""
from __future__ import annotations

import os
import platform
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def configure_environment():
    java_file = ROOT / '.runtime/java_home.txt'
    if not os.environ.get('JAVA_HOME') and java_file.exists():
        os.environ['JAVA_HOME'] = java_file.read_text().strip()
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
    (ROOT / '.runtime/tmp').mkdir(parents=True, exist_ok=True)
    os.environ.setdefault('SPARK_LOCAL_DIRS', str(ROOT / '.runtime/tmp'))


def create_spark(*, name='SkewJoinPrototype', cores=2, partitions=8, event_dir=None,
                 driver_memory='2g'):
    configure_environment()
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.master(f'local[{cores}]').appName(name)
               .config('spark.driver.bindAddress', '127.0.0.1')
               .config('spark.driver.host', '127.0.0.1')
               .config('spark.ui.enabled', 'false')
               .config('spark.driver.memory', driver_memory)
               .config('spark.ui.retainedJobs', '50')
               .config('spark.ui.retainedStages', '100')
               .config('spark.sql.ui.retainedExecutions', '50')
               .config('spark.sql.shuffle.partitions', str(partitions))
               .config('spark.sql.session.timeZone', 'UTC'))
    if event_dir:
        event_dir = Path(event_dir).resolve()
        event_dir.mkdir(parents=True, exist_ok=True)
        builder = (builder.config('spark.eventLog.enabled', 'true')
                   .config('spark.eventLog.dir', event_dir.as_uri())
                   .config('spark.eventLog.compress', 'false')
                   .config('spark.eventLog.rolling.enabled', 'false'))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    return spark


def environment_record(spark):
    java = str(Path(os.environ['JAVA_HOME']) / 'bin/java') if os.environ.get('JAVA_HOME') else 'java'
    result = subprocess.run([java, '-version'], capture_output=True, text=True, check=True)
    return {
        'python': sys.version, 'spark': spark.version,
        'java': (result.stderr + result.stdout).strip(),
        'platform': platform.platform(), 'machine': platform.machine(),
        'logical_cpus': os.cpu_count(), 'spark_master': spark.sparkContext.master,
        'application_id': spark.sparkContext.applicationId,
        'spark_conf': dict(spark.sparkContext.getConf().getAll()),
        'execution_scope': 'Single-machine local mode. No multi-node network claims.',
    }
