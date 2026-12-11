import pytest

from skewjoin.runtime import create_spark


@pytest.fixture(scope='session')
def spark():
    session = create_spark(name='SkewJoinCorrectnessTests', cores=2, partitions=4)
    session.conf.set('spark.sql.autoBroadcastJoinThreshold', '-1')
    session.conf.set('spark.sql.adaptive.autoBroadcastJoinThreshold', '-1')
    yield session
    session.stop()
