from skewjoin.benchmark import consume_all_columns
from skewjoin.data import generate_dataset
from skewjoin.joins import ordinary_join
from skewjoin.plans import analyze_join_plans,classify_comparison

def test_actual_aqe_broadcast_conversion_is_reported_and_excluded(spark):
    """Disable static broadcast, permit adaptive broadcast, then inspect real plans."""
    values={
        'spark.sql.adaptive.enabled':'true',
        'spark.sql.autoBroadcastJoinThreshold':'-1',
        'spark.sql.adaptive.autoBroadcastJoinThreshold':str(10*2**20),
        'spark.sql.adaptive.coalescePartitions.enabled':'true',
        'spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold':'0',
    }
    original={k:spark.conf.get(k) for k in values}
    try:
        for k,v in values.items():spark.conf.set(k,v)
        orders,customers=generate_dataset(spark,rows=1000,key_count=100,distribution='uniform',partitions=4)
        digest,initial,final=consume_all_columns(ordinary_join(orders,customers,force_merge=False))
        features=analyze_join_plans(initial,final)
        assert digest['output_rows']==1000
        assert features['initial_join_strategy']=='sort_merge'
        assert features['final_join_strategy']=='broadcast_hash'
        assert features['broadcast_transition']=='aqe_converted_to_broadcast'
        assert not classify_comparison('aqe',features)['comparison_eligible']
    finally:
        for k,v in original.items():
            if v is None:spark.conf.unset(k)
            else:spark.conf.set(k,v)
