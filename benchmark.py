"""Test Spark isolé et reproductible. Les événements synthétiques ne servent pas au ML."""
import time
from pyspark.sql import functions as F
from pipeline import session, save, atomic, read

def measure(sp, n):
    # Every 50th event repeats the preceding event, and 7 simulated days have busy hours.
    started=time.perf_counter()
    events=sp.range(n).withColumn("event",F.when((F.col("id")%50==49),F.col("id")-1).otherwise(F.col("id")))
    events=events.selectExpr("event","floor(event/3) as order_id",
        "element_at(array('purchase','carrier','delivered'),int(event%3)+1) as kind",
        "int(floor(event/20000)%7) as day","if(event%10<7,18,int(event%24)) as hour")
    save(events,"bench_bronze")
    unique=read(sp,"bench_bronze").dropDuplicates(["event"])
    save(unique.groupBy("day","hour","kind").count(),"bench_gold")
    kept=read(sp,"bench_gold").agg(F.sum("count")).first()[0]
    elapsed=time.perf_counter()-started
    return dict(events=n,unique=kept,duplicates=n-kept,seconds=round(elapsed,3),events_per_second=round(n/elapsed))
if __name__=="__main__":
    sp=session()
    try:
        sp.range(500).count()
        results=[measure(sp,n) for n in (100000,1000000)]
        atomic("benchmark.json",results)
        print(results)
    finally:
        sp.stop()

