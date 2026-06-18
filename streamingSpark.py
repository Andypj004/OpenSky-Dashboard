import json

from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext

from storage import batch_time_to_iso, init_db, write_batch_summary, write_states

conf = SparkConf().setAppName("OpenSkyStreaming").setMaster("local[*]")
sc = SparkContext(conf=conf)

ssc = StreamingContext(sc, 10)
init_db()

lines = ssc.socketTextStream("localhost", 9090)


def parse_state(line):
    try:
        return json.loads(line)
    except Exception:
        return None


states = lines.map(parse_state).filter(lambda x: x is not None)


def persist_states(batch_time, rdd):
    records = rdd.collect()
    if records:
        batch_ts = batch_time_to_iso(batch_time)
        write_states(batch_ts, records)
        write_batch_summary(batch_ts, records)


states.foreachRDD(persist_states)

ssc.start()
ssc.awaitTermination()