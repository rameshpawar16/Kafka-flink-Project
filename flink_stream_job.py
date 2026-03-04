import json
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy

# Prediction function
def predict(event):

    data = json.loads(event)

    f1 = data["feature_1"]
    f2 = data["feature_2"]
    f3 = data["feature_3"]

    score = f1 + f2 + f3

    if score > 1.5:
        prediction = "HIGH_RISK"
    else:
        prediction = "LOW_RISK"

    result = {
        "user_id": data["user_id"],
        "prediction": prediction,
        "score": score
    }

    return json.dumps(result)


env = StreamExecutionEnvironment.get_execution_environment()

# Kafka Source
source = KafkaSource.builder() \
    .set_bootstrap_servers("localhost:9092") \
    .set_topics("user_events_stream") \
    .set_group_id("flink-group") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

stream = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

# Apply ML prediction
prediction_stream = stream.map(predict)

# Print output
prediction_stream.print()

env.execute("Real Time Flink Prediction")