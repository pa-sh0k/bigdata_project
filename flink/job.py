import os

from pyflink.common import Row
from pyflink.common.time import Duration
from pyflink.common.typeinfo import Types
from pyflink.common.watermark_strategy import TimestampAssigner, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TumblingEventTimeWindows, Time
from pyflink.table import Schema, StreamTableEnvironment

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
SOURCE_TOPIC = os.environ.get("SOURCE_TOPIC", "iot-events")
SINK_TOPIC = os.environ.get("SINK_TOPIC", "iot-aggregates")
PG_URL = os.environ.get("PG_URL", "jdbc:postgresql://postgres:5432/iot")
PG_USER = os.environ.get("PG_USER", "postgres")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "postgres")


# берём время события из поля ts
class MyTimestamps(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return int(value[4])


class Aggregate(ProcessWindowFunction):
    def process(self, key, context, elements):
        temps = []
        hums = []
        for e in elements:
            temps.append(float(e[2]))
            hums.append(float(e[3]))

        avg_temp = sum(temps) / len(temps)

        # медиана влажности
        hums.sort()
        n = len(hums)
        if n % 2 == 1:
            median = hums[n // 2]
        else:
            median = (hums[n // 2 - 1] + hums[n // 2]) / 2

        # начало окна -> hh:mm
        start = context.window().start
        m = (start // 60000) % 1440
        window_time = "%02d:%02d" % (m // 60, m % 60)

        yield Row(window_time, key, round(avg_temp, 2), round(median, 2))


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    t_env = StreamTableEnvironment.create(env)

    # читаем события из кафки
    t_env.execute_sql(f"""
        CREATE TABLE iot_events (
            device_type_id INT,
            temperature    DOUBLE,
            humidity       DOUBLE,
            ts             BIGINT,
            event_time     AS TO_TIMESTAMP_LTZ(ts, 3),
            proc_time      AS PROCTIME(),
            WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{SOURCE_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA}',
            'properties.group.id' = 'flink-iot-job',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    # справочник из постгри
    t_env.execute_sql(f"""
        CREATE TABLE device_types (
            id        INT,
            type_name STRING,
            PRIMARY KEY (id) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{PG_URL}',
            'table-name' = 'device_types',
            'username' = '{PG_USER}',
            'password' = '{PG_PASSWORD}',
            'lookup.max-retries' = '3'
        )
    """)

    # джойним событие со справочником, чтобы достать имя 
    joined = t_env.sql_query("""
        SELECT e.device_type_id, d.type_name, e.temperature, e.humidity, e.ts
        FROM iot_events AS e
        JOIN device_types FOR SYSTEM_TIME AS OF e.proc_time AS d
            ON e.device_type_id = d.id
    """)

    # датастрим
    ds = t_env.to_data_stream(joined)

    ws = WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(5)) \
        .with_timestamp_assigner(MyTimestamps())

    out_type = Types.ROW_NAMED(
        ["window_time", "device_type", "avg_temperature", "median_humidity"],
        [Types.STRING(), Types.STRING(), Types.DOUBLE(), Types.DOUBLE()],
    )

    # окно на минуту по каждому типу
    result = ds.assign_timestamps_and_watermarks(ws) \
        .key_by(lambda r: r[1], key_type=Types.STRING()) \
        .window(TumblingEventTimeWindows.of(Time.minutes(1))) \
        .process(Aggregate(), output_type=out_type)

    # обратно в таблицу и пишем в кафку
    result_table = t_env.from_data_stream(
        result,
        Schema.new_builder()
        .column("window_time", "STRING")
        .column("device_type", "STRING")
        .column("avg_temperature", "DOUBLE")
        .column("median_humidity", "DOUBLE")
        .build(),
    )

    t_env.execute_sql(f"""
        CREATE TABLE iot_aggregates (
            window_time      STRING,
            device_type      STRING,
            avg_temperature  DOUBLE,
            median_humidity  DOUBLE
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{SINK_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA}',
            'format' = 'json'
        )
    """)

    result_table.execute_insert("iot_aggregates")


if __name__ == "__main__":
    main()
