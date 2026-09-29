package com.yourname.luftdaten.jobs;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import com.yourname.luftdaten.BenchmarkKafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import com.yourname.luftdaten.AverageProcessingWithDatagenTimestampFunction;
import com.yourname.luftdaten.SPS30Parser;
import com.yourname.luftdaten.entities.SPS30Reading;

public class Q3TumblingWindowMapSPS30 {
    public static void main(String[] args) throws Exception {
        // Sets up the execution environment, which is the main entry point
        // to building Flink applications.

        if (args.length < 4) {
            System.err.println("Usage: DataStreamJob <input kafka host:port> <topic> <host sink> <port sink>");
            return;
        }

        String bootstrapServers = args[0];
        String topic = args[1];
        String sinkHost = args[2];
        int sinkPort = Integer.parseInt(args[3]);

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Offsets/group/deserializer live in BenchmarkKafkaSource so all five
        // queries read the stream identically; see that class for why
        // committedOffsets (not earliest) is required for autoscaler runs.
        KafkaSource<String> source = BenchmarkKafkaSource.create(bootstrapServers, topic, BenchmarkKafkaSource.groupId(args));
        DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka source");
        DataStream<SPS30Reading> correctReadings = stream.map(SPS30Parser::parseReading).filter(reading -> reading.getSensor_id() != null && reading.getP2() != null);
        // Same watermark strategy as Q4/Q5, so the tumbling-vs-sliding comparison
        // does not also vary the watermarking. On this dataset it is a no-op for
        // lateness -- the source is strictly ordered in event time (0 backward
        // steps across all 30,265,013 rows) and the KafkaSource watermarks per
        // split, so nothing was ever dropped as late under forMonotonousTimestamps.
        // withIdleness is the part that matters: if source parallelism ever
        // exceeds the partition count (8), the surplus subtasks hold no splits and
        // the global watermark, being their minimum, would never advance -- no
        // window would ever fire. 5s of event time is ~48us of wall clock here,
        // since replay compresses event time by 105,120x.
        DataStream<SPS30Reading> withTimestamps = correctReadings.assignTimestampsAndWatermarks(
                WatermarkStrategy.<SPS30Reading>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((reading, timestamp) -> reading.getTimestamp())
                        .withIdleness(Duration.ofSeconds(10)));

        withTimestamps.keyBy(SPS30Reading::getSensor_id).window(TumblingEventTimeWindows.of(Duration.ofMinutes(1))).aggregate(new AverageProcessingWithDatagenTimestampFunction<>() {
                    @Override
                    protected Double getValue(SPS30Reading value) {
                        return value.getP2();
                    }
                }).map(r -> String.format("Average PM2.5: %.2f,%d\n", r.f0, r.f1))
                .writeToSocket(sinkHost, sinkPort, new SimpleStringSchema());

        // Execute program, beginning computation.
        env.execute("Tumbling window with size 1 minute to compute average PM2 count for SPS30 readings and writing results to socket");
    }
}
