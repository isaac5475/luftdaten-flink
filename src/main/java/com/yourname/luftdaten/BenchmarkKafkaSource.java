package com.yourname.luftdaten;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/**
 * Shared Kafka source for every benchmark query (Q1-Q5), so all five read the
 * stream on identical terms and the offset semantics live in exactly one place.
 *
 * <h2>Why the starting offsets matter so much here</h2>
 *
 * Every query previously used {@code OffsetsInitializer.earliest()}. Combined
 * with {@code upgradeMode: stateless} in k8s/FlinkDeployment.yaml, that made
 * autoscaler-enabled runs measure the wrong thing entirely: the Flink
 * autoscaler applies a new parallelism by restarting the job, and a stateless
 * restart with {@code earliest()} rewinds the source to offset 0 and reprocesses
 * the WHOLE topic from the beginning. Measured consequences in the archived
 * runs: Q1 with the autoscaler on emitted 11,404,973 sink records against
 * 7,343,897 for the identical autoscaler-off run (+55% duplicates), reported
 * end-to-end latencies up to 639 seconds, and a "peak backlog" of 28.9M records
 * versus 4.2M without the autoscaler. None of those numbers described the
 * system's burst behaviour — they described the same records being replayed two
 * to four times.
 *
 * <p>{@code committedOffsets(EARLIEST)} fixes that with no other change:
 * checkpointing is enabled (30s interval), so the Kafka source commits offsets
 * to the consumer group on every checkpoint. A restart therefore resumes from
 * the last committed position, while a genuinely fresh run — the harness
 * deletes the consumer group and recreates the topic before every query — falls
 * back to EARLIEST and still reads the full stream exactly once.
 *
 * <p>Residual caveat, unchanged by this class: under {@code stateless} upgrade
 * mode a rescale still discards operator state, so windows in flight at the
 * rescale are lost for Q3/Q4/Q5. Removing that too requires
 * {@code upgradeMode: last-state} plus checkpoint storage shared between the
 * old and new pods (the current {@code file:///opt/flink/checkpoints} path is
 * pod-local, so last-state cannot restore as configured today). Up to ~30s of
 * records may also be reprocessed after a restart, bounded by the checkpoint
 * interval.
 *
 * <p>Set {@code KAFKA_STARTING_OFFSETS=earliest} to restore the old behaviour
 * when reproducing a pre-fix run.
 */
public final class BenchmarkKafkaSource {

    /** Fixed group id: survives autoscaler restarts, so offsets are not lost. */
    public static final String GROUP_ID = "luftdaten-benchmark";

    /** Position of the optional group-id argument in every query's args. */
    private static final int GROUP_ID_ARG = 4;

    private BenchmarkKafkaSource() {
    }

    /**
     * Group id for this job: the optional 5th program argument, else {@link #GROUP_ID}.
     *
     * <p>Concurrent multi-query runs (run.sh --multiquery) submit all five queries into
     * one session cluster at once. Sharing one group id there would make Kafka treat
     * them as members of ONE consumer group, splitting the topic's partitions between
     * them, so each query would silently see only a fraction of the stream. Each job
     * therefore gets its own group and reads the full topic independently -- the
     * same N-fold read the NebulaStream side does with one bridge set per query.
     * It has to be a program argument, not an environment variable: in session
     * mode every job shares the same TaskManager pods and thus the same environment.
     */
    public static String groupId(String[] args) {
        if (args.length > GROUP_ID_ARG && !args[GROUP_ID_ARG].isEmpty()) {
            return args[GROUP_ID_ARG];
        }
        return GROUP_ID;
    }

    /**
     * Watermarks for the windowed queries (Q3-Q5), generated IN the source, per
     * Kafka split -- pass this to {@code env.fromSource}, not to a downstream
     * {@code assignTimestampsAndWatermarks}.
     *
     * <p>Each partition is monotone in event time (time-sorted CSV, keyless sticky
     * partitioning), but a source subtask reads several partitions interleaved.
     * Assigning the watermark after the source let one partition run ahead and made
     * the others' records late: 5s of event time is ~48us of wall clock at the
     * 105,120x replay compression, and late records are dropped silently. Measured
     * against the dataset's ground truth on 2026-10-28, that lost 41% of Q3's
     * windows (Q4/Q5, with 1 h windows, lost 4-6%), while per-split watermarks
     * brought Q3 to within 0.1%. withIdleness keeps the watermark advancing if a
     * subtask ever holds no split (source parallelism above the partition count).
     */
    public static WatermarkStrategy<String> perSplitWatermarks() {
        return WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((line, previous) -> eventTimestamp(line))
                .withIdleness(Duration.ofSeconds(10));
    }

    /**
     * The event timestamp SensorReadingParser uses (second-to-last field; datagen
     * appends its own timestamp last), same 0 fallback, without parsing the row.
     */
    public static long eventTimestamp(String line) {
        String row = line.trim();
        int last = row.lastIndexOf(',');
        if (last <= 0) {
            return 0L;
        }
        int prev = row.lastIndexOf(',', last - 1);
        try {
            return Long.parseLong(row.substring(prev + 1, last));
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    public static KafkaSource<String> create(String bootstrapServers, String topic) {
        return create(bootstrapServers, topic, GROUP_ID);
    }

    public static KafkaSource<String> create(String bootstrapServers, String topic, String groupId) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(startingOffsets())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }

    private static OffsetsInitializer startingOffsets() {
        String mode = System.getenv("KAFKA_STARTING_OFFSETS");
        if (mode != null && mode.equalsIgnoreCase("earliest")) {
            // Pre-fix behaviour, kept only for reproducing archived runs.
            return OffsetsInitializer.earliest();
        }
        return OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
    }
}
