package com.example.demo.stream;

import com.example.demo.model.McipdEvent;
import com.example.demo.model.McipdEventAnalysis;
import com.example.demo.model.McipdEventFormatted;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.ResourceLoader;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;

@Component
public class KStreamProcessor {

    @Autowired
    private ResourceLoader resourceLoader;

    @Value("${spring.kafka.streams.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public KStream<String, McipdEvent> process(StreamsBuilder streamsBuilder) throws IOException {

        Serde<String> stringSerde = Serdes.String();
        JsonSerde<McipdEvent> mcipdEventSerde = new JsonSerde<>(McipdEvent.class);
        JsonSerde<McipdEventFormatted> mcipdEventFormattedSerde = new JsonSerde<>(McipdEventFormatted.class);
        JsonSerde<McipdEventAnalysis> mcipdEventAnalysisSerde = new JsonSerde<>(McipdEventAnalysis.class);
        GenericAvroSerde genericAvroSerde = new GenericAvroSerde();
        genericAvroSerde.configure(Map.of("schema.registry.url", schemaRegistryUrl), false);

        KStream<String, McipdEvent> mcipdEventStream = streamsBuilder
                .stream("MCIPD-RAPTOR_SYSLOG", Consumed.with(stringSerde, mcipdEventSerde));

        KStream<String, McipdEventFormatted> mcipdEventFormattedKStream = mcipdEventStream
                .mapValues(mcipdEvent -> {
                    McipdEventFormatted formatted = new McipdEventFormatted();
                    formatted.setId(mcipdEvent.getPayload().getId());
                    formatted.setInsertTs(mcipdEvent.getPayload().getInsertTs());
                    formatted.setUserId(mcipdEvent.getPayload().getUserId());
                    formatted.setSource(mcipdEvent.getPayload().getSource());
                    formatted.setHttpCode(mcipdEvent.getPayload().getHttpCode());
                    formatted.setExternalIp(mcipdEvent.getPayload().getExternalIp());
                    formatted.setModule(mcipdEvent.getPayload().getModule());
                    return formatted;
                })
                .selectKey((key, value) -> value.getUserId());

        Initializer<McipdEventAnalysis> initializer = McipdEventAnalysis::new;

        Aggregator<String, McipdEventFormatted, McipdEventAnalysis> aggregator = (key, value, aggregate) -> {
            aggregate.setUserId(key);
            aggregate.setCount(aggregate.getCount() + 1);
            aggregate.setId(value.getId());
            return aggregate;
        };

        KTable<Windowed<String>, McipdEventAnalysis> mcipdEventAnalysis1 = mcipdEventFormattedKStream
                .filter((key, value) -> value.getHttpCode() == 403)
                .groupByKey(Grouped.with(stringSerde, mcipdEventFormattedSerde))
                .windowedBy(TimeWindows.of(Duration.ofHours(1)))
                .aggregate(
                        initializer,
                        aggregator,
                        Materialized.with(stringSerde, mcipdEventAnalysisSerde)
                )
                .filter((key, value) -> value.getCount() > 3);

        KTable<Windowed<String>, McipdEventAnalysis> mcipdEventAnalysis2 = mcipdEventFormattedKStream
                .filter((key, value) -> {
                    if (value.getHttpCode() != 200) {
                        return false;
                    }
                    Instant instant = Instant.ofEpochMilli(value.getInsertTs());
                    ZonedDateTime zonedDateTime = instant.atZone(ZoneId.of("Asia/Singapore"));
                    int hour = zonedDateTime.getHour();
                    return (hour > 18 && hour < 24) || (hour >= 0 && hour < 8);
                })
                .groupByKey(Grouped.with(stringSerde, mcipdEventFormattedSerde))
                .windowedBy(TimeWindows.of(Duration.ofHours(1)))
                .aggregate(
                        initializer,
                        aggregator,
                        Materialized.with(stringSerde, mcipdEventAnalysisSerde)
                )
                .filter((key, value) -> value.getCount() > 3);

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault());

        KStream<String, McipdEventAnalysis> analysisStream1 = mcipdEventAnalysis1.toStream()
                .map((key, value) -> {
                    value.setWindowStart(formatter.format(key.window().startTime()));
                    value.setWindowEnd(formatter.format(key.window().endTime()));
                    return KeyValue.pair(value.getUserId(), value);
                });

        KStream<String, McipdEventAnalysis> analysisStream2 = mcipdEventAnalysis2.toStream()
                .map((key, value) -> {
                    value.setWindowStart(formatter.format(key.window().startTime()));
                    value.setWindowEnd(formatter.format(key.window().endTime()));
                    return KeyValue.pair(value.getUserId(), value);
                });


        KStream<String, McipdEventAnalysis> mergedAnalysisStream = analysisStream1.merge(analysisStream2);

        mergedAnalysisStream.to("MCIPD_EVENT_ANALYSIS", Produced.with(stringSerde, mcipdEventAnalysisSerde));

        KStream<Long, McipdEventAnalysis> analysisStreamById = mergedAnalysisStream
                .selectKey((key, value) -> value.getId());

        KStream<Long, McipdEventFormatted> formattedStreamById = mcipdEventFormattedKStream
                .selectKey((key, value) -> value.getId());

        InputStream schemaInputStream = resourceLoader.getResource("classpath:avro/mcipd_event_analysis_final.avsc").getInputStream();
        Schema avroSchema = new Schema.Parser().parse(schemaInputStream);

        ValueJoiner<McipdEventAnalysis, McipdEventFormatted, GenericRecord> valueJoiner = (analysis, formatted) -> {
            GenericRecord finalRecord = new GenericData.Record(avroSchema);
            finalRecord.put("ID", analysis.getId());
            finalRecord.put("USERID", analysis.getUserId());
            finalRecord.put("EVENTSTART", analysis.getWindowStart());
            finalRecord.put("EVENTEND", analysis.getWindowEnd());
            finalRecord.put("ATTEMPTCOUNT", analysis.getCount());
            finalRecord.put("RULEVIOLATION", formatted.getHttpCode() == 403 ? "Unauthorized Access More Than 3 Times In 1 Hour" : "Access On Sensitive Data Outside Office Hour More Than 3 Times In 1 Hour");
            finalRecord.put("HTTPCODE", formatted.getHttpCode());
            finalRecord.put("SOURCE", formatted.getSource());
            finalRecord.put("EXTERNALIP", formatted.getExternalIp());
            finalRecord.put("MODULE", formatted.getModule());
            return finalRecord;
        };

        KStream<Long, GenericRecord> finalStream = analysisStreamById.join(
                formattedStreamById,
                valueJoiner,
                JoinWindows.of(Duration.ofHours(1)),
                StreamJoined.with(Serdes.Long(), mcipdEventAnalysisSerde, mcipdEventFormattedSerde)
        );

        finalStream.to("MCIPD_EVENT_ANALYSIS_FINAL", Produced.with(Serdes.Long(), genericAvroSerde));

        return mcipdEventStream;
    }
}
