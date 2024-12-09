package com.example.temp.streams

import Temperature
import io.confluent.kafka.streams.serdes.protobuf.KafkaProtobufSerde
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.KeyValue
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Materialized
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.kstream.TimeWindows
import org.apache.kafka.streams.state.WindowStore
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Duration

/*
* 10초 동안 최대 기온 계산
* 예 : 0-10초, 10-20초, 20-30초 ...
* */
@Configuration
class TumblingWindowStreams {
    @Bean
    fun tumbling(
        builder: StreamsBuilder,
        temperatureSerde: KafkaProtobufSerde<Temperature>
    ): KStream<String, String> {
        val stream: KStream<String, Temperature> = builder.stream(INPUT_TOPIC)

        val tumblingWindow = stream
            .groupBy { _, value -> value.region }
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(10)))
            .aggregate(
                { "0.0" },
                { _, value, aggregate ->
                    if (value.temperature > aggregate.toDouble()) value.temperature.toString() else aggregate
                },
                Materialized.`as`<String?, String?, WindowStore<Bytes, ByteArray>?>("tumbling-state-store")
                    .withKeySerde(Serdes.String())
                    .withValueSerde(Serdes.String())
            )
            .toStream()
            .map { key, value -> KeyValue(key.key(), "MaxTemp: $value") }

        tumblingWindow.to("tumbling-window-output", Produced.with(Serdes.String(), Serdes.String()))

        return tumblingWindow
    }
}
