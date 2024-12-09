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
import org.apache.kafka.streams.kstream.SlidingWindows
import org.apache.kafka.streams.state.WindowStore
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import temperature
import java.time.Duration
import java.util.UUID

/*
* 10초 평균 기온 계산
* 예 : 0-10초, 1-11초, 2-12초 ...
* */
@Configuration
class SlidingWindowStreams {
    @Bean
    fun sliding(
        builder: StreamsBuilder,
        protobufSerde: KafkaProtobufSerde<Temperature>
    ): KStream<String, Temperature> {
        val stream: KStream<String, Temperature> = builder.stream(INPUT_TOPIC)

        val averageStream: KStream<String, Temperature> = stream
            .selectKey { _, _ -> "Korea" }
            .groupByKey()
            .windowedBy(SlidingWindows.ofTimeDifferenceWithNoGrace(Duration.ofSeconds(10)))
            .aggregate(
                { "0.0,0" }, // 초기값 (합계, 개수)
                { _: String, value: Temperature, aggregate: String ->
                    val (sum, count) = aggregate.split(",")
                    val newSum = sum.toDouble() + value.temperature
                    val newCount = count.toInt() + 1
                    "$newSum,$newCount"
                },
                Materialized.`as`<String?, String?, WindowStore<Bytes, ByteArray>?>("sliding-state-store")
                    .withKeySerde(Serdes.String())
                    .withValueSerde(Serdes.String())
            )
            .toStream()
            .map { key, value ->
                val window = key.window()
                val (sum, count) = value.split(",").map { it.toDouble() }
                val startTime = FORMATTER.formatKor(window.start())
                val endTime = FORMATTER.formatKor(window.end())

                KeyValue.pair(
                    "${key.key()},${count.toInt()} [${startTime} - ${endTime}]",
                    temperature {
                        this.id = UUID.randomUUID().toString()
                        this.region = key.key()
                        this.temperature = (sum / count).round1()
                        this.unit = "C"
                        this.eventTime = System.currentTimeMillis()
                    }
                )
            }

        averageStream.to("sliding-window-output", Produced.with(Serdes.String(), protobufSerde))
        return averageStream
    }
}
