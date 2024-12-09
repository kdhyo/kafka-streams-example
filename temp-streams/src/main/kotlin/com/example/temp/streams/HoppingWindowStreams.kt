package com.example.temp.streams

import Temperature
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
* 일정 간격으로 중복되는 윈도우 평균 기온 계산
* 윈도우 크기: 20초 / 이동 간격: 10초
* 예 : 0-20초, 10-30초, 20-40초 ...
* */
@Configuration
class HoppingWindowStreams {
    @Bean
    fun hopping(
        builder: StreamsBuilder,
    ): KStream<String, String> {
        val stream: KStream<String, Temperature> = builder.stream(INPUT_TOPIC)

        val hoppingWindow = stream
            .groupBy { _, value -> value.region }
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(20)).advanceBy(Duration.ofSeconds(10)))
            .aggregate(
                { "0.0,0" },
                { _, value, aggregate ->
                    val (sum, count) = aggregate.split(",")
                    val newSum = sum.toDouble() + value.temperature
                    val newCount = count.toInt() + 1
                    "$newSum,$newCount"
                },
                Materialized.`as`<String?, String?, WindowStore<Bytes, ByteArray>?>("hopping-state-store")
                    .withKeySerde(Serdes.String())
                    .withValueSerde(Serdes.String())
            )
            .toStream()
            .map { key, value ->
                val start = FORMATTER.formatKor(key.window().start())
                val end = FORMATTER.formatKor(key.window().end())
                val newKey = "${key.key()} $start-$end"

                val (sum, count) = value.split(",").map { it.toDouble() }
                val avg = sum / count

                KeyValue.pair(newKey, avg.toString())
            }

        hoppingWindow.to("hopping-window-output", Produced.with(Serdes.String(), Serdes.String()))

        return hoppingWindow
    }
}
