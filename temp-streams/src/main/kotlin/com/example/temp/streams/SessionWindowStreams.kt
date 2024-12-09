package com.example.temp.streams

import Temperature
import io.confluent.kafka.streams.serdes.protobuf.KafkaProtobufSerde
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.KeyValue
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.kstream.SessionWindows
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Duration

/*
* 세션 윈도우를 사용하여 세션 정보 생성
* 세션 윈도우: 1분
* */
@Configuration
class SessionWindowStreams {
    @Bean
    fun session(
        builder: StreamsBuilder,
        protobufSerde: KafkaProtobufSerde<Temperature>
    ): KStream<String, Temperature> {
        val stream: KStream<String, Temperature> = builder.stream(INPUT_TOPIC)

        stream
            .selectKey { _, value -> value.region }
            .groupByKey()
            .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(1)))
            .count()
            .toStream()
            .map { key, value ->
                val start = FORMATTER.formatKor(key.window().start())
                val end = FORMATTER.formatKor(key.window().end())
                val sessionInfo = "Session info started: $start, ended: $end, count: $value"
                KeyValue(key.key(), sessionInfo)
            }
            .to("session-window-output", Produced.with(Serdes.String(), Serdes.String()))

        return stream
    }
}
