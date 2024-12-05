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
import temperature
import java.time.Duration
import java.util.UUID

@Configuration
class TemperatureStreams {
    private val inputTopic = "temperature"
    private val outputTopic = "temperature-average"

    // 고정 윈도우 테스트
    // 10초 동안의 한국 평균 온도
    @Bean
    fun processAverage(
        builder: StreamsBuilder,
        protobufSerde: KafkaProtobufSerde<Temperature>
    ): KStream<String, Temperature> {
        // 1. input topic에서 stream 생성
        val stream: KStream<String, Temperature> = builder.stream(inputTopic)

        // 2. 화씨 값을 섭씨로 변환
        val temperatureKStream = stream.mapValues { value ->
            temperature {
                this.id = value.id
                this.region = value.region
                this.temperature = fToC(value.temperature)
                this.unit = "C"
                this.eventTime = value.eventTime
            }
        }

        // 3. 10초 동안 화씨 값 평균 계산
        val averageStream: KStream<String, Temperature> = temperatureKStream
            .selectKey { _, _ -> "Korea" }
            .groupByKey()
            .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofSeconds(10), Duration.ofSeconds(5)))
            .aggregate(
                { "0.0,0" }, // 초기값 (합계, 개수)
                { _: String, value: Temperature, aggregate: String ->
                    val (sum, count) = aggregate.split(",")
                    val newSum = sum.toDouble() + value.temperature
                    val newCount = count.toInt() + 1
                    "$newSum,$newCount"
                },
                Materialized.`as`<String, String, WindowStore<Bytes, ByteArray>>("state-store")
                    .withKeySerde(Serdes.String())
                    .withValueSerde(Serdes.String())
            )
            .toStream()
            .map { key, value ->
                val window = key.window()
                val (sum, count) = value.split(",").map { it.toDouble() }
                KeyValue.pair(
                    "${key.key()},${count.toInt()} [${window.start()} - ${window.end()}]",
                    temperature {
                        this.id = UUID.randomUUID().toString()
                        this.region = key.key()
                        this.temperature = (sum / count).round1()
                        this.unit = "C"
                        this.eventTime = System.currentTimeMillis()
                    }
                )
            }

        averageStream.to(outputTopic, Produced.with(Serdes.String(), protobufSerde))
        return averageStream
    }

    // 화씨 변환 공식
    private fun fToC(fahrenheit: Double): Double {
        val celsius = (fahrenheit - 32) * 5.0 / 9.0
        return celsius.round1()
    }

    // 소수점 한자리 반올림
    private fun Double.round1(): Double {
        return Math.round(this * 10) / 10.0
    }
}
