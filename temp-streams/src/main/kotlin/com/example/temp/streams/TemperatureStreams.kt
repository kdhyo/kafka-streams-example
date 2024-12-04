package com.example.temp.streams

import AverageAggregateOuterClass.AverageAggregate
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
import org.apache.kafka.streams.kstream.TimeWindows
import org.apache.kafka.streams.state.WindowStore
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import temperature
import java.time.Duration
import java.time.Instant

@Configuration
class TemperatureStreams(
    private val kafkaProtobufSerde: KafkaProtobufSerde<Temperature>,
    private val averageAggregateProtobufSerde: KafkaProtobufSerde<AverageAggregate>
) {
    private val inputTopic = "temperature"
    private val intermediateTopic = "temperature-celsius"
    private val outputTopic = "temperature-average"

    @Bean
    fun processFToC(
        builder: StreamsBuilder,
        protobufSerde: KafkaProtobufSerde<Temperature>
    ): KStream<String, Temperature> {
        val stream: KStream<String, Temperature> = builder.stream(inputTopic)

        val celsiusStream: KStream<String, Temperature> = stream.mapValues { value ->
            val celsius = fToC(value.temperature)
            temperature {
                this.id = value.id
                this.region = value.region
                this.temperature = celsius
                this.unit = "C"
                this.eventTime = System.currentTimeMillis()
            }
        }

        celsiusStream.to(intermediateTopic, Produced.with(Serdes.String(), protobufSerde))
        return celsiusStream
    }

    @Bean
    fun processAverage(
        builder: StreamsBuilder,
        protobufSerde: KafkaProtobufSerde<AverageAggregate>
    ): KStream<String, String> {
        // 1. 섭씨 데이터 읽기
        val stream: KStream<String, Temperature> = builder.stream(intermediateTopic)

        // 4. 10초 동안 화씨 값 평균 계산
        val averageStream: KStream<String, String> = stream
            .selectKey { _, value -> value.region }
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
                Materialized.`as`<String?, String?, WindowStore<Bytes, ByteArray>?>("state-store")
                    .withKeySerde(Serdes.String())
                    .withValueSerde(Serdes.String())
            )
            .toStream()
            .map { key, value ->
                val window = key.window()
                val (sum, count) = value.split(",").map { it.toDouble() }
                KeyValue.pair(
                    "${key.key()} [${window.start()} - ${window.end()}]",
                    "${sum / count}, count: ${count.toInt()}"
                )
            }

        averageStream.to(outputTopic, Produced.with(Serdes.String(), Serdes.String()))
        return averageStream
    }

    // 화씨 변환 공식
    private fun fToC(fahrenheit: Double): Double {
        val celsius = (fahrenheit - 32) * 5.0 / 9.0
        return Math.round(celsius * 10) / 10.0
    }
}
