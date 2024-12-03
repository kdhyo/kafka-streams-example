package com.example.temp.streams

import Temperature
import io.confluent.kafka.streams.serdes.protobuf.KafkaProtobufSerde
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Produced
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import temperature

@Configuration
class TemperatureStreams {
    private val inputTopic = "temperature"
    private val intermediateTopic = "temperature-celsius"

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
                this.eventTime = System.currentTimeMillis()
            }
        }

        celsiusStream.to(intermediateTopic, Produced.with(Serdes.String(), protobufSerde))
        return celsiusStream
    }

    // 화씨 변환 공식
    private fun fToC(fahrenheit: Double): Double {
        val celsius = (fahrenheit - 32) * 5.0 / 9.0
        return Math.round(celsius * 10) / 10.0
    }
}
