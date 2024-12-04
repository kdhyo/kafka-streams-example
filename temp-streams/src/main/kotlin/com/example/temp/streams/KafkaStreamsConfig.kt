package com.example.temp.streams

import AverageAggregateOuterClass.AverageAggregate
import Temperature
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG
import io.confluent.kafka.streams.serdes.protobuf.KafkaProtobufSerde
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsConfig
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.annotation.EnableKafkaStreams
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration
import org.springframework.kafka.config.KafkaStreamsConfiguration
import org.springframework.kafka.config.StreamsBuilderFactoryBean
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer

@Configuration
@EnableKafkaStreams
class KafkaStreamsConfig {
    @Bean(name = [KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME])
    fun kStreamsConfigs(): KafkaStreamsConfiguration {
        return KafkaStreamsConfiguration(streamsProperties())
    }

    private fun streamsProperties(): Map<String, Any> {
        return mapOf(
            StreamsConfig.APPLICATION_ID_CONFIG to "testStreams",
            StreamsConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:10001, localhost:10002, localhost:10000",
            StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG to Serdes.String()::class.java,
            StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG to KafkaProtobufSerde::class.java,
            SCHEMA_REGISTRY_URL_CONFIG to "http://localhost:8081",
            "specific.protobuf.value.type" to Temperature::class.java
        )
    }

    @Bean
    fun temperatureProtobufSerde(): KafkaProtobufSerde<Temperature> {
        val serdeConfig = mapOf(SCHEMA_REGISTRY_URL_CONFIG to "http://localhost:8081")
        return KafkaProtobufSerde<Temperature>().apply {
            configure(serdeConfig, false)
        }
    }

    @Bean
    fun averageAggregateProtobufSerde(): KafkaProtobufSerde<AverageAggregate> {
        val serdeConfig = mapOf(SCHEMA_REGISTRY_URL_CONFIG to "http://localhost:8081")
        return KafkaProtobufSerde<AverageAggregate>().apply {
            configure(serdeConfig, false)
        }
    }

    @Bean
    fun configurer(): StreamsBuilderFactoryBeanConfigurer {
        return StreamsBuilderFactoryBeanConfigurer { fb: StreamsBuilderFactoryBean ->
            fb.setStateListener { newState: KafkaStreams.State, oldState: KafkaStreams.State ->
                println("State transition from $oldState to $newState")
            }
        }
    }
}
