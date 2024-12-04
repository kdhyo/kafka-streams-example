package com.example.temp.producer

import Temperature
import jakarta.annotation.PostConstruct
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import org.apache.kafka.clients.producer.ProducerRecord
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import temperature
import java.util.UUID
import kotlin.random.Random

@SpringBootApplication
class ProducerApplication

fun main(args: Array<String>) {
    runApplication<ProducerApplication>(*args)
}

@Component
class CoroutineTemperatureProducer(
    private val kafkaTemplate: KafkaTemplate<String, Temperature>
) {
    private val topic = "temperature"

    @PostConstruct
    fun start() {
        CoroutineScope(Dispatchers.IO).launch {
            while (true) {
                sendSuwonTemperatureReading()
                delay(1000L)
            }
        }
    }

    private fun sendSuwonTemperatureReading() {
        val message = temperature {
            this.id = UUID.randomUUID().toString()
            this.region = "Suwon"
            this.temperature = generateRandomTemperature()
            this.unit = "F"
            this.eventTime = System.currentTimeMillis()
        }

        val producerRecord = ProducerRecord(topic, message.id, message)
        kafkaTemplate.send(producerRecord)
    }

    fun generateRandomTemperature(): Double {
        val rawValue = Random.nextDouble(71.6, 107.42)
        return Math.round(rawValue * 10) / 10.0
    }
}
