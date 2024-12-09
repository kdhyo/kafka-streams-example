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
//            for(i in 1..4) {
//                sendSuwonTemperatureReading(i) // i 값을 전송
//                delay(i * 1000L) // 대기시간: 1초, 2초, 3초, 4초
//            }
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
            this.unit = "C"
            this.eventTime = System.currentTimeMillis()
        }

        val producerRecord = ProducerRecord(topic, message.id, message)
        kafkaTemplate.send(producerRecord)
    }

    fun generateRandomTemperature(): Double {
        val rawValue = Random.nextDouble(22.0, 42.0)
        return Math.round(rawValue * 10) / 10.0
    }
}
