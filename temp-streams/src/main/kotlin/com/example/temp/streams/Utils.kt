package com.example.temp.streams

import Temperature
import temperature
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneId
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter


const val INPUT_TOPIC = "temperature"

fun fTempToCTemp(value: Temperature) = temperature {
    this.id = value.id
    this.region = value.region
    this.temperature = fToC(value.temperature)
    this.unit = "C"
    this.eventTime = value.eventTime
}

// 화씨 변환 공식
fun fToC(fahrenheit: Double): Double {
    val celsius = (fahrenheit - 32) * 5.0 / 9.0
    return celsius.round1()
}

// 소수점 한자리 반올림
fun Double.round1(): Double {
    return Math.round(this * 10) / 10.0
}

val FORMATTER: DateTimeFormatter = DateTimeFormatter.ofPattern("HH:mm:ss")
    .withZone(ZoneId.of("Asia/Seoul"))

fun DateTimeFormatter.formatKor(time: Long): String {
    return this.format(LocalDateTime.ofInstant(Instant.ofEpochMilli(time), ZoneOffset.UTC).plusHours(9))
}
