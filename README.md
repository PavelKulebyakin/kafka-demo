# Обработка транзакций с Kafka

Простой пример использования Apache Kafka для обработки транзакций с применением Spring Boot.

## Предварительные требования
*	Установленные Docker и Docker Compose
*	Java 21+ (для локальной разработки при необходимости)
*	Git

## Технологический стек
*	Java 21
*	Spring Boot 4.0.0

## Начало работы

1.	Клонируйте репозиторий

```bash
git clone https://github.com/PavelKulebyakin/kafka-demo.git
cd kafka-demo
```

2.	Соберите приложение

```bash
gradlew clean build
```

3.	Запустите приложение и необходимые сервисы

```bash
docker-compose up -d
```

Будут запущены:
*	Kafka broker (включая KRaft)
*	Kafka UI (консоль управления)
*	Приложение-пример
