# Kafka-streams

**Цель:** Написать приложение на Kafka Streams DSL

**Инструменты:** Kafka Streams + Kafka Connect Datagen



## Что в проекте
Внутри — генератор событий (datagen), схемы Avro и приложение на Kafka Streams, которое считает выручку.
- `docker-compose.yml` — инфраструктура: Kafka, Zookeeper, Schema Registry, Kafka Connect, Kafdrop (UI для просмотра топиков)
- `schemas/` — Avro-схемы (`product.avsc`, `purchase.avsc`)
- `src/main/java/.../RevenueAlertApp.java` — приложение на Kafka Streams
- `start-datagen.ps1` / `stop-datagen.ps1` — скрипты запуска/остановки генератора данных
- `pom.xml` — зависимости Maven

## Как запустить

### Требования:
- Docker 
- Java 17+
- Maven 3.9+


### Шаги: 
1. Поднять инфраструктуру:
```bash
docker compose up -d
```
2. Проверить, что всё поднялось:
```bash
docker ps
```
3. Запустить генератор данных

```bash
.\start-dategen.ps1
```
4. Запустить приложение через IDE - Run 'RevenueAlertApp' *Shift+F10*

## Как остановить

Оставка генерации сообщений
```bash
.\stop-datagen.ps1
```
Остановить контейнеры 
```bash
docker compose down
```

