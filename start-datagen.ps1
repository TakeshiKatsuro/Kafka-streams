# Генератор продуктов
$products = @{
    name = "datagen-products"
    config = @{
        "connector.class" = "io.confluent.kafka.connect.datagen.DatagenConnector"
        "kafka.topic" = "products"
        "key.converter" = "org.apache.kafka.connect.storage.StringConverter"
        "value.converter" = "io.confluent.connect.avro.AvroConverter"
        "value.converter.schema.registry.url" = "http://schema-registry:8081"
        "max.interval" = "1000"
        "iterations" = "1000000"
        "tasks.max" = "1"
        "schema.filename" = "/tmp/schemas/product.avsc"
        "schema.keyfield" = "id"
    }
}

Invoke-RestMethod -Uri http://localhost:8083/connectors -Method Post -ContentType "application/json" -Body ($products | ConvertTo-Json -Depth 10)

# Генератор покупок
$purchases = @{
    name = "datagen-purchases"
    config = @{
        "connector.class" = "io.confluent.kafka.connect.datagen.DatagenConnector"
        "kafka.topic" = "purchases"
        "key.converter" = "org.apache.kafka.connect.storage.StringConverter"
        "value.converter" = "io.confluent.connect.avro.AvroConverter"
        "value.converter.schema.registry.url" = "http://schema-registry:8081"
        "max.interval" = "100"
        "iterations" = "1000000"
        "tasks.max" = "1"
        "schema.filename" = "/tmp/schemas/purchase.avsc"
        "schema.keyfield" = "id"
    }
}

Invoke-RestMethod -Uri http://localhost:8083/connectors -Method Post -ContentType "application/json" -Body ($purchases | ConvertTo-Json -Depth 10)