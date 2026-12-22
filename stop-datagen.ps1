# Остановка генераторов

Invoke-RestMethod -Uri http://localhost:8083/connectors/datagen-products -Method Delete
Invoke-RestMethod -Uri http://localhost:8083/connectors/datagen-purchases -Method Delete