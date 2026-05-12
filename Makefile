COMPOSE_FILE := docker-compose.kafka.yml

.PHONY: kafka-up kafka-down kafka-logs kafka-ps kafka-reset

kafka-up:
	docker compose -f $(COMPOSE_FILE) up -d

kafka-down:
	docker compose -f $(COMPOSE_FILE) down

kafka-logs:
	docker compose -f $(COMPOSE_FILE) logs -f kafka

kafka-ps:
	docker compose -f $(COMPOSE_FILE) ps

kafka-reset:
	docker compose -f $(COMPOSE_FILE) down -v
