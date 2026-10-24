DC = docker compose

.PHONY: up ingest tick demo status psql test down

up:
	$(DC) up -d --build mock-api warehouse

ingest:
	$(DC) run --rm ingest

tick:                ## an hour passes on the source: updates, new contacts, new events, a new column
	curl -s -X POST localhost:8000/_admin/tick; echo

demo: up ingest tick ingest status

status:
	$(DC) run --rm ingest status pipelines/crm.yaml
	$(DC) exec warehouse psql -U wh -c "select stream, status, records, requests, retries, columns_added from raw_crm._ingest_runs order by started_at"

psql:
	$(DC) exec warehouse psql -U wh

test:
	$(DC) build ingest && $(DC) run --rm tests

down:
	$(DC) down -v
