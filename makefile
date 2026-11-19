# =============================================================================
# Helper targets (Git Bash / WSL / Linux / macOS with `make`).
# On Windows PowerShell without make, use:  .\scripts\setup.ps1 <command>
# =============================================================================
include .env
export

NETWORK ?= $(ELT_DOCKER_NETWORK)
MYSQL    = docker exec -i $(CONTAINER_NAME_MYSQL) mysql -u"$(MYSQL_ROOT_USER)" -p"$(MYSQL_ROOT_PASSWORD)"

.PHONY: help network mysql_start mysql_check mysql_setup up down restart logs psql parse test reset_warehouse

help:
	@echo "network       create elt_mysql_net + attach the existing $(CONTAINER_NAME_MYSQL)"
	@echo "mysql_start   start the existing MySQL container"
	@echo "mysql_check   show row counts of the olist tables"
	@echo "mysql_setup   (re)create + load the olist database from ./dataset"
	@echo "up / down     astro dev start / stop"
	@echo "psql          open psql on the warehouse"
	@echo "parse / test  astro dev parse / astro dev pytest"

# ---------------------------------------------------------------- network ---
network:
	-docker network create $(NETWORK)
	-docker network connect $(NETWORK) $(CONTAINER_NAME_MYSQL)
	@docker inspect $(CONTAINER_NAME_MYSQL) --format '{{range $$k,$$v := .NetworkSettings.Networks}}{{$$k}} {{end}}'

# ------------------------------------------------------------------ MySQL ---
mysql_start:
	docker start $(CONTAINER_NAME_MYSQL)

mysql_check:
	$(MYSQL) $(MYSQL_DATABASE) -e "SELECT 'customers',COUNT(*) FROM customers UNION ALL SELECT 'orders',COUNT(*) FROM orders UNION ALL SELECT 'order_items',COUNT(*) FROM order_items UNION ALL SELECT 'geolocation',COUNT(*) FROM geolocation;"

mysql_setup:
	$(MYSQL) -e "SET GLOBAL local_infile = 1; DROP DATABASE IF EXISTS $(MYSQL_DATABASE); CREATE DATABASE $(MYSQL_DATABASE);"
	docker exec -i $(CONTAINER_NAME_MYSQL) mkdir -p /tmp/dataset /tmp/load_dataset
	docker cp ./dataset/. $(CONTAINER_NAME_MYSQL):/tmp/dataset
	docker cp ./load_dataset_into_mysql/. $(CONTAINER_NAME_MYSQL):/tmp/load_dataset
	docker exec -i $(CONTAINER_NAME_MYSQL) mysql --local_infile=1 -u"$(MYSQL_ROOT_USER)" -p"$(MYSQL_ROOT_PASSWORD)" $(MYSQL_DATABASE) -e "source /tmp/load_dataset/olist.sql"
	docker exec -i $(CONTAINER_NAME_MYSQL) mysql --local_infile=1 -u"$(MYSQL_ROOT_USER)" -p"$(MYSQL_ROOT_PASSWORD)" $(MYSQL_DATABASE) -e "source /tmp/load_dataset/load_data.sql"
	$(MAKE) mysql_check

# ---------------------------------------------------------------- Airflow ---
up: network
	astro dev start

down:
	astro dev stop

restart:
	astro dev restart

logs:
	astro dev logs -f

parse:
	astro dev parse

test:
	astro dev pytest

# -------------------------------------------------------------- warehouse ---
psql:
	docker exec -it de_psql psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)

reset_warehouse:
	docker exec -i de_psql psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -c "DROP SCHEMA IF EXISTS staging CASCADE; DROP SCHEMA IF EXISTS warehouse CASCADE; DROP SCHEMA IF EXISTS audit CASCADE;"
