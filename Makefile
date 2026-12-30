export DOCKER_UID := $(shell id -u)
export DOCKER_GID := $(shell id -g)

.DEFAULT_GOAL := test

test:
	docker compose build test
	docker compose run --rm test; rc=$$?; docker compose down --rmi local; exit $$rc

.PHONY: test
