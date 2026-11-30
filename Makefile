ifeq ($(OS),Windows_NT)
PY := .venv/Scripts/python
else
PY := .venv/bin/python
endif

-include .env
export

WEEK ?= 1
W1 := week-1-source-ingestion
W2 := week-2-lakehouse-streaming
W3 := week-3-modeling-orchestration
W4 := week-4-governance-operations
WEEK_DIRS := $(wordlist 1,$(WEEK),$(W1) $(W2) $(W3) $(W4))
WEEK_DIR := $(word $(WEEK),$(W1) $(W2) $(W3) $(W4))
COMPOSE := docker compose --project-directory . --env-file .env $(foreach d,$(WEEK_DIRS),-f $(d)/docker/compose.yml)
TF := terraform -chdir=$(WEEK_DIR)/infra/stack
TF_VARS := -var-file=dev.tfvars $(if $(filter 1,$(WEEK)),-var image_tag=$(IMAGE_TAG))
DBT := cd $(W3)/dbt/ecom && ../../../$(PY) -m dbt.cli.main
SPARK_JOBS := cdc_to_bronze stream_to_bronze silver_cdc silver_clickstream

.PHONY: help venv up down nuke ps logs seed schemas simulate fx bronze silver pipeline compact flink-jobs \
        dbt-deps dbt-build reverse-etl lint fmt test test-integration \
        tf-bootstrap tf-init tf-validate tf-plan tf-apply tf-destroy aws-push-api aws-deploy-web k8s-up k8s-down

help:
	@echo "make up WEEK=n        start the local stack of weeks 1..n (n = 1..4)"
	@echo "make seed schemas     seed the catalog and register the Avro contract"
	@echo "make simulate         generate traffic for ECOM_SIM_DURATION_S seconds"
	@echo "make pipeline         bronze -> silver -> dbt -> reverse ETL (needs WEEK=4 stack)"
	@echo "make tf-plan WEEK=n   plan the AWS stack of week n"

venv:
	python -m venv .venv
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -e $(W1)/apps/shop-api -e $(W1)/apps/simulator -e "$(W2)/pipelines[spark,serving]" \
		-e $(W4)/activation -r requirements-dev.txt

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

nuke:
	$(COMPOSE) down -v

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail 100 $(SERVICE)

seed:
	$(COMPOSE) exec shop-api shop-api seed

schemas:
	$(COMPOSE) exec shop-api shop-api register-schemas

simulate:
	$(COMPOSE) --profile simulate run --rm simulator

fx:
	$(PY) -m pipelines.run fx_rates $(if $(START),--start $(START)) $(if $(END),--end $(END))

$(SPARK_JOBS): export ECOM_KAFKA_BOOTSTRAP := kafka:9092
$(SPARK_JOBS):
	$(PY) -m pipelines.run $@

bronze: cdc_to_bronze stream_to_bronze

silver: silver_cdc silver_clickstream

pipeline: bronze silver dbt-build reverse-etl

compact:
	$(PY) -m pipelines.run compact

flink-jobs:
	$(COMPOSE) exec flink-jobmanager flink run -d -py /opt/pipelines/pipelines/streaming/kpi_job.py -pyfs /opt/pipelines
	$(COMPOSE) exec flink-jobmanager flink run -d -py /opt/pipelines/pipelines/streaming/session_job.py -pyfs /opt/pipelines

dbt-deps dbt-build: export DBT_PROFILES_DIR := .

dbt-deps:
	$(DBT) deps

dbt-build: dbt-deps
	$(DBT) build

reverse-etl:
	$(PY) -m activation.segments_to_postgres

lint:
	$(PY) -m ruff check $(W1) $(W2) $(W3) $(W4)
	$(PY) -m ruff format --check $(W1) $(W2) $(W3) $(W4)
	terraform fmt -check -recursive .

fmt:
	$(PY) -m ruff check --fix $(W1) $(W2) $(W3) $(W4)
	$(PY) -m ruff format $(W1) $(W2) $(W3) $(W4)
	terraform fmt -recursive .

test:
	$(PY) -m pytest

test-integration:
	$(PY) -m pytest -m integration

tf-bootstrap:
	terraform -chdir=$(W1)/infra/bootstrap init
	terraform -chdir=$(W1)/infra/bootstrap apply

tf-init:
	$(TF) init -backend-config="bucket=$(STATE_BUCKET)"

tf-validate:
	$(TF) init -backend=false -input=false
	$(TF) validate

tf-plan:
	$(TF) plan $(TF_VARS) -out=week.tfplan

tf-apply:
	$(TF) apply week.tfplan

tf-destroy:
	$(TF) destroy $(TF_VARS)

aws-push-api:
	$(eval REPO := $(shell terraform -chdir=$(W1)/infra/stack output -raw ecr_repository_url))
	aws ecr get-login-password | docker login --username AWS --password-stdin $(firstword $(subst /, ,$(REPO)))
	docker build -f $(W1)/apps/shop-api/Dockerfile -t $(REPO):$(IMAGE_TAG) .
	docker push $(REPO):$(IMAGE_TAG)

aws-deploy-web: export VITE_API_URL := /api
aws-deploy-web:
	$(eval BUCKET := $(shell terraform -chdir=$(W1)/infra/stack output -raw web_bucket))
	$(eval DIST := $(shell terraform -chdir=$(W1)/infra/stack output -raw cloudfront_distribution_id))
	cd $(W1)/apps/shop-web && npm ci && npm run build
	aws s3 sync $(W1)/apps/shop-web/dist s3://$(BUCKET) --delete
	aws cloudfront create-invalidation --distribution-id $(DIST) --paths "/index.html"

k8s-up:
	kind create cluster --name ecom-dp --config $(W4)/deploy/kind.yaml
	docker build -f $(W1)/apps/shop-api/Dockerfile -t shop-api:local .
	kind load docker-image shop-api:local --name ecom-dp
	helm upgrade --install shop-api $(W4)/deploy/helm/shop-api --wait

k8s-down:
	kind delete cluster --name ecom-dp
