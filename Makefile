.PHONY: sample test lint download spark

sample:  ## Offline demo on bundled sample data (no network, no Spark)
	PYTHONPATH=src python3 -m nem_lakehouse run-sample

test:  ## Unit tests (pure-Python core + sample pipeline)
	python3 -m pytest -q

lint:  ## Ruff lint
	ruff check src tests dags scripts

download:  ## Example: make download YEAR=2024 MONTHS=1 REGIONS="NSW1 VIC1"
	PYTHONPATH=src python3 -m nem_lakehouse download \
		--year $(YEAR) --months $(MONTHS) --regions $(REGIONS)

spark:  ## PySpark bronze -> silver -> gold (requires Java + pyspark)
	PYTHONPATH=src python3 -m nem_lakehouse run-spark
