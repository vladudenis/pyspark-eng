.PHONY: install lint notebook

install:
	python -m pip install -r requirements.txt

lint:
	python -m ruff check .
	python -m ruff format --check .

notebook:
	python -m jupyter lab
