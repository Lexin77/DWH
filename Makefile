run:
	docker compose -f compose.yaml up -d --wait
	.venv/bin/python -m scripts.init_raw_data

init:
	python3 -m venv .venv
	.venv/bin/python -m pip install -r requirements.txt

load-raw:
	.venv/bin/python -m scripts.load_raw_layer
