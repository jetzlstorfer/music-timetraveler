.PHONY: install run dev test lint clean

install:
	pip install -r requirements-dev.txt

run:
	flask run --host=0.0.0.0 --port=5000

dev:
	flask run --host=0.0.0.0 --port=5000 --debug

test:
	pytest

lint:
	ruff check .

clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name '*.pyc' -delete 2>/dev/null || true
	rm timetraveler.db
