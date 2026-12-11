.PHONY: up down logs scale demo samples test lint dev-api dev-worker dev-ui clean

up:            ## build and start everything (UI on :3000, API on :8000)
	docker compose up --build -d
	@echo "UI:  http://localhost:3000"
	@echo "API: http://localhost:8000/docs"

down:          ## stop everything (keeps volumes)
	docker compose down

logs:          ## follow API and worker logs
	docker compose logs -f api worker

scale:         ## run 4 workers: make scale N=4
	docker compose up -d --scale worker=$${N:-4}

demo:          ## curl walkthrough against the running stack
	./scripts/demo.sh

samples:       ## regenerate the edge-case sample PDFs
	cd backend && python scripts/make_samples.py ../samples

test:          ## backend test suite (needs redis-server on PATH, or TEST_REDIS_URL)
	cd backend && python -m pytest -q

test-docker:   ## run the test suite inside the backend image
	docker build --target test -t docproc-test ./backend && docker run --rm docproc-test

lint:
	cd backend && ruff check app tests --select E,F,W,B,I --line-length 120 --ignore B008,E501
	cd frontend && npx tsc -b --noEmit

dev-api:       ## local API without Docker (needs Redis on localhost:6379)
	cd backend && STORAGE_DIR=../.data/uploads LOG_FORMAT=console uvicorn app.main:app --reload --port 8000

dev-worker:
	cd backend && STORAGE_DIR=../.data/uploads LOG_FORMAT=console python -m app.worker.main

dev-ui:
	cd frontend && npm run dev

clean:         ## stop and delete volumes (all queued jobs and results)
	docker compose down -v
