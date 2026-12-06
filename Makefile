.PHONY: up down reset test logs kill-worker

up: ; docker compose up --build -d
down: ; docker compose down
reset: ; docker compose down -v
test: ; docker compose run --rm --build tests
logs: ; docker compose logs -f api worker
kill-worker: ; docker kill -s SIGKILL scheduler-worker-2
