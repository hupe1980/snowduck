image_name := "snowduck"
container_name := "snowduck-container"

# List available commands
default:
    @just --list

# Install the locked project and development dependencies
install:
    uv sync --locked

# Update dependencies
update:
    uv lock --upgrade

# Add a new dependency
add package:
    uv add {{quote(package)}}

# Add a new dev dependency
add-dev package:
    uv add --dev {{quote(package)}}

# Run all quality checks
check: lint format-check mypy test

# Run all tests
test:
    uv run --locked pytest -q tests/

# Run tests with coverage
test-cov:
    uv run --locked pytest --cov=snowduck --cov-report=html --cov-report=term tests/

# Run tests in parallel
test-parallel:
    uv run --locked --with pytest-xdist pytest -n auto tests/

# Run a file relative to tests/
test-file file:
    uv run --locked pytest -sv tests/{{quote(file)}}

# Run tests matching a pattern
test-match pattern:
    uv run --locked pytest -k {{quote(pattern)}} tests/

# Check lint without changing files
lint:
    uv run --locked ruff check --no-fix .

# Apply available lint fixes
lint-fix:
    uv run --locked ruff check --fix .

# Check formatting
format-check:
    uv run --locked ruff format --check .

# Format code
format:
    uv run --locked ruff format .

# Run mypy for type checking
mypy:
    uv run --locked mypy --strict snowduck

# Time cold and repeated operations with checked results
bench:
    uv run --locked python scripts/benchmark.py

# Compare local SQL rewrites with upstream sqlglot
audit-upstream:
    uv run --locked python scripts/audit_upstream.py

# Run the development server with live reload
serve:
    uv run --locked uvicorn snowduck.server:app --reload --host 127.0.0.1 --port 8000

# Run a single server process so requests share session state
serve-prod:
    uv run --locked snowduck --host 127.0.0.1 --port 8000

# Build Docker image
docker-build:
    docker build --tag {{image_name}} .

# Run Docker container
docker-run:
    docker run --rm -it -p 127.0.0.1:8000:8000 --name {{container_name}} {{image_name}}

# Stop and remove the running container
docker-stop:
    -docker stop {{container_name}}
    -docker rm {{container_name}}

# Remove the local SnowDuck image
docker-clean:
    docker image rm {{image_name}}

# Rebuild and restart the container
docker-rebuild: docker-stop docker-build docker-run

# Clear project caches and coverage reports
clean:
    find snowduck tests scripts -type d -name __pycache__ -prune -exec rm -rf {} +
    find snowduck tests scripts -type f \( -name '*.pyc' -o -name '*.pyo' \) -delete
    rm -rf .pytest_cache .ruff_cache .mypy_cache htmlcov .coverage coverage.xml

# Show project statistics
stats:
    @echo "Lines of code (Python):"
    @find snowduck -name "*.py" | xargs wc -l | tail -1
    @echo "Test files:"
    @find tests -name "test_*.py" | wc -l
    @uv run --locked pytest --collect-only -q tests/ | tail -1

# Check links, render the documentation and run the published examples
docs:
    zola --root site check --skip-external-links
    zola --root site build
    uv run --locked python scripts/check_site.py

# Preview the documentation locally
docs-serve:
    zola --root site serve

# Initialize pre-commit hooks
init-hooks:
    @printf '%s\n' '#!/bin/sh' 'exec just lint format-check mypy' > .git/hooks/pre-commit
    @chmod +x .git/hooks/pre-commit
    @echo "Pre-commit hook installed!"
