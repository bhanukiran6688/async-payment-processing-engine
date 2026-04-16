from pathlib import Path


PROJECT_TITLE = "Async Payment Processing Engine"
PROJECT_SLUG = "async-event-processing-engine"
BASE_PATH = Path.cwd()

DIRECTORIES = [
    "app",
    "app/api",
    "app/core",
    "app/domain",
    "app/services",
    "app/storage",
    "app/utils",
    "app/workers",
    "data",
    "scripts",
]

FILES = [
    "app/__init__.py",
    "app/api/__init__.py",
    "app/api/routes.py",
    "app/core/__init__.py",
    "app/core/config.py",
    "app/core/logging.py",
    "app/domain/__init__.py",
    "app/domain/enums.py",
    "app/domain/models.py",
    "app/services/__init__.py",
    "app/services/dead_letter.py",
    "app/services/event_producer.py",
    "app/services/idempotency.py",
    "app/services/metrics.py",
    "app/services/processor.py",
    "app/services/retry.py",
    "app/storage/__init__.py",
    "app/storage/database.py",
    "app/storage/repository.py",
    "app/utils/__init__.py",
    "app/utils/clock.py",
    "app/utils/ids.py",
    "app/utils/json_logger.py",
    "app/workers/__init__.py",
    "app/workers/queue_manager.py",
    "app/workers/worker_manager.py",
    "app/main.py",
    "data/.gitkeep",
    "README.md",
    ".env.example",
    ".gitignore",
    "requirements.txt",
]


def ensure_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def ensure_file(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch(exist_ok=True)


def write_readme(path: Path) -> None:
    if not path.exists() or path.stat().st_size == 0:
        path.write_text(
            f"# {PROJECT_TITLE}\n\n"
            "Production-style Python AsyncIO project for asynchronous payment event processing.\n",
            encoding="utf-8",
        )


def main() -> None:
    for directory in DIRECTORIES:
        ensure_directory(BASE_PATH / directory)

    for file_path in FILES:
        ensure_file(BASE_PATH / file_path)

    write_readme(BASE_PATH / "README.md")

    print("Project skeleton created successfully.")
    print(f"Project: {PROJECT_TITLE}")
    print(f"Slug: {PROJECT_SLUG}")
    print(f"Created in: {BASE_PATH}")


if __name__ == "__main__":
    main()