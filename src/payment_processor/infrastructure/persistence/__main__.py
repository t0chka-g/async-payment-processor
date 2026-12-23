"""CLI применения Alembic-миграций"""

from payment_processor.infrastructure.persistence.migrate import main

if __name__ == "__main__":
    main()
