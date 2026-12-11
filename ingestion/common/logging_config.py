import logging


def configure_logging() -> None:
    """Configure root logging with a concise timestamped format."""
    logging.basicConfig(
        level=logging.INFO,
        force=True,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
