"""Structured logs: one line for each event, as key=value pairs on standard error."""

import json
import logging
import time

logger = logging.getLogger("largest_banks")


def event(name: str, level: int = logging.INFO, **fields: object) -> None:
    logger.log(level, name, extra={"fields": fields})


class KeyValueFormatter(logging.Formatter):
    converter = staticmethod(time.gmtime)  # UTC

    def format(self, record: logging.LogRecord) -> str:
        fields = {
            "time": self.formatTime(record, "%Y-%m-%dT%H:%M:%SZ"),
            "level": record.levelname.lower(),
            "event": record.getMessage(),
            **getattr(record, "fields", {}),
        }
        return " ".join(f"{key}={_quoted(value)}" for key, value in fields.items())


def _quoted(value: object) -> str:
    text = str(value)
    needs_quotes = text == "" or any(character in text for character in ' ="\n')
    return json.dumps(text, ensure_ascii=False) if needs_quotes else text


def configure() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(KeyValueFormatter())
    logger.handlers = [handler]
    logger.setLevel(logging.INFO)
