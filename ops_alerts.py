"""Optional, rate-limited webhook alerts for application errors."""
from __future__ import annotations
import logging, queue, re, threading, time
import requests

_SECRET_VALUE = re.compile(
    r"(?i)\b(api[_-]?key|secret|password|token|authorization)\b(\s*[:=]\s*)([^\s,&;]+)"
)
_QUERY_SECRET = re.compile(r"(?i)([?&](?:signature|api_key|apikey|token|secret)=)[^&\s]+")


def sanitize_alert_message(message: str) -> str:
    value = _SECRET_VALUE.sub(r"\1\2[REDACTED]", str(message))
    value = _QUERY_SECRET.sub(r"\1[REDACTED]", value)
    return value[:400]


class WebhookAlertHandler(logging.Handler):
    """Send minimal ERROR summaries asynchronously; never send tracebacks or request headers."""
    def __init__(self, webhook_url: str, minimum_interval_seconds: int = 60):
        super().__init__(level=logging.ERROR)
        self.webhook_url = str(webhook_url or "").strip()
        self.minimum_interval_seconds = max(10, int(minimum_interval_seconds))
        self.events = queue.Queue(maxsize=25)
        self._last_sent = 0.0
        self._worker = None
        if self.webhook_url:
            self._worker = threading.Thread(target=self._run, name="ops-alert-webhook", daemon=True)
            self._worker.start()

    def emit(self, record):
        if not self.webhook_url:
            return
        try:
            message = sanitize_alert_message(record.getMessage())
            payload = {"event": "application_error", "text": record.name + ": " + message,
                       "content": record.name + ": " + message}
            self.events.put_nowait(payload)
        except queue.Full:
            return
        except Exception:
            self.handleError(record)

    def _run(self):
        while True:
            payload = self.events.get()
            try:
                now = time.monotonic()
                if now - self._last_sent < self.minimum_interval_seconds:
                    continue
                response = requests.post(self.webhook_url, json=payload, timeout=3)
                response.raise_for_status()
                self._last_sent = time.monotonic()
            except Exception:
                # Avoid recursive logging or leaking webhook response bodies/secrets.
                pass
            finally:
                self.events.task_done()
