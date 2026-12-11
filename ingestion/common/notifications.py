import json
import logging
import urllib.request

logger = logging.getLogger(__name__)


def notify_slack(message: str, webhook_url: str) -> None:
    """Send a best-effort Slack webhook notification."""
    payload = json.dumps({"text": message}).encode("utf-8")
    request = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=10):
            pass
    except Exception as exc:
        logger.warning("Failed to send Slack notification: %s", exc)
