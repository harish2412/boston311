"""Email alerts for pipeline runs.

DAGs use `on_dag_success` and `on_dag_failure` as DAG level callbacks; other
code calls `send_email` directly (the weekly duplicate guard does).

Recipients come from B311_ALERT_TO (comma separated, via common/config.py).
SMTP settings are read here from the environment so the password never
appears in `python -m common.config` output:

    MONITOR_SMTP_HOST   default smtp.gmail.com
    MONITOR_SMTP_PORT   default 587 (STARTTLS); 465 uses SSL
    MONITOR_SMTP_USER   sender address and login
    MONITOR_SMTP_PASS   password (a Gmail app password)

Sending never raises: a broken mail setup is logged and must not fail a DAG.
"""

from __future__ import annotations

import html
import os
import smtplib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Any

from common.config import get_settings
from common.log import get_logger

logger = get_logger(__name__)

SMTP_TIMEOUT_S = 30


@dataclass(frozen=True)
class SmtpSettings:
    host: str
    port: int
    user: str | None
    password: str | None

    @property
    def use_ssl(self) -> bool:
        return self.port == 465


def smtp_settings() -> SmtpSettings:
    port = os.getenv("MONITOR_SMTP_PORT", "").strip() or "587"
    return SmtpSettings(
        host=os.getenv("MONITOR_SMTP_HOST", "").strip() or "smtp.gmail.com",
        port=int(port),
        user=os.getenv("MONITOR_SMTP_USER", "").strip() or None,
        password=os.getenv("MONITOR_SMTP_PASS") or None,
    )


def recipients() -> list[str]:
    return list(get_settings().alerts.alert_to)


def send_email(
    subject: str,
    body_html: str,
    to: Sequence[str] | None = None,
    smtp: SmtpSettings | None = None,
) -> bool:
    """Send an HTML email. Returns True if it was sent, False otherwise."""
    to = list(to) if to is not None else recipients()
    if not to:
        logger.warning("No alert recipients (B311_ALERT_TO is empty); not sending %r", subject)
        return False
    smtp = smtp or smtp_settings()
    if not smtp.user or not smtp.password:
        logger.warning("MONITOR_SMTP_USER or MONITOR_SMTP_PASS not set; not sending %r", subject)
        return False

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = smtp.user
    msg["To"] = ", ".join(to)
    msg.attach(MIMEText(body_html, "html"))

    try:
        if smtp.use_ssl:
            server = smtplib.SMTP_SSL(smtp.host, smtp.port, timeout=SMTP_TIMEOUT_S)
        else:
            server = smtplib.SMTP(smtp.host, smtp.port, timeout=SMTP_TIMEOUT_S)
            server.starttls()
        try:
            server.login(smtp.user, smtp.password)
            server.sendmail(smtp.user, to, msg.as_string())
        finally:
            server.quit()
    except Exception:
        logger.exception("Failed to send email %r", subject)
        return False
    logger.info("Email %r sent to %s", subject, to)
    return True


# --------------------------------------------------------------------------- #
# DAG callbacks
# --------------------------------------------------------------------------- #


def _dag_id(context: Mapping[str, Any]) -> str:
    dag = context.get("dag")
    if dag is not None:
        return dag.dag_id
    dag_run = context.get("dag_run")
    return getattr(dag_run, "dag_id", "") or "unknown"


def _row(label: str, value: Any) -> str:
    return f"<p><b>{label}:</b> {html.escape(str(value or ''))}</p>"


def success_message(context: Mapping[str, Any]) -> tuple[str, str]:
    dag_id = _dag_id(context)
    dag_run = context.get("dag_run")
    body = "\n".join(
        [
            "<h3>DAG Succeeded</h3>",
            _row("DAG", dag_id),
            _row("Run ID", getattr(dag_run, "run_id", "")),
            _row("Execution Time", context.get("ts")),
        ]
    )
    return f"DAG Success: {dag_id}", body


def failure_message(context: Mapping[str, Any]) -> tuple[str, str]:
    dag_id = _dag_id(context)
    dag_run = context.get("dag_run")
    ti = context.get("ti")
    log_url = getattr(ti, "log_url", "") if ti else ""
    exc = context.get("exception") or context.get("reason") or ""
    parts = [
        "<h3>DAG Failed</h3>",
        _row("DAG", dag_id),
        _row("Run ID", getattr(dag_run, "run_id", "")),
        _row("Task", getattr(ti, "task_id", "")),
        _row("Execution Time", context.get("ts")),
        f"<p><b>Exception:</b></p><pre>{html.escape(str(exc))}</pre>",
    ]
    if log_url:
        parts.append(f'<p><a href="{html.escape(log_url, quote=True)}">View Logs</a></p>')
    return f"DAG Failure: {dag_id}", "\n".join(parts)


def on_dag_success(context: Mapping[str, Any]) -> None:
    send_email(*success_message(context))


def on_dag_failure(context: Mapping[str, Any]) -> None:
    send_email(*failure_message(context))
