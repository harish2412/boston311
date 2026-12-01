from types import SimpleNamespace
from unittest.mock import patch

import pytest

from pipelines.src import email_alerts as ea

SMTP_TLS = ea.SmtpSettings("smtp.example.com", 587, "bot@example.com", "pw")
SMTP_SSL = ea.SmtpSettings("smtp.example.com", 465, "bot@example.com", "pw")


class TestSmtpSettings:
    def test_defaults(self, monkeypatch):
        for name in ("MONITOR_SMTP_HOST", "MONITOR_SMTP_PORT", "MONITOR_SMTP_USER"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv("MONITOR_SMTP_PASS", raising=False)
        s = ea.smtp_settings()
        assert (s.host, s.port, s.user, s.password) == ("smtp.gmail.com", 587, None, None)
        assert not s.use_ssl

    def test_from_env(self, monkeypatch):
        monkeypatch.setenv("MONITOR_SMTP_HOST", "mail.local")
        monkeypatch.setenv("MONITOR_SMTP_PORT", "465")
        monkeypatch.setenv("MONITOR_SMTP_USER", "u@x")
        monkeypatch.setenv("MONITOR_SMTP_PASS", "secret")
        s = ea.smtp_settings()
        assert (s.host, s.port, s.user, s.password) == ("mail.local", 465, "u@x", "secret")
        assert s.use_ssl


class TestSendEmail:
    def test_starttls_on_587(self):
        with patch.object(ea.smtplib, "SMTP") as smtp, patch.object(ea.smtplib, "SMTP_SSL") as ssl:
            assert ea.send_email("Hi", "<p>x</p>", to=["a@x", "b@x"], smtp=SMTP_TLS)
        ssl.assert_not_called()
        server = smtp.return_value
        server.starttls.assert_called_once()
        server.login.assert_called_once_with("bot@example.com", "pw")
        sender, to, message = server.sendmail.call_args.args
        assert sender == "bot@example.com" and to == ["a@x", "b@x"]
        assert "Subject: Hi" in message and "To: a@x, b@x" in message
        server.quit.assert_called_once()

    def test_ssl_on_465(self):
        with patch.object(ea.smtplib, "SMTP") as smtp, patch.object(ea.smtplib, "SMTP_SSL") as ssl:
            assert ea.send_email("Hi", "x", to=["a@x"], smtp=SMTP_SSL)
        smtp.assert_not_called()
        ssl.return_value.starttls.assert_not_called()
        ssl.return_value.sendmail.assert_called_once()

    def test_no_recipients_skips(self):
        with patch.object(ea.smtplib, "SMTP") as smtp:
            assert not ea.send_email("Hi", "x", to=[], smtp=SMTP_TLS)
        smtp.assert_not_called()

    def test_default_recipients_from_settings(self):
        with (
            patch.object(ea, "recipients", return_value=["ops@x"]),
            patch.object(ea.smtplib, "SMTP") as smtp,
        ):
            assert ea.send_email("Hi", "x", smtp=SMTP_TLS)
        assert smtp.return_value.sendmail.call_args.args[1] == ["ops@x"]

    @pytest.mark.parametrize("user,password", [(None, "pw"), ("u@x", None)])
    def test_missing_credentials_skip(self, user, password):
        with patch.object(ea.smtplib, "SMTP") as smtp:
            sent = ea.send_email("Hi", "x", ["a@x"], ea.SmtpSettings("h", 587, user, password))
        assert not sent
        smtp.assert_not_called()

    def test_send_failure_is_logged_not_raised(self):
        with patch.object(ea.smtplib, "SMTP") as smtp:
            smtp.return_value.login.side_effect = OSError("auth failed")
            assert not ea.send_email("Hi", "x", ["a@x"], SMTP_TLS)
        smtp.return_value.quit.assert_called_once()

    def test_connect_failure_is_logged_not_raised(self):
        with patch.object(ea.smtplib, "SMTP", side_effect=OSError("no route")):
            assert not ea.send_email("Hi", "x", ["a@x"], SMTP_TLS)


def _context(**extra):
    return {
        "dag": SimpleNamespace(dag_id="boston311_daily"),
        "dag_run": SimpleNamespace(run_id="scheduled__2026-12-01", dag_id="boston311_daily"),
        "ts": "2026-12-01T00:00:00+00:00",
        **extra,
    }


class TestCallbacks:
    def test_success_message(self):
        subject, body = ea.success_message(_context())
        assert subject == "DAG Success: boston311_daily"
        assert "scheduled__2026-12-01" in body and "2026-12-01T00:00:00+00:00" in body

    def test_failure_message_escapes_exception(self):
        ti = SimpleNamespace(task_id="merge_to_target", log_url="http://localhost:8080/log?a=1&b=2")
        subject, body = ea.failure_message(_context(ti=ti, exception=ValueError("<bad> & worse")))
        assert subject == "DAG Failure: boston311_daily"
        assert "merge_to_target" in body
        assert "&lt;bad&gt; &amp; worse" in body
        assert 'href="http://localhost:8080/log?a=1&amp;b=2"' in body

    def test_failure_message_with_dag_run_only(self):
        # DAG level callbacks may get a reason instead of an exception and no ti.
        context = {
            "dag_run": SimpleNamespace(run_id="r1", dag_id="boston311_weekly"),
            "reason": "task_failure",
        }
        subject, body = ea.failure_message(context)
        assert subject == "DAG Failure: boston311_weekly"
        assert "task_failure" in body and "View Logs" not in body

    def test_callbacks_send(self):
        with patch.object(ea, "send_email") as send:
            ea.on_dag_success(_context())
            ea.on_dag_failure(_context())
        assert [c.args[0] for c in send.call_args_list] == [
            "DAG Success: boston311_daily",
            "DAG Failure: boston311_daily",
        ]
