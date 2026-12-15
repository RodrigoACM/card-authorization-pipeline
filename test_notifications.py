"""Email content and delivery, with the SMTP client replaced by a fake."""

import unittest
from unittest import mock

from notifications import Notification, SmtpSettings, build_message, send_notification


def rejected() -> Notification:
    return Notification(
        kind="rejected_load",
        reference_date="2026-04-04",
        batch_id="authorizations-2026-04-04",
        status="rejected",
        action="The batch was not published.",
        details={"Reasons": "approved_zero_amount"},
    )


class NotificationTest(unittest.TestCase):
    def test_body_states_date_batch_status_and_action(self):
        body = rejected().body()
        for expected in (
            "Reference date: 2026-04-04",
            "Batch ID: authorizations-2026-04-04",
            "Status: rejected",
            "Action taken: The batch was not published.",
            "- Reasons: approved_zero_amount",
        ):
            self.assertIn(expected, body)

    def test_subject_names_the_kind_and_batch(self):
        with mock.patch.dict("os.environ", {}, clear=False) as environ:
            environ.pop("AUTH_ENVIRONMENT", None)
            subject = rejected().subject
        self.assertEqual(
            subject,
            "[Card authorizations] Rejected load: authorizations-2026-04-04",
        )

    def test_subject_names_the_environment_when_set(self):
        with mock.patch.dict("os.environ", {"AUTH_ENVIRONMENT": "prod"}):
            self.assertEqual(
                rejected().subject,
                "[Card authorizations · prod] Rejected load: authorizations-2026-04-04",
            )

    def test_unknown_kind_is_refused(self):
        with self.assertRaises(ValueError):
            Notification("unexpected", None, None, "failed", "none")

    def test_settings_come_from_the_environment(self):
        settings = SmtpSettings.from_env({
            "AUTH_SMTP_HOST": "localhost",
            "AUTH_SMTP_PORT": "2525",
            "AUTH_ALERT_TO": "a@example.test, b@example.test",
        })
        self.assertEqual((settings.host, settings.port), ("localhost", 2525))
        self.assertEqual(settings.recipients, ("a@example.test", "b@example.test"))
        defaults = SmtpSettings.from_env({})
        self.assertEqual((defaults.host, defaults.port), ("127.0.0.1", 1025))

    def test_message_headers(self):
        message = build_message(rejected(), SmtpSettings())
        self.assertEqual(message["X-Pipeline-Notification"], "rejected_load")
        self.assertEqual(message["X-Pipeline-Batch-Id"], "authorizations-2026-04-04")
        self.assertEqual(message["To"], "operations@authorizations.test")

    def test_send_uses_the_configured_server(self):
        settings = SmtpSettings(host="smtp.test", port=1025)
        with mock.patch("notifications.smtplib.SMTP") as smtp:
            message = send_notification(rejected(), settings)
        smtp.assert_called_once_with("smtp.test", 1025, timeout=settings.timeout)
        smtp.return_value.__enter__.return_value.send_message.assert_called_once_with(message)


if __name__ == "__main__":
    unittest.main()
