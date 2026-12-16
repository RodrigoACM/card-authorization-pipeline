"""Pipeline emails, sent to a local test SMTP server with a capture inbox.

Every message states the reference date, the batch ID, the status, and the
action taken, as the business rules require. The SMTP server is local and
unauthenticated, such as Mailpit on 127.0.0.1:1025.

Settings: ``AUTH_SMTP_HOST`` (127.0.0.1), ``AUTH_SMTP_PORT`` (1025),
``AUTH_ALERT_FROM`` and ``AUTH_ALERT_TO`` (comma-separated).
``AUTH_ENVIRONMENT`` (for example ``prod``) is added to the subject, so the
shared inbox tells production apart from development.
"""

from dataclasses import dataclass, field
from email.message import EmailMessage
import os
import smtplib

SUBJECT_PREFIX = "[Card authorizations]"
DEFAULT_SENDER = "pipeline@authorizations.test"
DEFAULT_RECIPIENT = "operations@authorizations.test"

# Kinds from the business rules. Pending review and published anomalies
# belong to later stages and reuse this module.
KINDS = {
    "rejected_load": "Rejected load",
    "permanent_failure": "Permanent failure",
    "late_or_incomplete": "Late or incomplete batch",
    "pending_review": "Pending review",
    "anomaly_published": "Operational anomaly published",
    "deploy_failed": "Deployment failed",
}


def subject_prefix(environ=os.environ) -> str:
    environment = environ.get("AUTH_ENVIRONMENT", "").strip()
    return f"{SUBJECT_PREFIX[:-1]} · {environment}]" if environment else SUBJECT_PREFIX


@dataclass(frozen=True)
class SmtpSettings:
    host: str = "127.0.0.1"
    port: int = 1025
    sender: str = DEFAULT_SENDER
    recipients: tuple[str, ...] = (DEFAULT_RECIPIENT,)
    timeout: float = 10.0

    @classmethod
    def from_env(cls, environ=os.environ) -> "SmtpSettings":
        recipients = environ.get("AUTH_ALERT_TO", DEFAULT_RECIPIENT)
        return cls(
            host=environ.get("AUTH_SMTP_HOST", cls.host),
            port=int(environ.get("AUTH_SMTP_PORT", cls.port)),
            sender=environ.get("AUTH_ALERT_FROM", DEFAULT_SENDER),
            recipients=tuple(r.strip() for r in recipients.split(",") if r.strip()),
        )


@dataclass(frozen=True)
class Notification:
    kind: str
    reference_date: str | None
    batch_id: str | None
    status: str
    action: str
    details: dict[str, object] = field(default_factory=dict)

    def __post_init__(self):
        if self.kind not in KINDS:
            raise ValueError(f"Unknown notification kind: {self.kind!r}")

    @property
    def subject(self) -> str:
        about = self.batch_id or self.reference_date or self.details.get("Environment") or self.status
        return f"{subject_prefix()} {KINDS[self.kind]}: {about}"

    def body(self) -> str:
        lines = [KINDS[self.kind], ""]
        if self.reference_date or self.batch_id:
            lines += [
                f"Reference date: {self.reference_date or 'unknown'}",
                f"Batch ID: {self.batch_id or 'unknown'}",
            ]
        lines += [
            f"Status: {self.status}",
            f"Action taken: {self.action}",
        ]
        if self.details:
            lines += ["", "Details:"]
            lines += [f"- {key}: {value}" for key, value in self.details.items()]
        lines += ["", "All data in this pipeline is fictional."]
        return "\n".join(lines) + "\n"


def build_message(notification: Notification, settings: SmtpSettings) -> EmailMessage:
    message = EmailMessage()
    message["Subject"] = notification.subject
    message["From"] = settings.sender
    message["To"] = ", ".join(settings.recipients)
    message["X-Pipeline-Notification"] = notification.kind
    if notification.batch_id:
        message["X-Pipeline-Batch-Id"] = notification.batch_id
    message.set_content(notification.body())
    return message


def send_notification(notification: Notification, settings: SmtpSettings | None = None) -> EmailMessage:
    """Send the email and return it. Raises OSError or SMTPException on failure."""
    settings = settings or SmtpSettings.from_env()
    message = build_message(notification, settings)
    with smtplib.SMTP(settings.host, settings.port, timeout=settings.timeout) as smtp:
        smtp.send_message(message)
    return message
