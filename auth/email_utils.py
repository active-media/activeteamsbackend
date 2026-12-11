import os
import smtplib
import threading
import time
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

from dotenv import load_dotenv
import requests

# Load .env file
env_path = Path(__file__).parent.parent / ".env"
load_dotenv(dotenv_path=env_path)

# Gmail remains in use for password-reset emails.
GMAIL_USER = os.getenv("GMAIL_USER", "your-email@gmail.com")  # CHANGE THIS to your email
GMAIL_APP_PASSWORD = os.getenv("GMAIL_APP_PASSWORD")
FROM_EMAIL = GMAIL_USER
FROM_NAME = "Active Teams"
EMAILJS_SEND_URL = "https://api.emailjs.com/api/v1.0/email/send"
EMAILJS_MIN_INTERVAL_SECONDS = 1.0
_emailjs_rate_lock = threading.Lock()
_emailjs_last_request_at = 0.0

print(f" Reset-email Gmail User: {GMAIL_USER}")
print(f" Reset-email Gmail App Password configured: {' YES' if GMAIL_APP_PASSWORD else ' NO'}")


def send_report_email(
    to_email: str,
    report_link: str,
    report_name: str = "Scheduled report",
    next_run: str = "Not available",
) -> bool:
    """Send a scheduled-report link through the configured EmailJS template."""
    required = {
        "EMAILJS_SERVICE_ID": (os.getenv("EMAILJS_SERVICE_ID") or "").strip(),
        "EMAILJS_TEMPLATE_ID": (os.getenv("EMAILJS_TEMPLATE_ID") or "").strip(),
        "EMAILJS_PUBLIC_KEY": (os.getenv("EMAILJS_PUBLIC_KEY") or "").strip(),
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        raise RuntimeError(f"EmailJS is not configured; missing {', '.join(missing)}")
    if not to_email or not report_link:
        raise ValueError("A recipient and report link are required")

    payload: dict[str, object] = {
        "service_id": required["EMAILJS_SERVICE_ID"],
        "template_id": required["EMAILJS_TEMPLATE_ID"],
        "user_id": required["EMAILJS_PUBLIC_KEY"],
        "template_params": {
            "to_email": to_email,
            "report_link": report_link,
            "report_name": report_name,
            "next_run": next_run,
        },
    }
    private_key = os.getenv("EMAILJS_PRIVATE_KEY")
    if private_key:
        payload["accessToken"] = private_key

    global _emailjs_last_request_at
    with _emailjs_rate_lock:
        wait = EMAILJS_MIN_INTERVAL_SECONDS - (time.monotonic() - _emailjs_last_request_at)
        if wait > 0:
            time.sleep(wait)
        _emailjs_last_request_at = time.monotonic()
        response = requests.post(EMAILJS_SEND_URL, json=payload, timeout=30)

    if not 200 <= response.status_code < 300:
        detail = (response.text or "").strip()[:500]
        raise RuntimeError(
            f"EmailJS rejected report email (HTTP {response.status_code}): {detail}"
        )
    return True


def send_reset_email(to_email: str, recipient_name: str, reset_link: str):
    """Send password reset email using Gmail SMTP"""
    
    print(f"\n Sending reset email to: {to_email}")
    print(f" Reset link: {reset_link}")
    
    if not GMAIL_APP_PASSWORD:
        print(" No App Password configured!")
        return False
    
    html_content = f"""
    <html>
      <body style="font-family: Arial, sans-serif;">
        <div style="max-width:600px;margin:auto;background:white;padding:30px;border-radius:10px;">
          <h2 style="color:#4A90E2;">Active Teams</h2>
          <p>Dear {recipient_name},</p>
          <p>We received a request to reset your password.</p>
          <div style="text-align:center;margin:30px 0;">
            <a href="{reset_link}" 
               style="background:#4A90E2;color:white;padding:14px 28px;text-decoration:none;border-radius:6px;">
               Reset Password
            </a>
          </div>
          <p>This link expires in 1 hour.</p>
          <p>If you didn't request this, ignore this email.</p>
          <p>Blessings,<br/>Active Teams</p>
        </div>
      </body>
    </html>
    """

    try:
        msg = MIMEMultipart('alternative')
        msg['Subject'] = "Reset Your Password - Active Teams"
        msg['From'] = f"{FROM_NAME} <{FROM_EMAIL}>"
        msg['To'] = to_email
        msg.attach(MIMEText(html_content, 'html'))
        
        print(" Connecting to Gmail SMTP...")
        with smtplib.SMTP_SSL('smtp.gmail.com', 465) as server:
            print(" Logging in...")
            server.login(GMAIL_USER, GMAIL_APP_PASSWORD)
            print(" Sending...")
            server.send_message(msg)
        
        print(f" Email sent successfully to {to_email}")
        return True
    except Exception as e:
        print(f" Error: {e}")
        return False