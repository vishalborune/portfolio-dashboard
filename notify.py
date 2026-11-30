"""
notify.py — delivery pipes for the alert engine.

Telegram: real-time alerts (state changes, filings, add signals).
Email (Resend): the Sunday digest only.

Required env vars:
  TELEGRAM_BOT_TOKEN   from @BotFather
  TELEGRAM_CHAT_ID     the group chat id (negative number for groups)
Optional (digest):
  RESEND_API_KEY       from resend.com
  DIGEST_EMAILS        comma-separated recipients
  DIGEST_FROM          verified sender, default onboarding@resend.dev
"""

import os
import requests

TG_API = "https://api.telegram.org/bot{token}/sendMessage"
TG_MAX_LEN = 3500   # Telegram hard limit is 4096; keep headroom for HTML tags


def _dry_run() -> bool:
    """When ALERTS_DRY_RUN is set, NOTHING is delivered — messages are printed to
    the console/Actions log instead. Lets any alert mode be run safely (locally
    or via a manual Actions dispatch) to see exactly what WOULD be sent, without
    spamming the Telegram group. Added 21-Jul-2026."""
    return os.environ.get("ALERTS_DRY_RUN", "").strip().lower() in ("1", "true", "yes")


def _chunk_message(text: str, max_len: int = TG_MAX_LEN) -> list:
    """Split a long message into chunks on blank-line boundaries."""
    if len(text) <= max_len:
        return [text]
    chunks, current = [], ""
    for block in text.split("\n\n"):
        candidate = (current + "\n\n" + block) if current else block
        if len(candidate) > max_len:
            if current:
                chunks.append(current)
            # single block itself longer than the limit — hard-split it
            while len(block) > max_len:
                chunks.append(block[:max_len])
                block = block[max_len:]
            current = block
        else:
            current = candidate
    if current:
        chunks.append(current)
    return chunks


# Per-group Telegram destinations (26-Sep-2026). A chat id is NOT a secret —
# nothing can post to it without the bot token — so the routing lives in code
# with an env override, and no new secret is needed on Render/GitHub.
#   "lakshmi" -> the default TELEGRAM_CHAT_ID group ("Portfolio Alerts")
#   "vishal_us" -> "US Portfolio Alerts" supergroup (Vishal's US book, pf 4)
#   "setups"    -> "New Stock Setups" group (scanner.py stock-picking setups, 01-Nov-2026).
#                  A plain group: if Telegram upgrades it to a supergroup the id
#                  changes to -100…, and sends fail until this is updated.
#   "vishal"    -> "Vishal Portfolio Alerts" group (30-Nov-2026): only his EXCLUSIVE holdings
#                  (see alerts.route_group). Empty = his alerts stay off, and they
#                  NEVER fall back to the default (Lakshmi's) chat. A plain group: if
#                  Telegram upgrades it to a supergroup the id changes to -100….
GROUP_CHAT_IDS = {
    "vishal": os.environ.get("TELEGRAM_CHAT_ID_VISHAL", "-5218769622"),
    "vishal_us": os.environ.get("TELEGRAM_CHAT_ID_US", "-1004304585068"),
    "setups": os.environ.get("TELEGRAM_CHAT_ID_SETUPS", "-5153372612"),
}


def chat_for_group(group: str):
    """Chat id override for an owner group; None means the default group."""
    return GROUP_CHAT_IDS.get(str(group or "").lower())


def send_telegram(text: str, chat_id: str = None) -> bool:
    """Send a message to a Telegram group (default: TELEGRAM_CHAT_ID), auto-splitting if long."""
    if _dry_run():
        print(f"\n──[DRY-RUN telegram → {chat_id or os.environ.get('TELEGRAM_CHAT_ID','?')}]──"
              f"\n{text}\n──[end]──")
        return True
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = chat_id or os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print("⚠️ Telegram not configured (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID missing)")
        return False
    chunks = _chunk_message(text)
    ok_all = True
    for i, chunk in enumerate(chunks, 1):
        if len(chunks) > 1:
            chunk = f"({i}/{len(chunks)})\n" + chunk
        try:
            r = requests.post(
                TG_API.format(token=token),
                json={
                    "chat_id": chat_id,
                    "text": chunk,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
                timeout=15,
            )
            if r.status_code != 200:
                print(f"⚠️ Telegram send failed (chunk {i}/{len(chunks)}): "
                      f"{r.status_code} {r.text[:200]}")
                ok_all = False
        except Exception as e:
            print(f"⚠️ Telegram send error (chunk {i}): {e}")
            ok_all = False
    return ok_all


TG_DOC_API = "https://api.telegram.org/bot{token}/sendDocument"


def send_telegram_document(filename: str, content: str, caption: str = "",
                           chat_id: str = None) -> bool:
    """Attach a text/markdown file to the Telegram group.

    Exists for the Stage-2 thesis note (16-Aug-2026): the full write-up is far
    longer than Telegram's 4096-char message limit, and chunking a research note
    across six messages makes it unreadable on a phone. As a document it arrives
    as one tap-to-open file and stays in the chat to re-read later. The short
    summary still goes as a normal message so the verdict is visible without
    opening anything. Returns False on failure (never raises) — same contract as
    send_telegram, so callers must check it."""
    if _dry_run():
        print(f"\n──[DRY-RUN telegram document → {filename}]──\n"
              f"caption: {caption}\n({len(content)} chars suppressed)\n──[end]──")
        return True
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = chat_id or os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print("⚠️ Telegram not configured (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID missing)")
        return False
    try:
        r = requests.post(
            TG_DOC_API.format(token=token),
            data={"chat_id": chat_id, "caption": caption[:1024], "parse_mode": "HTML"},
            files={"document": (filename, content.encode("utf-8"), "text/markdown")},
            timeout=30,
        )
        if r.status_code != 200:
            print(f"⚠️ Telegram document failed: {r.status_code} {r.text[:200]}")
            return False
        return True
    except Exception as e:
        print(f"⚠️ Telegram document error: {e}")
        return False


def send_email(subject: str, html: str) -> bool:
    """Send the digest email via Resend. Returns success."""
    if _dry_run():
        print(f"\n──[DRY-RUN email] subject: {subject}\n({len(html)} chars of HTML "
              f"suppressed)\n──[end]──")
        return True
    api_key = os.environ.get("RESEND_API_KEY")
    to = os.environ.get("DIGEST_EMAILS", "")
    if not api_key or not to:
        print("⚠️ Email not configured (RESEND_API_KEY / DIGEST_EMAILS missing)")
        return False
    recipients = [e.strip() for e in to.split(",") if e.strip()]
    try:
        r = requests.post(
            "https://api.resend.com/emails",
            headers={"Authorization": f"Bearer {api_key}",
                     "Content-Type": "application/json"},
            json={
                "from": os.environ.get("DIGEST_FROM", "Portfolio <onboarding@resend.dev>"),
                "to": recipients,
                "subject": subject,
                "html": html,
            },
            timeout=20,
        )
        if r.status_code not in (200, 201):
            print(f"⚠️ Email send failed: {r.status_code} {r.text[:200]}")
            return False
        return True
    except Exception as e:
        print(f"⚠️ Email send error: {e}")
        return False
