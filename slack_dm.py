"""Optional Slack delivery to one explicitly configured user. No webhook fallback."""

import hashlib
import http.client
import json
import os
import re
from dataclasses import dataclass, field


class Reject(Exception):
    """The request was definitely rejected, or no send was attempted."""

    def __init__(self, wait=60):
        self.wait = wait


class Ambiguous(Exception):
    """The server may have accepted this message. Do not retry."""


@dataclass(frozen=True)
class Destination:
    team: str
    bot_user: str
    recipient: str
    token: str = field(repr=False)

    @classmethod
    def load(cls):
        names = ("TEAM_ID", "BOT_USER_ID", "USER_ID", "TOKEN")
        result = cls(
            *(os.environ.get("CW_SLACK_" + name, "").strip() for name in names)
        )
        if not (
            re.fullmatch(r"T[A-Z0-9]+", result.team)
            and all(
                re.fullmatch(r"U[A-Z0-9]+", v)
                for v in (result.bot_user, result.recipient)
            )
            and result.bot_user != result.recipient
            and result.token
            and result.token.isascii()
            and not any(c.isspace() for c in result.token)
        ):
            raise ValueError("Set the four CW_SLACK_ variables before enabling Slack.")
        return result

    def fingerprint(self):
        return hashlib.sha256(
            "|".join((self.team, self.bot_user, self.recipient)).encode()
        ).hexdigest()

    def validated(self):
        client = Client(self)
        data, scopes = client.api("auth.test", {})
        if not (
            data.get("team_id") == self.team
            and data.get("user_id") == self.bot_user
            and data.get("bot_id")
            and "chat:write" in scopes
        ):
            raise Reject(600)
        client.allowed = True
        return client


class Client:
    def __init__(self, dest):
        self.dest = dest
        self.allowed = False

    def api(self, method, payload):
        if method not in ("auth.test", "chat.postMessage"):
            raise Reject()
        # Connect directly to the official Slack API. Never follow redirects.
        connection = http.client.HTTPSConnection("slack.com", timeout=10)
        try:
            connection.request(
                "POST",
                "/api/" + method,
                body=json.dumps(payload).encode(),
                headers={
                    "Authorization": "Bearer " + self.dest.token,
                    "Content-Type": "application/json; charset=utf-8",
                },
            )
            with connection.getresponse() as reply:
                if reply.status == 429:
                    value = reply.headers.get("Retry-After", "60")
                    raise Reject(
                        int(value) if value.isdigit() and len(value) <= 6 else 60
                    )
                if 400 <= reply.status < 500:
                    raise Reject(300)
                if reply.status != 200:
                    raise Ambiguous()
                data = json.loads(reply.read(262144))
                scopes = {
                    x.strip()
                    for x in reply.headers.get("x-oauth-scopes", "").split(",")
                }
        except Reject:
            raise
        except Exception:
            raise Ambiguous() from None
        finally:
            connection.close()
        if not isinstance(data, dict) or data.get("ok") is not True:
            if isinstance(data, dict) and data.get("error") in (
                "missing_scope",
                "not_authed",
                "invalid_auth",
                "channel_not_found",
                "token_revoked",
                "is_archived",
                "ratelimited",
                "user_not_found",
            ):
                raise Reject(300)
            raise Ambiguous()
        return data, scopes

    def post(self, message):
        if not self.allowed:
            raise Reject()
        data, _ = self.api(
            "chat.postMessage",
            {
                "channel": self.dest.recipient,
                "text": message,
                "unfurl_links": False,
                "unfurl_media": False,
                "mrkdwn": False,
            },
        )
        channel = data.get("channel") or ""
        if not re.fullmatch("D[A-Z0-9]+", channel) or not data.get("ts"):
            raise Ambiguous()
        return hashlib.sha256((channel + "|" + str(data["ts"])).encode()).hexdigest()
