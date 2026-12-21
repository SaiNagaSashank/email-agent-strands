"""Explicit, opt-in Bedrock demo over synthetic emails."""

from __future__ import annotations

import argparse

from experiments.email_agent_integrations.agent import build_agent
from experiments.email_agent_integrations.emails import EmailAccount, MockEmailStore


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("question", nargs="?", default="Summarize the Atlas thread and list action items.")
    parser.add_argument("--live-bedrock", action="store_true", help="Make a billable Bedrock request")
    args = parser.parse_args()
    if not args.live_bedrock:
        raise SystemExit("No model request made. Pass --live-bedrock to opt in explicitly.")
    account = EmailAccount(user_id="synthetic-user-a", account_id="acct-a")
    agent = build_agent(account, MockEmailStore())
    print(agent(args.question))


if __name__ == "__main__":
    main()
