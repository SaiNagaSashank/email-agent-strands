"""Bounded, synthetic Nano-versus-Super extraction quality comparison."""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

EMAILS = [
    ("deadline", """Subject: Readiness review
Morgan agreed to send the security signoff by March 18, 2027. The final rollout
must not begin before March 24, 2027. Please keep these as separate dates.""",
     ["morgan", "2027-03-18", "security signoff", "2027-03-24"]),
    ("commitment", """Subject: Migration handoff
I will deliver the migration checklist to Priya by January 8, 2027. Priya owns
deployment. The checklist is a commitment; deployment is her responsibility.""",
     ["priya", "2027-01-08", "migration checklist", "deployment"]),
    ("entities_relationships", """Subject: Northstar dependency
The Northstar program depends on the Aurora API, which Chen owns. Risk
Engineering is the approval team. Do not infer that Chen is in Risk Engineering.""",
     ["northstar", "aurora api", "depends", "chen", "risk engineering"]),
    ("technical_discussion", """Subject: Indexing policy
Use batch size 5 with Titan V2 at 1024 dimensions. A 429 response should use
jittered retry. Do not retry a write if its storage outcome is uncertain.""",
     ["batch", "5", "titan v2", "1024", "429", "jitter", "uncertain"]),
    ("meeting_and_action", """Subject: Architecture review
Meet with Priya and Morgan on April 3, 2027 at 10:30 UTC. Chen will publish
the architecture notes after the meeting.""",
     ["priya", "morgan", "2027-04-03", "10:30", "chen", "architecture notes"]),
]


def load_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        values[name.strip()] = value.strip().strip('"\'')
    return values


def main() -> int:
    if len(sys.argv) < 2:
        print("Usage: compare_extraction_quality.py path-to-env [output-json]")
        return 2
    env = load_env(Path(sys.argv[1]).resolve())
    nano_key = env.get("BEDROCK_EXTRACTION_API_KEY", "")
    super_key = env.get("AWS_BEARER_TOKEN_BEDROCK", "")
    nano_model = env.get("BEDROCK_EXTRACTION_MODEL", "nvidia.nemotron-nano-3-30b")
    super_model = env.get("BEDROCK_LLM_MODEL_ID", "nvidia.nemotron-super-3-120b")
    nano_region = env.get("BEDROCK_EXTRACTION_REGION", "ap-south-1")
    super_region = env.get("AWS_DEFAULT_REGION", "us-east-1")
    if not nano_key or not super_key:
        print("Missing required Bedrock model credentials; names only: BEDROCK_EXTRACTION_API_KEY and AWS_BEARER_TOKEN_BEDROCK")
        return 2

    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    def client(api_key: str, region: str):
        item = boto3.client("bedrock-runtime", region_name=region,
            config=Config(signature_version=UNSIGNED,
                          connect_timeout=5, read_timeout=25,
                          retries={"total_max_attempts": 1}))
        item.meta.events.register("before-send.bedrock-runtime.*",
            lambda request, key=api_key, **_: request.headers.__setitem__("Authorization", "Bearer " + key))
        return item

    models = [("Nano", nano_model, nano_region, client(nano_key, nano_region)),
              ("Super", super_model, super_region, client(super_key, super_region))]
    if "--super-only" in sys.argv:
        models = [item for item in models if item[0] == "Super"]
    elif "--nano-only" in sys.argv:
        models = [item for item in models if item[0] == "Nano"]
    results = []
    try:
        for label, model, region, runtime in models:
            valid = 0
            matched = 0
            total = 0
            latencies = []
            token_counts = []
            email_results = []
            for case, body, expected in EMAILS:
                prompt = ("Extract only facts explicitly stated in this synthetic email. "
                          "Return one JSON object with a facts array. Include kinds such as deadline, "
                          "commitment, person, entity, relationship, and technical detail. Preserve "
                          "which person owns which item and keep distinct dates separate. Do not infer.\n\n" + body)
                started = time.perf_counter()
                try:
                    response = runtime.converse(modelId=model,
                        messages=[{"role": "user", "content": [{"text": prompt}]}],
                        inferenceConfig={"temperature": 0, "maxTokens": 512})
                except Exception as exc:
                    latencies.append((time.perf_counter() - started) * 1000)
                    email_results.append({"case": case, "request_succeeded": False,
                                          "error_type": type(exc).__name__,
                                          "matched_expected_terms": 0,
                                          "expected_terms": len(expected), "valid_json": False})
                    total += len(expected)
                    print(f"{label} {case}: request failed ({type(exc).__name__})", flush=True)
                    continue
                latencies.append((time.perf_counter() - started) * 1000)
                usage = response.get("usage", {})
                token_counts.append(int(usage.get("inputTokens", 0)) + int(usage.get("outputTokens", 0)))
                output = "".join(part.get("text", "") for part in
                    response.get("output", {}).get("message", {}).get("content", []))
                parsed_ok = False
                try:
                    parsed = json.loads(output)
                    if not isinstance(parsed, dict) or not isinstance(parsed.get("facts"), list):
                        raise ValueError("facts array missing")
                    valid += 1
                    parsed_ok = True
                    normalized = json.dumps(parsed, ensure_ascii=False).casefold()
                except (json.JSONDecodeError, ValueError):
                    normalized = output.casefold()
                hits = [term for term in expected if term.casefold() in normalized]
                matched += len(hits)
                total += len(expected)
                email_results.append({"case": case, "request_succeeded": True,
                                      "matched_expected_terms": len(hits),
                                      "expected_terms": len(expected), "valid_json": parsed_ok})
                print(f"{label} {case}: valid_json={parsed_ok}, matched={len(hits)}/{len(expected)}, latency_ms={round(latencies[-1], 1)}", flush=True)
            results.append({"model_label": label, "model_id": model, "sample_count": len(EMAILS),
                "valid_json_responses": valid, "expected_term_recall": round(matched / total, 4),
                "expected_terms_matched": matched, "expected_terms_total": total,
                "mean_latency_ms": round(sum(latencies) / len(latencies), 1),
                "mean_input_plus_output_tokens": round(sum(token_counts) / max(1, len(token_counts)), 1),
                "cases": email_results})
    finally:
        for _, _, _, runtime in models:
            runtime.close()
    result = {"synthetic_only": True, "cases_per_model": len(EMAILS), "results": results}
    rendered = json.dumps(result, indent=2)
    output_arg = next((arg for arg in sys.argv[2:] if not arg.startswith("--")), None)
    if output_arg:
        Path(output_arg).resolve().write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
