"""Redacted Bedrock connectivity, inference, embedding and Strands probe."""
from __future__ import annotations

import json
import os
import socket
import ssl
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import dotenv_values


WORKTREE = Path(__file__).resolve().parents[2]
REPO = Path(__file__).resolve().parents[4]
POC = REPO.parent / "cognee"
ENV_CURRENT = REPO / ".env"
ENV_POC = POC / ".env"
events: list[dict] = []
secret_values: list[str] = []


def error_info(exc: Exception) -> dict:
    text = str(exc)
    for secret in secret_values:
        if secret:
            text = text.replace(secret, "<redacted>")
    code = None
    status = None
    if isinstance(exc, ClientError):
        response = exc.response or {}
        code = (response.get("Error") or {}).get("Code")
        status = (response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
    return {"status": "BLOCKED", "error_type": type(exc).__name__, "aws_code": code,
            "http_status": status, "detail": text[:500]}


def measure(label: str, fn) -> dict:
    start = time.perf_counter()
    try:
        data = fn()
        row = {"check": label, "status": "LIVE VERIFIED", "latency_ms": round((time.perf_counter()-start)*1000, 2), **data}
    except Exception as exc:
        row = {"check": label, "latency_ms": round((time.perf_counter()-start)*1000, 2), **error_info(exc)}
    events.append(row)
    print(json.dumps(row, ensure_ascii=False), flush=True)
    return row


def safe_proxy_summary() -> list[dict]:
    rows = []
    for name, value in sorted(urllib.request.getproxies().items()):
        parsed = urlsplit(value if "://" in value else f"http://{value}")
        rows.append({"scheme": name, "proxy_host": parsed.hostname, "proxy_port": parsed.port})
    return rows


def main() -> int:
    current = dotenv_values(ENV_CURRENT)
    poc = dotenv_values(ENV_POC)
    token = current.get("AWS_BEARER_TOKEN_BEDROCK") or ""
    if token:
        secret_values.append(token)
        os.environ["AWS_BEARER_TOKEN_BEDROCK"] = token
    llm_region = current.get("AWS_DEFAULT_REGION") or "us-east-1"
    embedding_region = current.get("BEDROCK_EMBEDDING_REGION") or llm_region
    llm_model = current.get("BEDROCK_LLM_MODEL_ID") or "nvidia.nemotron-super-3-120b"
    embedding_model = current.get("BEDROCK_EMBEDDING_MODEL_ID") or "amazon.titan-embed-text-v2:0"
    comparable = ("AWS_DEFAULT_REGION", "BEDROCK_EMBEDDING_REGION", "BEDROCK_LLM_MODEL_ID", "BEDROCK_EMBEDDING_MODEL_ID")
    config_match = all(current.get(k) == poc.get(k) for k in comparable)
    print(json.dumps({"check":"configuration comparison", "status":"OBSERVED", "current_env_exists":ENV_CURRENT.is_file(),
        "poc_env_exists":ENV_POC.is_file(), "nonsecret_model_region_settings_match_poc":config_match,
        "llm_region":llm_region,"embedding_region":embedding_region,"llm_model_id":llm_model,
        "embedding_model_id":embedding_model,"bearer_token_configured":bool(token),
        "boto3_version":boto3.__version__,"proxy":safe_proxy_summary()},ensure_ascii=False),flush=True)
    if not token:
        events.append({"check":"bearer credential","status":"BLOCKED","detail":"AWS_BEARER_TOKEN_BEDROCK is unset in the current .env"})
        return 2

    hosts = {"llm": f"bedrock-runtime.{llm_region}.amazonaws.com",
             "embedding": f"bedrock-runtime.{embedding_region}.amazonaws.com"}
    for label, host in hosts.items():
        def dns(h=host):
            addrs = sorted({r[4][0] for r in socket.getaddrinfo(h,443,type=socket.SOCK_STREAM)})
            return {"host":h,"resolved_address_count":len(addrs),"address_families":sorted({"IPv6" if ":" in a else "IPv4" for a in addrs})}
        measure(f"DNS {label}",dns)
        def tls(h=host):
            context=ssl.create_default_context()
            with socket.create_connection((h,443),timeout=5) as raw:
                with context.wrap_socket(raw,server_hostname=h) as wrapped:
                    cert=wrapped.getpeercert()
                    return {"host":h,"tls_version":wrapped.version(),"certificate_verified":True,
                            "certificate_subject":dict(x[0] for x in cert.get("subject",[])).get("commonName"),
                            "issuer":dict(x[0] for x in cert.get("issuer",[])).get("organizationName")}
        measure(f"TCP/TLS {label}",tls)

    # Verify both the current SDK environment-token path and the previous POC's
    # explicit bearer token provider without ever displaying the credential.
    standard = boto3.client("bedrock-runtime",region_name=llm_region,
        config=Config(connect_timeout=5,read_timeout=15,retries={"mode":"standard","total_max_attempts":1}))
    events.append({"check":"SDK endpoint resolution","status":"OBSERVED","llm_endpoint":standard.meta.endpoint_url,
                   "embedding_endpoint":f"https://{hosts['embedding']}"})
    print(json.dumps(events[-1]),flush=True)

    prompt="Reply with exactly: direct-bedrock-ready"
    def direct_llm():
        response=standard.converse(modelId=llm_model,messages=[{"role":"user","content":[{"text":prompt}]}],
                                   inferenceConfig={"maxTokens":48,"temperature":0})
        text="".join(x.get("text","") for x in response["output"]["message"]["content"])
        usage=response.get("usage",{})
        return {"model_id":llm_model,"response":text[:200],"usage":usage,
                "stop_reason":response.get("stopReason")}
    direct_result=measure("direct Bedrock Converse Nemotron",direct_llm)

    embed_client=boto3.client("bedrock-runtime",region_name=embedding_region,
        config=Config(connect_timeout=5,read_timeout=15,retries={"mode":"standard","total_max_attempts":1}))
    def titan():
        response=embed_client.invoke_model(modelId=embedding_model,
            body=json.dumps({"inputText":"Synthetic email embedding check","dimensions":1024,"normalize":True,"embeddingTypes":["float"]}),
            contentType="application/json",accept="application/json")
        raw=json.loads(response["body"].read())
        vector=raw.get("embedding") or raw.get("embeddingsByType",{}).get("float")
        if not isinstance(vector,list): raise RuntimeError("Bedrock response had no embedding array")
        return {"model_id":embedding_model,"dimensions":len(vector),"input_tokens":raw.get("inputTextTokenCount")}
    measure("direct Titan V2 embedding",titan)

    # If normal Boto3 inference was rejected, retry once with the exact bearer
    # session implementation used by the read-only memory POC. A socket failure
    # should stay a network finding rather than being mislabeled as auth.
    pock_result=None
    if direct_result["status"] != "LIVE VERIFIED" and direct_result.get("error_type") in {"ClientError","NoCredentialsError","TokenRetrievalError"}:
        try:
            sys.path.insert(0,str(POC))
            from src.models.bedrock_client import BedrockClient
            def poc_call():
                client=BedrockClient(llm_region,embedding_region=embedding_region,llm_model=llm_model,
                    embedding_model=embedding_model,dimensions=1024,max_tokens=48,
                    llm_bearer_token=token,embedding_bearer_token=token,connect_timeout=5,read_timeout=15,total_attempts=1)
                try:
                    answer=client.generate("Reply with exactly: poc-bearer-ready")
                    return {"model_id":llm_model,"response":answer.text[:200],
                            "input_tokens":answer.usage.input_tokens if answer.usage else None,
                            "output_tokens":answer.usage.output_tokens if answer.usage else None}
                finally: client.close()
            pock_result=measure("previous POC explicit-bearer Bedrock client",poc_call)
        except Exception as exc:
            pock_result={"check":"previous POC explicit-bearer Bedrock client",**error_info(exc)}
            events.append(pock_result); print(json.dumps(pock_result),flush=True)

    if direct_result["status"] == "LIVE VERIFIED" or (pock_result and pock_result["status"] == "LIVE VERIFIED"):
        try:
            from strands import Agent,tool
            from strands.models import BedrockModel
            called={"value":False}
            @tool
            def synthetic_email_search(query: str) -> str:
                """Search the fixed synthetic email record for this connectivity test."""
                called["value"]=True
                return "Synthetic email says Project Cedar is Tuesday at 14:00 UTC."
            def strands_call():
                agent=Agent(model=BedrockModel(model_id=llm_model,region_name=llm_region,max_tokens=128),tools=[synthetic_email_search])
                answer=agent("Search for Project Cedar in synthetic emails and summarize the date and time.")
                metrics=getattr(answer,"metrics",None); usage=getattr(metrics,"accumulated_usage",None) if metrics else None
                return {"model_id":llm_model,"tool_called":called["value"],"response":str(answer)[:300],"usage":str(usage) if usage else None}
            measure("Strands Bedrock agent and synthetic search tool",strands_call)
        except Exception as exc:
            row={"check":"Strands Bedrock agent and synthetic search tool",**error_info(exc)}
            events.append(row); print(json.dumps(row),flush=True)
    else:
        row={"check":"Strands Bedrock agent and synthetic search tool","status":"BLOCKED",
             "detail":"Skipped because direct Bedrock inference did not establish connectivity."}
        events.append(row); print(json.dumps(row),flush=True)

    output_dir=WORKTREE/"data/native"
    output_dir.mkdir(parents=True,exist_ok=True)
    path=output_dir/("bedrock-diagnostics-"+datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")+".json")
    path.write_text(json.dumps({"created_utc":datetime.now(timezone.utc).isoformat(),"events":events},indent=2),encoding="utf-8")
    print(json.dumps({"redacted_report_path":str(path),"secret_values_written":False}),flush=True)
    return 0 if any(e.get("check")=="Strands Bedrock agent and synthetic search tool" and e.get("status")=="LIVE VERIFIED" for e in events) else 2


if __name__=="__main__":
    raise SystemExit(main())
