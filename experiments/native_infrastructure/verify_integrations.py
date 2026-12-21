"""Live, namespaced smoke checks. Never loads the application's .env."""
from __future__ import annotations

import argparse
import json
import os
import time
import uuid

import boto3
from neo4j import GraphDatabase
import requests


def timed(label, fn):
    started = time.perf_counter()
    try:
        detail = fn()
        print(json.dumps({"integration": label, "status": "LIVE VERIFIED", "latency_ms": round((time.perf_counter()-started)*1000, 2), "detail": detail}))
        return True
    except Exception as exc:
        print(json.dumps({"integration": label, "status": "BLOCKED", "latency_ms": round((time.perf_counter()-started)*1000, 2), "error_type": type(exc).__name__, "detail": str(exc)[:240]}))
        return False


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--config', required=True)
    cfg = json.load(open(ap.parse_args().config, encoding='utf-8'))
    result = {}
    qurl = f"http://127.0.0.1:{cfg['qdrant']['http']}"
    coll = f"{cfg['test_namespace'].replace('-', '_')}_{uuid.uuid4().hex[:8]}"
    def qdrant():
        r = requests.put(f'{qurl}/collections/{coll}', json={'vectors': {'size': 1024, 'distance': 'Cosine'}}, timeout=30); r.raise_for_status()
        info = requests.get(f'{qurl}/collections/{coll}', timeout=30); info.raise_for_status()
        requests.delete(f'{qurl}/collections/{coll}', timeout=30).raise_for_status()
        return {'temporary_collection': coll, 'vector_size': info.json()['result']['config']['params']['vectors']['size'], 'deleted': True}
    result['qdrant'] = timed('Qdrant native REST + 1024 dimension schema', qdrant)

    neo_pass_path = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), '.tools', 'native', 'neo4j-test-password.txt')
    def neo4j():
        password = open(neo_pass_path, encoding='utf-8').read().strip()
        driver = GraphDatabase.driver(f"bolt://127.0.0.1:{cfg['neo4j']['bolt']}", auth=('neo4j', password))
        try:
            with driver.session() as session:
                row = session.run('RETURN 1 AS ok').single()
                if row['ok'] != 1: raise RuntimeError('Bolt query returned unexpected result')
                return {'edition': 'community', 'database': 'neo4j', 'bolt_query': 'ok'}
        finally: driver.close()
    result['neo4j_bolt'] = timed('Neo4j Bolt authentication + query', neo4j)

    endpoint = f"http://127.0.0.1:{cfg['seaweedfs']['s3']}"
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'), aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'))
    bucket = cfg['seaweedfs']['bucket']
    key = f"{cfg['test_namespace']}/{uuid.uuid4().hex}.txt"; body = b'synthetic native SeaweedFS persistence probe'
    def seaweed():
        try: s3.create_bucket(Bucket=bucket)
        except s3.exceptions.BucketAlreadyOwnedByYou: pass
        s3.put_object(Bucket=bucket, Key=key, Body=body)
        got = s3.get_object(Bucket=bucket, Key=key)['Body'].read()
        listed = s3.list_objects_v2(Bucket=bucket, Prefix=key)
        if got != body or not listed.get('Contents'): raise RuntimeError('S3 read/list integrity mismatch')
        s3.delete_object(Bucket=bucket, Key=key)
        return {'bucket': bucket, 'roundtrip_bytes': len(got), 'listed': True, 'deleted': True}
    result['seaweedfs'] = timed('SeaweedFS authenticated S3 CRUD', seaweed)

    creds = boto3.Session().get_credentials()
    result['aws_credentials_available'] = bool(creds)
    def titan():
        runtime = boto3.client('bedrock-runtime', region_name=os.getenv('BEDROCK_EMBEDDING_REGION', 'ap-south-1'))
        response = runtime.invoke_model(modelId=os.getenv('BEDROCK_EMBEDDING_MODEL_ID', 'amazon.titan-embed-text-v2:0'),
            body=json.dumps({'inputText':'Synthetic email embedding dimension verification','dimensions':1024,'normalize':True,'embeddingTypes':['float']}),
            contentType='application/json',accept='application/json')
        payload = json.loads(response['body'].read())
        vector = payload.get('embedding') or payload.get('embeddingsByType', {}).get('float')
        if not isinstance(vector, list) or len(vector) != 1024: raise RuntimeError(f'Titan returned {len(vector) if isinstance(vector,list) else "no"} vector values')
        return {'model':'amazon.titan-embed-text-v2:0','dimensions':len(vector)}
    result['titan_embedding'] = timed('Titan Text Embeddings V2 1024', titan)
    try:
        from strands import Agent, tool
        from strands.models import BedrockModel
        @tool
        def synthetic_email_search(query: str) -> str:
            """Search only a fixed synthetic email fixture."""
            return 'Synthetic message: project Cedar demo is Tuesday at 14:00 UTC.' if 'Cedar' in query else 'No synthetic matches.'
        model = BedrockModel(model_id=os.getenv('BEDROCK_LLM_MODEL_ID','nvidia.nemotron-super-3-120b'), region_name=os.getenv('BEDROCK_LLM_REGION','us-east-1'), max_tokens=128)
        agent = Agent(model=model, tools=[synthetic_email_search])
        def strands_call():
            answer = agent('Use synthetic_email_search for Cedar, then summarize its date and time in one short sentence.')
            text = str(answer)
            if 'Tuesday' not in text or '14:00' not in text: raise RuntimeError('Agent did not summarize the synthetic email result as expected')
            metrics = getattr(answer, 'metrics', None)
            usage = getattr(metrics, 'accumulated_usage', None) if metrics else None
            return {'tool_result_summarized': True, 'response': text[:240], 'usage': str(usage) if usage else 'not exposed'}
        result['strands_bedrock'] = timed('Strands Bedrock model + synthetic email tool', strands_call)
    except Exception as exc:
        result['strands_bedrock'] = {'status':'BLOCKED','error_type':type(exc).__name__,'detail':str(exc)[:240]}
    print(json.dumps({'summary': result}, indent=2))
    return 0 if result.get('qdrant') and result.get('seaweedfs') else 2


if __name__ == '__main__':
    raise SystemExit(main())
