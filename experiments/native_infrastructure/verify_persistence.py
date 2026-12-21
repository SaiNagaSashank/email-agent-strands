"""Write/read/cleanup synthetic records around a real native service restart."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import uuid
from pathlib import Path

import boto3
import requests
from neo4j import GraphDatabase


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--phase', choices=('write','verify','cleanup'), required=True)
    ap.add_argument('--config', required=True)
    ap.add_argument('--root', required=True)
    args = ap.parse_args()
    cfg = json.loads(Path(args.config).read_text(encoding='utf-8'))
    root = Path(args.root)
    state_path = root / '.tools/native/run/persistence-canary.json'
    qurl = f"http://127.0.0.1:{cfg['qdrant']['http']}"
    bucket = cfg['seaweedfs']['bucket']
    state = json.loads(state_path.read_text(encoding='utf-8')) if args.phase != 'write' else {}
    neo_password = (root / '.tools/native/neo4j-test-password.txt').read_text(encoding='utf-8').strip()
    driver = GraphDatabase.driver(f"bolt://127.0.0.1:{cfg['neo4j']['bolt']}", auth=('neo4j',neo_password), connection_timeout=5)
    s3 = boto3.client('s3', endpoint_url=f"http://127.0.0.1:{cfg['seaweedfs']['s3']}", region_name='us-east-1', aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'), aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'), config=boto3.session.Config(connect_timeout=3,read_timeout=5,retries={'max_attempts':1}))
    try:
        if args.phase == 'write':
            suffix = uuid.uuid4().hex[:10]
            collection = f"{cfg['test_namespace'].replace('-','_')}_restart_{suffix}"
            key = f"{cfg['test_namespace']}/restart/{suffix}.txt"
            token = f"native-restart-{suffix}"
            body = f"synthetic persistence marker {token}".encode()
            response = requests.put(f'{qurl}/collections/{collection}', json={'vectors':{'size':1024,'distance':'Cosine'}},timeout=30); response.raise_for_status()
            response = requests.put(f'{qurl}/collections/{collection}/points?wait=true', json={'points':[{'id':1,'vector':[0.0]*1024,'payload':{'marker':token}}]},timeout=30); response.raise_for_status()
            with driver.session() as session:
                session.run('CREATE (:NativePersistenceCanary {token:$token})',token=token).consume()
            s3.put_object(Bucket=bucket,Key=key,Body=body,Metadata={'marker':token})
            state={'collection':collection,'token':token,'key':key,'sha256':hashlib.sha256(body).hexdigest()}
            state_path.write_text(json.dumps(state),encoding='utf-8')
            print(json.dumps({'phase':'write','status':'LIVE VERIFIED','qdrant_collection':collection,'neo4j_node_written':True,'s3_key':key}))
        elif args.phase == 'verify':
            point = requests.post(f"{qurl}/collections/{state['collection']}/points",json={'ids':[1],'with_payload':True,'with_vector':False},timeout=30); point.raise_for_status()
            rows=point.json()['result']
            with driver.session() as session:
                neo=session.run('MATCH (n:NativePersistenceCanary {token:$token}) RETURN count(n) AS n',token=state['token']).single()['n']
            obj=s3.get_object(Bucket=bucket,Key=state['key']); body=obj['Body'].read()
            if not rows or rows[0]['payload'].get('marker') != state['token'] or neo != 1 or hashlib.sha256(body).hexdigest() != state['sha256']:
                raise RuntimeError('One or more synthetic records did not persist through restart')
            print(json.dumps({'phase':'verify','status':'LIVE VERIFIED','qdrant_point_persisted':True,'neo4j_node_persisted':True,'s3_object_persisted':True,'content_sha256':state['sha256']}))
        else:
            requests.delete(f"{qurl}/collections/{state['collection']}",timeout=30).raise_for_status()
            with driver.session() as session:
                session.run('MATCH (n:NativePersistenceCanary {token:$token}) DELETE n',token=state['token']).consume()
            s3.delete_object(Bucket=bucket,Key=state['key'])
            state_path.unlink(missing_ok=True)
            print(json.dumps({'phase':'cleanup','status':'LIVE VERIFIED','synthetic_canaries_removed':True}))
    finally:
        driver.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
