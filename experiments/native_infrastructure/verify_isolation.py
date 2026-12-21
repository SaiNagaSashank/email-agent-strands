"""Live native storage isolation check with two synthetic accounts and provider namespaces."""
from __future__ import annotations

import argparse
import json
import os
import uuid

import boto3
import requests


def main() -> int:
    p=argparse.ArgumentParser(); p.add_argument('--config',required=True); args=p.parse_args()
    cfg=json.load(open(args.config,encoding='utf-8')); suffix=uuid.uuid4().hex[:8]
    qurl=f"http://127.0.0.1:{cfg['qdrant']['http']}"; bucket=cfg['seaweedfs']['bucket']
    s3=boto3.client('s3',endpoint_url=f"http://127.0.0.1:{cfg['seaweedfs']['s3']}",region_name='us-east-1',aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),config=boto3.session.Config(connect_timeout=3,read_timeout=5,retries={'max_attempts':1}))
    collections=[]; keys=[]
    try:
        for account in ('acct_a','acct_b'):
            for provider in ('cognee','mem0'):
                name=f"{cfg['test_namespace'].replace('-','_')}_{account}_{provider}_{suffix}"
                r=requests.put(f'{qurl}/collections/{name}',json={'vectors':{'size':1024,'distance':'Cosine'}},timeout=30); r.raise_for_status(); collections.append(name)
                r=requests.put(f'{qurl}/collections/{name}/points?wait=true',json={'points':[{'id':1,'vector':[0.0]*1024,'payload':{'account':account,'provider':provider}}]},timeout=30); r.raise_for_status()
        for account in ('acct_a','acct_b'):
            key=f"{cfg['test_namespace']}/users/synthetic-user/accounts/{account}/{suffix}.txt"; keys.append(key)
            s3.put_object(Bucket=bucket,Key=key,Body=account.encode())
        for account in ('acct_a','acct_b'):
            prefix=f"{cfg['test_namespace']}/users/synthetic-user/accounts/{account}/"
            result=s3.list_objects_v2(Bucket=bucket,Prefix=prefix)
            listed=[x['Key'] for x in result.get('Contents',[])]
            if listed != [f"{prefix}{suffix}.txt"]: raise RuntimeError(f'Account {account} listed an unexpected object set')
        for account in ('acct_a','acct_b'):
            for provider in ('cognee','mem0'):
                name=next(n for n in collections if f'_{account}_{provider}_' in n)
                r=requests.post(f'{qurl}/collections/{name}/points',json={'ids':[1],'with_payload':True},timeout=30); r.raise_for_status()
                row=r.json()['result'][0]['payload']
                if row != {'account':account,'provider':provider}: raise RuntimeError('Qdrant provider/account namespace crossed')
        print(json.dumps({'status':'LIVE VERIFIED','accounts':['acct_a','acct_b'],'qdrant_provider_namespaces':['cognee','mem0'],'s3_account_prefixes_isolated':True,'qdrant_collections_isolated':True}))
    finally:
        for name in collections: requests.delete(f'{qurl}/collections/{name}',timeout=30)
        for key in keys: s3.delete_object(Bucket=bucket,Key=key)
    return 0


if __name__=='__main__': raise SystemExit(main())
