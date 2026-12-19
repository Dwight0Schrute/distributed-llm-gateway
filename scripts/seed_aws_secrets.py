import json
import os
import urllib.request
import urllib.error


def seed_floci_secrets():
    endpoint = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
    region = os.getenv("AWS_REGION", "us-east-1")
    secret_name = os.getenv("AWS_SECRET_NAME", "llm-gateway/credentials")

    secret_payload = {
        "POSTGRES_PASSWORD": os.getenv("SEED_POSTGRES_PASSWORD", "gw_pgvector_secret_2026"),
        "OPENAI_API_KEY": os.getenv("SEED_OPENAI_API_KEY", "sk-openai-local-sim-9f8e7d6c"),
        "ANTHROPIC_API_KEY": os.getenv("SEED_ANTHROPIC_API_KEY", "sk-ant-local-sim-4a3b2c1d"),
        "FALLBACK_API_KEY": os.getenv("SEED_FALLBACK_API_KEY", "sk-fallback-local-sim-7e6f5a"),
        "GATEWAY_CLIENT_KEYS": os.getenv(
            "SEED_GATEWAY_CLIENT_KEYS",
            "gw-live-vishal-dev-key,gw-live-loadtest-key,gw-free-tier-demo-key"
        ),
        "GATEWAY_ADMIN_KEY": os.getenv("SEED_GATEWAY_ADMIN_KEY", "gw-admin-master-key-2026")
    }

    try:
        import boto3
        client = boto3.client(
            "secretsmanager",
            region_name=region,
            endpoint_url=endpoint,
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test")
        )
        try:
            client.describe_secret(SecretId=secret_name)
            client.put_secret_value(
                SecretId=secret_name,
                SecretString=json.dumps(secret_payload)
            )
            print(f"Updated secret in AWS Secrets Manager: {secret_name}")
        except client.exceptions.ResourceNotFoundException:
            client.create_secret(
                Name=secret_name,
                Description="Sensitive credentials and API keys for Distributed LLM Gateway",
                SecretString=json.dumps(secret_payload)
            )
            print(f"Created secret in AWS Secrets Manager: {secret_name}")
        return
    except ImportError:
        pass

    headers = {
        "Content-Type": "application/x-amz-json-1.1",
        "X-Amz-Target": "secretsmanager.CreateSecret",
        "Authorization": f"AWS4-HMAC-SHA256 Credential=test/20261214/{region}/secretsmanager/aws4_request, SignedHeaders=content-type;host;x-amz-target, Signature=0000"
    }
    body = json.dumps({
        "Name": secret_name,
        "Description": "Sensitive credentials and API keys for Distributed LLM Gateway",
        "SecretString": json.dumps(secret_payload)
    }).encode("utf-8")

    req = urllib.request.Request(endpoint, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            print(f"Created secret via HTTP: {resp.status}")
    except urllib.error.HTTPError as err:
        if err.code == 400:
            headers["X-Amz-Target"] = "secretsmanager.PutSecretValue"
            update_body = json.dumps({
                "SecretId": secret_name,
                "SecretString": json.dumps(secret_payload)
            }).encode("utf-8")
            update_req = urllib.request.Request(endpoint, data=update_body, headers=headers, method="POST")
            with urllib.request.urlopen(update_req, timeout=5) as resp:
                print(f"Updated existing secret via HTTP: {resp.status}")
        else:
            raise


if __name__ == "__main__":
    seed_floci_secrets()
