import json
import os
import boto3
from dotenv import load_dotenv

load_dotenv()


def fetch_aws_secrets():
    use_sm = os.getenv("USE_AWS_SECRETS_MANAGER", "true").lower() == "true"
    if not use_sm:
        return {}

    endpoint_url = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
    region_name = os.getenv("AWS_REGION", "us-east-1")
    secret_name = os.getenv("AWS_SECRET_NAME", "llm-gateway/credentials")

    try:
        client = boto3.client(
            "secretsmanager",
            region_name=region_name,
            endpoint_url=endpoint_url,
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test")
        )
        response = client.get_secret_value(SecretId=secret_name)
        secret_string = response.get("SecretString", "{}")
        return json.loads(secret_string)
    except Exception:
        return {}


class Settings:
    def __init__(self):
        secrets = fetch_aws_secrets()

        self.app_env = os.getenv("APP_ENV", "development")
        self.app_port = int(os.getenv("APP_PORT", "8000"))

        self.redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/1")

        self.postgres_host = os.getenv("POSTGRES_HOST", "localhost")
        self.postgres_port = int(os.getenv("POSTGRES_PORT", "5433"))
        self.postgres_db = os.getenv("POSTGRES_DB", "llm_gateway")
        self.postgres_user = os.getenv("POSTGRES_USER", "gateway_user")
        self.postgres_password = secrets.get(
            "POSTGRES_PASSWORD",
            os.getenv("POSTGRES_PASSWORD", "gw_pgvector_secret_2026")
        )

        self.kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        self.kafka_telemetry_topic = os.getenv("KAFKA_TELEMETRY_TOPIC", "llm.gateway.telemetry")
        self.kafka_consumer_group = os.getenv("KAFKA_CONSUMER_GROUP", "llm-telemetry-writer")

        self.openai_base_url = os.getenv("OPENAI_BASE_URL", "http://localhost:8001/openai/v1")
        self.anthropic_base_url = os.getenv("ANTHROPIC_BASE_URL", "http://localhost:8001/anthropic/v1")
        self.fallback_base_url = os.getenv("FALLBACK_BASE_URL", "http://localhost:8001/fallback/v1")

        self.openai_api_key = secrets.get("OPENAI_API_KEY", os.getenv("OPENAI_API_KEY", "sk-openai-sim"))
        self.anthropic_api_key = secrets.get("ANTHROPIC_API_KEY", os.getenv("ANTHROPIC_API_KEY", "sk-ant-sim"))
        self.fallback_api_key = secrets.get("FALLBACK_API_KEY", os.getenv("FALLBACK_API_KEY", "sk-fallback-sim"))

        raw_client_keys = secrets.get(
            "GATEWAY_CLIENT_KEYS",
            os.getenv("GATEWAY_CLIENT_KEYS", "gw-live-vishal-dev-key,gw-live-loadtest-key")
        )
        self.gateway_client_keys = set()
        for key in raw_client_keys.split(","):
            cleaned = key.strip()
            if cleaned:
                self.gateway_client_keys.add(cleaned)

        self.gateway_admin_key = secrets.get(
            "GATEWAY_ADMIN_KEY",
            os.getenv("GATEWAY_ADMIN_KEY", "gw-admin-master-key-2026")
        )

        self.rate_limit_rpm = int(os.getenv("RATE_LIMIT_RPM", "3000"))
        self.rate_limit_tpm = int(os.getenv("RATE_LIMIT_TPM", "1000000"))

        self.circuit_failure_threshold = int(os.getenv("CIRCUIT_FAILURE_THRESHOLD", "4"))
        self.circuit_recovery_seconds = int(os.getenv("CIRCUIT_RECOVERY_SECONDS", "15"))
        self.circuit_window_seconds = int(os.getenv("CIRCUIT_WINDOW_SECONDS", "60"))

        self.semantic_cache_enabled = os.getenv("SEMANTIC_CACHE_ENABLED", "true").lower() == "true"
        self.semantic_similarity_threshold = float(os.getenv("SEMANTIC_SIMILARITY_THRESHOLD", "0.80"))
        self.cache_ttl_seconds = int(os.getenv("CACHE_TTL_SECONDS", "3600"))
        self.embedding_provider = os.getenv("EMBEDDING_PROVIDER", "local")
        self.guardrails_enabled = os.getenv("GUARDRAILS_ENABLED", "true").lower() == "true"


settings = Settings()
