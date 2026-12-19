from app.services.embeddings import build_local_embedding, cosine_similarity

ROUTE_EXEMPLARS = {
    "coding": [
        "write python code function algorithm debug sql query class api",
        "implement binary search linked list docker kubernetes script bug fix",
        "refactor backend service typescript javascript golang rust code"
    ],
    "reasoning_analysis": [
        "analyze system architecture tradeoffs distributed consensus theorem",
        "compare pros and cons evaluate root cause step by step reasoning",
        "design scalable microservice architecture database sharding replication"
    ],
    "summarization_extraction": [
        "summarize this article document meeting notes into bullet points",
        "extract key entities json fields action items tldr summary"
    ],
    "general_fast": [
        "hello quick question capital city simple definition greeting",
        "what time short answer basic fact translate sentence"
    ]
}

ROUTE_TARGETS = {
    "coding": {
        "model": "gpt-4o",
        "providers": ["openai", "anthropic", "fallback"]
    },
    "reasoning_analysis": {
        "model": "claude-3-5-sonnet",
        "providers": ["anthropic", "openai", "fallback"]
    },
    "summarization_extraction": {
        "model": "gpt-4o-mini",
        "providers": ["openai", "fallback", "anthropic"]
    },
    "general_fast": {
        "model": "gpt-4o-mini",
        "providers": ["openai", "fallback", "anthropic"]
    }
}

EXPLICIT_MODEL_PROVIDERS = {
    "gpt-4o": ["openai", "anthropic", "fallback"],
    "gpt-4o-mini": ["openai", "fallback", "anthropic"],
    "claude-3-5-sonnet": ["anthropic", "openai", "fallback"],
    "llama-3-8b-fallback": ["fallback", "openai", "anthropic"]
}

MODEL_PRICING_PER_1K = {
    "gpt-4o": {"input": 0.0025, "output": 0.0100},
    "gpt-4o-mini": {"input": 0.00015, "output": 0.0006},
    "claude-3-5-sonnet": {"input": 0.0030, "output": 0.0150},
    "llama-3-8b-fallback": {"input": 0.00005, "output": 0.0001}
}


class SemanticRouter:
    def __init__(self):
        self.route_vectors = {}
        for category, phrases in ROUTE_EXEMPLARS.items():
            vectors = []
            for phrase in phrases:
                vectors.append(build_local_embedding(phrase))
            self.route_vectors[category] = vectors

    def select_route(self, requested_model: str, prompt_text: str, prompt_embedding: list) -> dict:
        if requested_model and requested_model not in ("auto", "semantic-router"):
            providers = EXPLICIT_MODEL_PROVIDERS.get(
                requested_model,
                ["openai", "anthropic", "fallback"]
            )
            return {
                "category": "explicit_model",
                "routed_model": requested_model,
                "providers": providers
            }

        lowered = prompt_text.lower()
        if "```" in lowered or "def " in lowered or "select " in lowered:
            target = ROUTE_TARGETS["coding"]
            return {
                "category": "coding",
                "routed_model": target["model"],
                "providers": target["providers"]
            }

        best_category = "general_fast"
        best_score = -1.0

        for category, exemplar_vectors in self.route_vectors.items():
            for exemplar_vec in exemplar_vectors:
                score = cosine_similarity(prompt_embedding, exemplar_vec)
                if score > best_score:
                    best_score = score
                    best_category = category

        if best_score < 0.18:
            best_category = "general_fast"

        target = ROUTE_TARGETS[best_category]
        return {
            "category": best_category,
            "routed_model": target["model"],
            "providers": target["providers"]
        }

    def estimate_cost_usd(self, model_name: str, prompt_tokens: int, completion_tokens: int) -> float:
        pricing = MODEL_PRICING_PER_1K.get(
            model_name,
            {"input": 0.0005, "output": 0.0015}
        )
        input_cost = (prompt_tokens / 1000.0) * pricing["input"]
        output_cost = (completion_tokens / 1000.0) * pricing["output"]
        return round(input_cost + output_cost, 8)


semantic_router = SemanticRouter()
