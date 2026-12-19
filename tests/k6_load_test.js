import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.GATEWAY_URL || 'http://host.docker.internal:8000';
const API_KEY = __ENV.GATEWAY_KEY || 'gw-live-loadtest-key';

const SEED_PROMPTS = [
  'Explain how Redis Lua scripts guarantee atomic token bucket rate limiting in distributed systems',
  'How does pgvector HNSW index accelerate cosine similarity lookups in PostgreSQL',
  'Explain Kafka consumer group partition rebalancing and idempotent writes',
  'What is the difference between CLOSED OPEN and HALF_OPEN states in a circuit breaker',
  'How does Server Sent Events streaming work in FastAPI async endpoints'
];

const PARAPHRASED_PROMPTS = [
  'How do Redis Lua scripts guarantee atomic token bucket rate limiting across distributed servers?',
  'Explain how a pgvector HNSW index speeds up cosine similarity search in PostgreSQL',
  'How does Kafka consumer group partition rebalancing work with idempotent database writes?',
  'Explain the difference between CLOSED, OPEN, and HALF_OPEN circuit breaker states',
  'How does Server-Sent Events SSE streaming work inside FastAPI async endpoints?'
];

export const options = {
  scenarios: {
    sustained_550_rps: {
      executor: 'constant-arrival-rate',
      rate: 550,
      timeUnit: '1s',
      duration: '20s',
      preAllocatedVUs: 60,
      maxVUs: 160,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<25'],
  },
};

export function setup() {
  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${API_KEY}`,
  };

  for (let i = 0; i < SEED_PROMPTS.length; i++) {
    const payload = JSON.stringify({
      model: 'gpt-4o-mini',
      messages: [{ role: 'user', content: SEED_PROMPTS[i] }],
      temperature: 0.2,
    });
    http.post(`${BASE_URL}/v1/chat/completions`, payload, { headers });
  }
}

export default function () {
  const idx = __ITER % SEED_PROMPTS.length;
  const useParaphrase = (__VU + __ITER) % 5 === 0;
  const promptText = useParaphrase ? PARAPHRASED_PROMPTS[idx] : SEED_PROMPTS[idx];

  const payload = JSON.stringify({
    model: 'gpt-4o-mini',
    messages: [{ role: 'user', content: promptText }],
    temperature: 0.2,
  });

  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${API_KEY}`,
  };

  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, { headers });

  check(res, {
    'status is 200': (r) => r.status === 200,
    'cache hit bypassed upstream': (r) =>
      r.headers['X-Cache-Status'] === 'HIT-L1-REDIS' ||
      r.headers['X-Cache-Status'] === 'HIT-L2-PGVECTOR',
  });
}
