"""
Multi-Agent System — Specs Agent (Agent 1)
──────────────────────────────────────────
Consumes a structured project payload from "agent.input".
The payload contains two keys:
  - "project_info"    : form data filled by the user
  - "recommendations" : AI-generated tech stack recommendations

The agent uses LangChain + Groq to synthesize both into a clean,
developer-ready spec JSON and publishes it to "agent.specs".
"""

import json
import os
import time

from confluent_kafka import Consumer, Producer
from langchain_groq import ChatGroq
from langchain.prompts import PromptTemplate
from langchain_core.output_parsers import StrOutputParser

# ── Config ──────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INPUT_TOPIC  = os.getenv("INPUT_TOPIC",  "agent.input")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "agent.specs")
GROQ_API_KEY = os.getenv("GROQ_API_KEY")
GROQ_MODEL   = os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")

# ── ANSI colours ─────────────────────────────────────────────────────────────
RESET = "\033[0m"; BOLD = "\033[1m"; GREEN = "\033[32m"
CYAN  = "\033[36m"; YELLOW = "\033[33m"; RED = "\033[31m"; DIM = "\033[2m"

def log_header(label):
    bar = "─" * max(0, 50 - len(label))
    print(f"\n{CYAN}{BOLD}┌─── {label} {bar}{RESET}")

def log_field(key, value):
    print(f"{CYAN}│  {RESET}{YELLOW}{key}{RESET}{DIM} → {RESET}{value}")

def log_success(msg):
    print(f"{CYAN}│  {RESET}{GREEN}✔  {msg}{RESET}")

def log_error(msg):
    print(f"{CYAN}│  {RESET}{RED}✖  {msg}{RESET}")

def log_footer():
    print(f"{CYAN}└{'─' * 55}{RESET}")


# ── LangChain setup ──────────────────────────────────────────────────────────
llm = ChatGroq(api_key=GROQ_API_KEY, model=GROQ_MODEL, temperature=0.2) if GROQ_API_KEY else None

SPECS_PROMPT = PromptTemplate.from_template("""
You are a senior software architect. You receive a project form filled by a user
AND the AI-generated tech stack recommendations. Synthesize both into a
clean, developer-ready specification.

--- PROJECT INFO (from user) ---
{project_info}

--- TECH STACK RECOMMENDATIONS (from AI) ---
{recommendations}

Return ONLY a valid JSON object with this exact structure, no markdown, no explanation:
{{
  "project_name": "string",
  "description": "string — 2 sentences max",
  "problem_statement": "string — what problem does this solve",
  "target_users": "string",
  "backend": {{
    "framework": "chosen framework e.g. Express/Node.js or Flask",
    "language": "JavaScript or Python",
    "api_style": "REST or GraphQL",
    "endpoints": [
      {{ "method": "GET|POST|PUT|DELETE", "path": "/example", "description": "what it does" }}
    ]
  }},
  "database": {{
    "type": "PostgreSQL or MySQL or SQLite or MongoDB",
    "orm": "Sequelize or Prisma or SQLAlchemy",
    "tables": [
      {{ "name": "table_name", "fields": ["field1", "field2"] }}
    ]
  }},
  "auth": {{
    "method": "JWT or OAuth2 or None",
    "details": "brief explanation"
  }},
  "features": ["feature 1", "feature 2", "..."],
  "use_cases": ["use case 1", "use case 2"],
  "non_functional": {{
    "expected_users": "string",
    "performance_target": "string",
    "security_level": "string"
  }},
  "deployment": {{
    "docker": true,
    "cloud": true,
    "environment": "dev_production"
  }},
  "api_docs": true
}}
""")

chain = (SPECS_PROMPT | llm | StrOutputParser()) if llm else None


def generate_specs(project_info: dict, recommendations: dict) -> dict:
    if chain is None:
        log_error("GROQ_API_KEY not set — cannot generate specs")
        return {}
    try:
        raw = chain.invoke({
            "project_info":    json.dumps(project_info, indent=2),
            "recommendations": json.dumps(recommendations, indent=2),
        })
        raw = raw.strip().removeprefix("```json").removeprefix("```").removesuffix("```").strip()
        return json.loads(raw)
    except Exception as e:
        log_error(f"Specs generation failed — {e}")
        return {"error": str(e)}


def make_consumer():
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "specs-agent-group",
        "auto.offset.reset": "earliest",
    })

def make_producer():
    return Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})

def delivery_callback(err, msg):
    if err:
        log_error(f"Kafka delivery failed — {err}")
    else:
        log_success(f"delivered to {msg.topic()} [partition {msg.partition()}]")


def run():
    log_header("SPECS AGENT — starting")
    log_field("kafka",     KAFKA_BOOTSTRAP_SERVERS)
    log_field("consuming", INPUT_TOPIC)
    log_field("producing", OUTPUT_TOPIC)
    log_field("model",     GROQ_MODEL)
    log_footer()

    consumer = make_consumer()
    producer = make_producer()
    consumer.subscribe([INPUT_TOPIC])

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                log_error(f"consumer error — {msg.error()}")
                continue

            log_header("SPECS AGENT — message received")
            try:
                payload = json.loads(msg.value().decode("utf-8"))

                # ── extract the two input blocks ──────────────────────────
                project_info    = payload.get("project_info", {})
                recommendations = payload.get("recommendations", {})
                project_id      = payload.get("project_id", "unknown")

                log_field("project_id",   project_id)
                log_field("project_name", project_info.get("project_name", "?"))
                log_field("backend",      recommendations.get("techStack", {}).get("backend", "?"))
                log_field("database",     recommendations.get("techStack", {}).get("database", "?"))
                log_field("auth",         recommendations.get("techStack", {}).get("authMethod", "?"))

                specs = generate_specs(project_info, recommendations)

                if "error" not in specs:
                    log_success(f"specs generated: {specs.get('project_name', '?')}")
                    log_success(f"endpoints defined: {len(specs.get('backend', {}).get('endpoints', []))}")
                    log_success(f"tables defined: {len(specs.get('database', {}).get('tables', []))}")
                else:
                    log_error(f"specs error: {specs['error']}")

                # ── enrich payload and forward ────────────────────────────
                payload["specs"] = specs
                producer.produce(
                    topic=OUTPUT_TOPIC,
                    key=project_id.encode("utf-8"),
                    value=json.dumps(payload).encode("utf-8"),
                    callback=delivery_callback,
                )
                producer.flush(timeout=10)

            except Exception as e:
                log_error(f"failed to process message — {e}")

            log_footer()

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    time.sleep(5)
    run()
