"""
Multi-Agent System — Developer Agent (Agent 2)
───────────────────────────────────────────────
Consumes specs JSON from "agent.specs".
Specs now contain real endpoints, tables, auth method, ORM, etc.
from the Specs Agent synthesis. Generates production-ready code.
Publishes to "agent.code".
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
INPUT_TOPIC  = os.getenv("INPUT_TOPIC",  "agent.specs")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "agent.code")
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

DEVELOPER_PROMPT = PromptTemplate.from_template("""
You are a senior backend developer. Generate a complete, production-ready REST API
based on the detailed specification below. Write real, working code — not placeholders.

=== SPECIFICATION ===
Project: {project_name}
Description: {description}
Backend: {backend_framework} ({language})
Database: {database_type} with {orm}
Auth: {auth_method}
API docs: {api_docs}

Endpoints to implement:
{endpoints}

Database tables:
{tables}

Features:
{features}

=== OUTPUT FORMAT ===
Return ONLY a valid JSON object, no markdown, no explanation:
{{
  "structure": {{
    "folders": ["src", "src/routes", "src/models", "src/middleware", "src/config"],
    "files": ["list of all file paths"]
  }},
  "files": [
    {{
      "path": "relative/file/path.js",
      "content": "complete working file content — no placeholder comments like // TODO"
    }}
  ],
  "setup_instructions": [
    "npm install",
    "cp .env.example .env",
    "npx sequelize db:migrate",
    "npm start"
  ]
}}

Generate at minimum these files:
- src/app.js (or app.py) — main application entry point
- src/config/database.js — DB connection
- src/models/ — one model file per table
- src/routes/ — one route file per resource
- src/middleware/auth.js — JWT middleware
- src/middleware/logger.js — request logging
- .env.example
- package.json (or requirements.txt)
- README.md with setup instructions
""")

chain = (DEVELOPER_PROMPT | llm | StrOutputParser()) if llm else None


def generate_code(specs: dict) -> dict:
    if chain is None:
        log_error("GROQ_API_KEY not set — cannot generate code")
        return {}
    try:
        backend  = specs.get("backend", {})
        database = specs.get("database", {})
        auth     = specs.get("auth", {})

        endpoints_str = "\n".join(
            f"  {e.get('method','GET')} {e.get('path','/')} — {e.get('description','')}"
            for e in backend.get("endpoints", [])
        )
        tables_str = "\n".join(
            f"  {t.get('name','?')}: {', '.join(t.get('fields', []))}"
            for t in database.get("tables", [])
        )

        raw = chain.invoke({
            "project_name":      specs.get("project_name", "API"),
            "description":       specs.get("description", ""),
            "backend_framework": backend.get("framework", "Express/Node.js"),
            "language":          backend.get("language", "JavaScript"),
            "database_type":     database.get("type", "PostgreSQL"),
            "orm":               database.get("orm", "Sequelize"),
            "auth_method":       auth.get("method", "JWT"),
            "api_docs":          str(specs.get("api_docs", True)),
            "endpoints":         endpoints_str or "CRUD endpoints for main resources",
            "tables":            tables_str or "infer from description",
            "features":          "\n".join(f"  - {f}" for f in specs.get("features", [])),
        })

        raw = raw.strip().removeprefix("```json").removeprefix("```").removesuffix("```").strip()
        return json.loads(raw)

    except Exception as e:
        log_error(f"Code generation failed — {e}")
        return {"error": str(e)}


def make_consumer():
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "developer-agent-group",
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
    log_header("DEVELOPER AGENT — starting")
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

            log_header("DEVELOPER AGENT — message received")
            try:
                payload    = json.loads(msg.value().decode("utf-8"))
                project_id = payload.get("project_id", "unknown")
                specs      = payload.get("specs", {})
                backend    = specs.get("backend", {})
                database   = specs.get("database", {})

                log_field("project_id",  project_id)
                log_field("project",     specs.get("project_name", "?"))
                log_field("framework",   backend.get("framework", "?"))
                log_field("database",    database.get("type", "?"))
                log_field("orm",         database.get("orm", "?"))
                log_field("auth",        specs.get("auth", {}).get("method", "?"))
                log_field("endpoints",   str(len(backend.get("endpoints", []))))

                code = generate_code(specs)

                if "error" not in code:
                    log_success(f"generated {len(code.get('files', []))} files")
                    for f in code.get("files", []):
                        log_success(f"  {f['path']}")
                else:
                    log_error(f"code error: {code['error']}")

                payload["code"] = code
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
