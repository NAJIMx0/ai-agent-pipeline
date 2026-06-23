"""
Multi-Agent System — Deployer Agent (Agent 4)
──────────────────────────────────────────────
Consumes test results from "agent.tests", uses LangChain + Groq Llama 8b
to generate Dockerfile, docker-compose, and CI/CD scripts,
then publishes the final enriched payload to "agent.deploy".
The output-service will consume "agent.deploy" and write all files to disk.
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
INPUT_TOPIC  = os.getenv("INPUT_TOPIC",  "agent.tests")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "agent.deploy")
GROQ_API_KEY = os.getenv("GROQ_API_KEY")
GROQ_MODEL   = os.getenv("GROQ_MODEL", "llama3-8b-8192")   # lightweight — templates only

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
llm = ChatGroq(api_key=GROQ_API_KEY, model=GROQ_MODEL, temperature=0.1) if GROQ_API_KEY else None

DEPLOYER_PROMPT = PromptTemplate.from_template("""
You are a DevOps engineer. Generate deployment configuration for this web application.

Project name: {project_name}
Backend framework: {backend_framework}
Frontend framework: {frontend_framework}
Database: {database_type}
Quality score from tests: {quality_score}/100

Return ONLY a valid JSON object, no markdown, no explanation:
{{
  "deployment_files": [
    {{
      "path": "Dockerfile",
      "content": "complete Dockerfile content"
    }},
    {{
      "path": "docker-compose.yml",
      "content": "complete docker-compose.yml content"
    }},
    {{
      "path": ".github/workflows/ci.yml",
      "content": "complete GitHub Actions CI/CD pipeline content"
    }},
    {{
      "path": "deploy.sh",
      "content": "bash script to build and run the app locally"
    }}
  ],
  "deployment_summary": {{
    "local_url": "http://localhost:PORT",
    "build_command": "command to build",
    "run_command": "command to run",
    "health_check": "curl or browser URL to verify it works"
  }}
}}
""")

chain = (DEPLOYER_PROMPT | llm | StrOutputParser()) if llm else None


def generate_deployment(specs: dict, tests: dict) -> dict:
    if chain is None:
        log_error("GROQ_API_KEY not set — cannot generate deployment files")
        return {}
    try:
        raw = chain.invoke({
            "project_name":       specs.get("project_name", "app"),
            "backend_framework":  specs.get("backend", {}).get("framework", "Flask"),
            "frontend_framework": specs.get("frontend", {}).get("framework", "HTML/CSS/JS"),
            "database_type":      specs.get("database", {}).get("type", "SQLite"),
            "quality_score":      tests.get("quality_score", "N/A"),
        })
        raw = raw.strip().removeprefix("```json").removeprefix("```").removesuffix("```").strip()
        return json.loads(raw)
    except Exception as e:
        log_error(f"Deployment generation failed — {e}")
        return {"error": str(e)}


def make_consumer():
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "deployer-agent-group",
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
    log_header("DEPLOYER AGENT — starting")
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

            log_header("DEPLOYER AGENT — message received")
            try:
                payload    = json.loads(msg.value().decode("utf-8"))
                project_id = payload.get("project_id", "unknown")
                specs      = payload.get("specs", {})
                tests      = payload.get("tests", {})

                log_field("project_id",    project_id)
                log_field("project_name",  specs.get("project_name", "?"))
                log_field("quality_score", str(tests.get("quality_score", "?")))

                deployment = generate_deployment(specs, tests)
                deploy_files = len(deployment.get("deployment_files", []))
                log_success(f"generated {deploy_files} deployment files")

                summary = deployment.get("deployment_summary", {})
                if summary.get("local_url"):
                    log_success(f"local URL: {summary['local_url']}")

                payload["deployment"] = deployment
                payload["status"] = "completed"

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
