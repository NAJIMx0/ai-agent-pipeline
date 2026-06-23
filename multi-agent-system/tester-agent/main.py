"""
Multi-Agent System — Tester Agent (Agent 3)
────────────────────────────────────────────
Consumes generated code from "agent.code", uses LangChain + Groq Llama 8b
to generate unit tests, detect issues, and produce a quality report,
then publishes to "agent.tests" for the Deployer Agent.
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
INPUT_TOPIC  = os.getenv("INPUT_TOPIC",  "agent.code")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "agent.tests")
GROQ_API_KEY = os.getenv("GROQ_API_KEY")
GROQ_MODEL   = os.getenv("GROQ_MODEL", "llama3-8b-8192")   # lighter model — enough for tests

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

TESTER_PROMPT = PromptTemplate.from_template("""
You are a QA engineer. Review the generated code and produce tests and a quality report.

Project name: {project_name}
Generated files:
{files_summary}

Return ONLY a valid JSON object, no markdown, no explanation:
{{
  "quality_score": 0-100,
  "issues_found": [
    {{
      "file": "filename",
      "issue": "description",
      "severity": "low|medium|high"
    }}
  ],
  "test_files": [
    {{
      "path": "test file path",
      "content": "complete test file content"
    }}
  ],
  "report": {{
    "summary": "2 sentence overall assessment",
    "passed": ["list of things done well"],
    "failed": ["list of issues to fix"],
    "recommendation": "single most important fix"
  }}
}}
""")

chain = (TESTER_PROMPT | llm | StrOutputParser()) if llm else None


def generate_tests(project_name: str, code: dict) -> dict:
    if chain is None:
        log_error("GROQ_API_KEY not set — cannot generate tests")
        return {}
    try:
        # Build a summary of files (not full content — saves tokens)
        files = code.get("files", [])
        files_summary = "\n".join(
            f"- {f['path']} ({len(f.get('content', ''))} chars)"
            for f in files[:10]  # limit to first 10 files
        )

        raw = chain.invoke({
            "project_name": project_name,
            "files_summary": files_summary,
        })
        raw = raw.strip().removeprefix("```json").removeprefix("```").removesuffix("```").strip()
        return json.loads(raw)
    except Exception as e:
        log_error(f"Test generation failed — {e}")
        return {"error": str(e)}


def make_consumer():
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "tester-agent-group",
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
    log_header("TESTER AGENT — starting")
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

            log_header("TESTER AGENT — message received")
            try:
                payload      = json.loads(msg.value().decode("utf-8"))
                project_id   = payload.get("project_id", "unknown")
                specs        = payload.get("specs", {})
                code         = payload.get("code", {})
                project_name = specs.get("project_name", "unknown")

                log_field("project_id",   project_id)
                log_field("project_name", project_name)
                log_field("files_to_test", str(len(code.get("files", []))))

                tests = generate_tests(project_name, code)
                score = tests.get("quality_score", "?")
                log_success(f"quality score: {score}/100")
                log_success(f"test files generated: {len(tests.get('test_files', []))}")

                payload["tests"] = tests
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
