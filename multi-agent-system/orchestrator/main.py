"""
Multi-Agent System — Orchestrator
──────────────────────────────────
Receives the structured payload from your frontend/form system:
  {
    "project_info":    { ... },   ← from user form
    "recommendations": { ... }    ← from your AI recommendation service
  }

Wraps it with a project_id and publishes to "agent.input".
Can be triggered via CLI (for testing) or called as a function from another service.
"""

import json
import os
import uuid
import time

from confluent_kafka import Producer

# ── Config ──────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INPUT_TOPIC = "agent.input"

RESET = "\033[0m"; BOLD = "\033[1m"; GREEN = "\033[32m"
CYAN  = "\033[36m"; YELLOW = "\033[33m"; RED = "\033[31m"

def log(msg):
    print(f"{CYAN}{BOLD}[ORCHESTRATOR]{RESET} {msg}")


def make_producer():
    return Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})


def submit_project(project_info: dict, recommendations: dict) -> str:
    """
    Call this function from your existing service when recommendations are ready.
    Returns the project_id so you can track the output.
    """
    project_id = str(uuid.uuid4())[:8]

    payload = {
        "project_id":      project_id,
        "timestamp":       time.time(),
        "project_info":    project_info,
        "recommendations": recommendations,
    }

    producer = make_producer()
    producer.produce(
        topic=INPUT_TOPIC,
        key=project_id.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
    )
    producer.flush(timeout=10)

    log(f"project '{project_info.get('project_name', '?')}' submitted — ID: {project_id}")
    log(f"stack: {recommendations.get('techStack', {}).get('backend', '?')} + {recommendations.get('techStack', {}).get('database', '?')}")
    log(f"output will appear at: /output/{project_id}/")
    return project_id


# ── CLI mode — for testing with the example payload ──────────────────────────
if __name__ == "__main__":

    # This is the exact payload from your system
    EXAMPLE_PROJECT_INFO = {
        "project_name": "Inventory Manager API",
        "description": "API publique permettant à des partenaires B2B de consulter et gérer leur stock en temps quasi réel sur plusieurs entrepôts.",
        "problem_statement": "Les partenaires n'ont aujourd'hui aucun moyen automatisé de connaître le niveau de stock disponible avant de passer commande.",
        "target_users": "public_api",
        "backend_type": "rest_api",
        "functional_requirements": {
            "core_features": {
                "authentication": True,
                "crud_operations": True,
                "logging_system": True,
                "api_docs": True
            },
            "use_cases": [
                "Un partenaire consulte le stock disponible via l'API",
                "Un administrateur met à jour les quantités en stock",
                "Le système journalise chaque modification de stock",
                "Un partenaire reçoit une erreur claire si le produit n'existe pas"
            ]
        },
        "non_functional_requirements": {
            "expected_users": "100000000",
            "api_performance": "standard_5000ms",
            "security_level": "basic_jwt"
        },
        "budget_deployment": {
            "docker": True,
            "deployment_type": "cloud"
        }
    }

    EXAMPLE_RECOMMENDATIONS = {
        "architecture": {
            "pattern": "microservices",
            "apiStyle": "rest",
            "reasoning": "Given the high expected user count (100M+), a microservices architecture is necessary."
        },
        "techStack": {
            "backend": "node.js",
            "orm": "sequelize",
            "database": "postgresql",
            "authMethod": "basic_jwt"
        },
        "infrastructure": {
            "deployment": "cloud",
            "docker": True,
            "cicd": "jenkins"
        },
        "security": {
            "level": "basic_jwt",
            "notes": "Basic JWT sufficient for non-sensitive data."
        }
    }

    print(f"\n{CYAN}{BOLD}╔══════════════════════════════════════════╗")
    print(f"║   Multi-Agent Web App Generator          ║")
    print(f"╚══════════════════════════════════════════╝{RESET}\n")

    project_id = submit_project(EXAMPLE_PROJECT_INFO, EXAMPLE_RECOMMENDATIONS)

    print(f"\n{GREEN}✔ Pipeline started! Project ID: {project_id}{RESET}")
    print(f"{GREEN}✔ The 4 agents are now processing...{RESET}\n")
