# Multi-Agent AI System — Automated Web App Development

## Architecture

```
User Input
    ↓
[Orchestrator]         → publishes to: agent.input
    ↓
[Specs Agent]          → consumes: agent.input   | produces: agent.specs
    ↓
[Developer Agent]      → consumes: agent.specs   | produces: agent.code
    ↓
[Tester Agent]         → consumes: agent.code    | produces: agent.tests
    ↓
[Deployer Agent]       → consumes: agent.tests   | produces: agent.deploy
    ↓
[Output Service]       → consumes: agent.deploy  | writes files to /output
```

## Setup

1. Add your Groq API key to `.env`:
```
GROQ_API_KEY=your_key_here
```

2. Start all services:
```bash
docker-compose up --build
```

3. In a separate terminal, run the orchestrator:
```bash
cd orchestrator
pip install -r ../specs-agent/requirements.txt
python main.py
```

4. Type your app description when prompted. Watch the agents work in the logs.

5. Find your generated project in `./output/{project_id}/`

## Output Structure

```
output/{project_id}/
├── specs.json              ← Agent 1 output
├── app/                    ← Agent 2 output (your web app)
├── tests/                  ← Agent 3 output
├── quality_report.json     ← Agent 3 quality report
├── deploy/                 ← Agent 4 output
│   ├── Dockerfile
│   ├── docker-compose.yml
│   ├── .github/workflows/ci.yml
│   ├── deploy.sh
│   └── summary.json
└── README.md
```

## Models Used

| Agent | Model | Reason |
|-------|-------|--------|
| Specs Agent | llama-3.3-70b-versatile | Best for reasoning & architecture |
| Developer Agent | llama-3.3-70b-versatile | Best for code generation |
| Tester Agent | llama3-8b-8192 | Fast, sufficient for test templates |
| Deployer Agent | llama3-8b-8192 | Fast, sufficient for Dockerfile generation |
