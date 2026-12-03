# GenAI Engineering with Databricks — DylFintech

![DylFintech](images/dylfintech-logo.png)

A hands-on workshop using fictional banking data to explore foundation models, RAG, agents, Genie, MCP, A2A, HITL, evaluation and deployment.

![Workshop architecture](images/architecture.png)

## Repository layout

```text
00-setup/                         # Configuration and data setup
01-rag/                           # Foundation models, parsing, AI Search and RAG
02-ai-agents/                     # Tool calling, Genie, MCP, A2A and HITL
03-evaluation-and-observability/   # MLflow and token analytics
04-deployment/                    # Agent and Genie app deployment
apps/                             # Deployable source folders
datasets/                         # raw, docs, evaluation
images/                           # Workshop graphics
```

## Getting started

1. Clone or import the full repository into Databricks. This supplemental package is intended to be merged into the existing repository.
2. Set workspace-specific endpoints in `00-setup/01-configuration.ipynb`. Run `02-data-setup.ipynb` and upload datasets to `/Volumes/dylfintech/genai/datasets/` when instructed.
3. Run the RAG notebooks in order, including creation of the AI Search endpoint and Delta Sync index.
4. Configure Genie with the banking tables and join relationships. Update `GENIE_SPACE_ID` in configuration. Managed MCP requires workspace availability and enablement.
5. Before A2A, deploy `apps/a2a-knowledge-agent` following `04-deployment/01-agent-deployment.ipynb`. Configure its app.yaml with the actual app URL, model and search resources. Grant the app identity access. Use `/api/.well-known/agent-card.json` for discovery and the returned URL for invocation.
6. Run HITL, MLflow evaluation and token analytics. Deploy the Genie app following `04-deployment/02-databricks-apps.ipynb`. Add the Genie resource with key `genie-space` and grant required warehouse/table access.

## Applications

- `genie-conversational-app`: Streamlit UI with Genie conversation history and query results.
- `a2a-knowledge-agent`: FastAPI service using indexed PDFs and a foundation model. Minimal A2A 0.3 JSON-RPC demonstration, not a full protocol implementation. This is the RAG-backed knowledge agent, not the separately discussed Genie-backed A2A SDK example.

## Notes

All banking data is synthetic. Do not use this demo for actual lending decisions or real customer data. Never commit credentials. App service principal access is not per-user authorization. Workspace feature availability, quotas and SDK versions may vary. Root requirements are a convenience list, not a tested lockfile; each app has its own requirements. Deployment notebooks and app Python files were checked locally for structure and syntax, not executed in Databricks.

MIT license is proposed for the original workshop code; review the copyright holder before publishing.
