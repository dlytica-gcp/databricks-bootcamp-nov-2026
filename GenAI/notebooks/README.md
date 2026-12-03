# DylFintech — GenAI Engineering with Databricks

Synthetic banking workshop. All data is fictional. No live banking actions or lending decisions.

## Run order
1. Import the whole repository into a Databricks Git folder or workspace, preserving folder names. Open Includes/01- Configuration and set endpoints and catalog.
2. Run Includes/00- Setup; upload datasets into the volume when instructed. This overwrites workshop tables only; use an isolated catalog.
3. Run module 1 notebooks 01–03. Provision the AI Search index manually as described.
4. Run module 2 notebooks 01–03. Create a Genie space and update configuration before 02. MCP requires workspace enablement.
5. Before module 2 notebook 04, run module 4 notebook 01 to deploy the knowledge service. Then run 04 and 05.
6. Run module 3 notebooks 01–02, then module 4 notebook 02 and deploy the Genie app.

Each notebook has markdown instructions and executable cells. `%run` is Databricks-specific. If your workspace requires a different relative notebook path, adjust it. Install cells may require internet access and a restart. Select chat and embedding endpoints that exist and support the required features. Use a SQL warehouse, managed AI Search, MLflow 3, Apps and enabled managed MCP where available. Free Edition quotas/permissions may prevent some demos. Do not use real customer data. App authentication and resource permissions must be configured in the workspace.

A2A service implements a minimal educational JSON-RPC message/send subset of protocol 0.3.0; it is not a complete SDK/conformance implementation. HITL uses in-memory LangGraph checkpoints and does not send messages. Token analytics measures actual example calls and optional user-supplied prices, not total billed cost. Agent deployment uses Apps rather than a full MLflow ResponsesAgent serving deployment. Dataset files are unchanged from the supplied package.

## Validation
Notebook JSON and Python syntax checked locally; Databricks-dependent cells and applications have not been executed against a live workspace. SDK/API compatibility, permissions and resource availability must be verified there.
