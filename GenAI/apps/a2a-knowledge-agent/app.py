import os, uuid
from fastapi import FastAPI
from databricks.sdk import WorkspaceClient
from databricks.ai_search.client import AISearchClient
app = FastAPI()
@app.get("/api/.well-known/agent-card.json")
@app.get("/.well-known/agent-card.json")
def card():
    return {"name":"DylFintech knowledge agent","description":"Synthetic banking policy Q&A","url":os.environ["APP_URL"].rstrip("/")+"/api/a2a","version":"1.0","protocolVersion":"0.3.0","preferredTransport":"JSONRPC","capabilities":{"streaming":False,"pushNotifications":False},"defaultInputModes":["text/plain"],"defaultOutputModes":["text/plain"],"skills":[{"id":"policy","name":"Banking policy","description":"Answer from indexed PDFs","tags":["banking"]}]}
@app.post("/api/a2a")
@app.post("/")
def send(body: dict):
    base = {"jsonrpc":"2.0","id":body.get("id")}
    if body.get("method") != "message/send": return {**base,"error":{"code":-32601,"message":"Method not found"}}
    try:
        q = " ".join(p["text"] for p in body["params"]["message"]["parts"] if p["kind"]=="text")
        index = AISearchClient().get_index(endpoint_name=os.environ["SEARCH_ENDPOINT"],index_name=os.environ["INDEX"])
        rows = index.similarity_search(query_text=q,columns=["source","page","text"],num_results=4)["result"]["data_array"]
        context = "\n".join(f"{r[0]} p.{r[1]}: {r[2]}" for r in rows)
        client = WorkspaceClient().serving_endpoints.get_open_ai_client()
        answer = client.chat.completions.create(model=os.environ["MODEL"],messages=[{"role":"system","content":"Answer only from context. Cite source/page."},{"role":"user","content":context+"\nQuestion: "+q}]).choices[0].message.content
        return {**base,"result":{"kind":"message","messageId":str(uuid.uuid4()),"role":"agent","parts":[{"kind":"text","text":answer}]}}
    except Exception:
        return {**base,"error":{"code":-32603,"message":"Knowledge retrieval failed"}}
