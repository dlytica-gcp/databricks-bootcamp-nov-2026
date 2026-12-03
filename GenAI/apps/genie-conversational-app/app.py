import os
import streamlit as st
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
space = os.environ["GENIE_SPACE_ID"]
st.title("DylFintech | Banking analytics")
if st.button("New conversation"):
    st.session_state.clear()
st.session_state.setdefault("history", [])
for role, content in st.session_state.history:
    with st.chat_message(role): st.write(content)
if q := st.chat_input("Ask about synthetic banking data"):
    st.session_state.history.append(("user", q))
    with st.chat_message("user"): st.write(q)
    with st.chat_message("assistant"):
        try:
            if st.session_state.get("conversation_id"):
                r = w.genie.create_message_and_wait(space_id=space,conversation_id=st.session_state.conversation_id,content=q)
            else:
                r = w.genie.start_conversation_and_wait(space_id=space,content=q)
            st.session_state.conversation_id = r.conversation_id
            parts = []
            for a in r.attachments or []:
                if a.text: parts.append(a.text.content)
                if a.query:
                    parts.append("SQL:\n```sql\n"+a.query.query+"\n```")
                    try:
                        result = w.genie.get_message_attachment_query_result(space_id=space,conversation_id=r.conversation_id,message_id=r.message_id,attachment_id=a.attachment_id)
                        stmt = result.statement_response
                        cols = [c.name for c in stmt.manifest.schema.columns]
                        rows = stmt.result.data_array or []
                        import pandas as pd
                        parts.append(pd.DataFrame(rows,columns=cols).to_markdown(index=False))
                    except Exception as e: parts.append("Query result unavailable: "+str(e))
            answer = "\n\n".join(parts) or str(r.status)
            st.write(answer)
            st.session_state.history.append(("assistant",answer))
        except Exception as e: st.error(str(e))
