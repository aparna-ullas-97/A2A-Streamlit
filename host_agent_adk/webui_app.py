import os, sys, uuid, asyncio
import streamlit as st
import nest_asyncio
import requests

nest_asyncio.apply()

# make sure local host package is importable
HERE = os.path.dirname(__file__)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from host.agent import HostAgent

# 👉 build your HostAgent (with or without remote agent URLs)
REMOTE_URLS = [
    "http://localhost:10002",
    "http://localhost:10003",
    "http://localhost:10004",
]

if "HOST" not in st.session_state:
    loop = asyncio.get_event_loop()
    try:
        st.session_state.HOST = loop.run_until_complete(
            HostAgent.create(remote_agent_addresses=REMOTE_URLS)
        )
    except Exception:
        st.session_state.HOST = HostAgent()

HOST = st.session_state.HOST

# ────────────────────────────────
# Streamlit UI
# ────────────────────────────────
st.set_page_config(page_title="A2A Host Console", layout="wide")
st.title("Pickleball Court Agent")

# Session bootstrap
if "session_id" not in st.session_state:
    st.session_state.session_id = str(uuid.uuid4())
if "chat" not in st.session_state:
    st.session_state.chat = []


# helper to consume HostAgent.stream
async def consume_stream(q: str, sid: str) -> str:
    final = ""
    async for event in HOST.stream(q, sid):
        if event.get("is_task_complete"):
            final = event.get("content") or event.get("text") or ""
    return final

def run_stream(q: str) -> str:
    return asyncio.get_event_loop().run_until_complete(
        consume_stream(q, st.session_state.session_id)
    )

# chat input
prompt = st.chat_input("Type a message for the Host Agent…")
if prompt:
    # Add user message
    st.session_state.chat.append(("user", prompt))

    # Reserve a placeholder for assistant's reply inline
    with st.chat_message("assistant"):
        placeholder = st.empty()
    with placeholder.container():
        with st.spinner("Processing Request…"):
            reply = run_stream(prompt)

        # Replace spinner with reply
        placeholder.write(reply)

        # Run agent
        reply = run_stream(prompt)

        # Replace spinner with the actual reply
        placeholder.write(reply)

    # Save the assistant reply in history AFTER showing it
    st.session_state.chat.append(("assistant", reply))

# ────────────────────────────────
# Sidebar controls
# ────────────────────────────────
st.sidebar.subheader("Controls")

def quick(q: str):
    st.session_state.chat.append(("user", f"(Quick) {q}"))
    with st.spinner("Running…"):
        reply = run_stream(q)
    st.session_state.chat.append(("assistant", reply))
    st.rerun()

# Example quick button
st.sidebar.button("Court Availabilities", on_click=lambda: quick("/other next 3 slots"))
# Reset conversation
st.sidebar.button(
    "New Session",
    on_click=lambda: st.session_state.update(session_id=str(uuid.uuid4()), chat=[])
)


# 🔹 NFT API fetch
def get_nft_token_from_file() -> str:
    """Read NFT token id from token.txt"""
    try:
        with open("/Users/rameshsubramani/Desktop/A2A/host_agent_adk/host/token.txt", "r") as f:
            return f.read().strip()
    except Exception:
        return ""

def fetch_nft_data(nft_id: str, latest: bool = False) -> dict:
    """Call NFT API and return response JSON"""
    try:
        url = "http://localhost:20007/api/get-nft-token-chain-data"
        params = {"nft": nft_id}
        if latest:
            params["latest"] = "true"
        resp = requests.get(
            url,
            params=params,
            headers={"accept": "application/json"},
            timeout=10
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        return {"error": str(e)}

# st.sidebar.subheader("NFT Data")

nft_id = get_nft_token_from_file()
if not nft_id:
    st.sidebar.write("⚠️ token.txt not found")

latest_only = False

if st.sidebar.button("History Records"):
    if not nft_id:
        st.warning("No NFT ID found in token.txt")
    else:
        with st.spinner("Fetching NFT data…"):
            nft_resp = fetch_nft_data(nft_id, latest_only)
        st.session_state.chat.append(("user", f"(NFT Request) {nft_id}"))
        st.session_state.chat.append(("assistant_json", nft_resp))  # 👈 mark as JSON
        st.rerun()

# render past messages
for role, msg in st.session_state.chat:
    if role == "assistant_json":
        st.chat_message("assistant").json(msg)   # 👈 pretty JSON
    else:
        st.chat_message(role).write(msg)

# Initialize session state for inject_fake if not set
if "inject_fake" not in st.session_state:
    st.session_state.inject_fake = False

# Checkbox directly bound to session state
st.sidebar.checkbox("Inject Fake Response", key="inject_fake")

# Apply to Host
HOST.inject_fake = st.session_state.inject_fake

# Show current state
# st.sidebar.write(f"Fake Injection: {'ON' if HOST.inject_fake else 'OFF'}")

