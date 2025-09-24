import asyncio
import json
import os
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncIterable, List, Optional

import httpx
import nest_asyncio
from a2a.client import A2ACardResolver
from a2a.types import (
    AgentCard,
    MessageSendParams,
    SendMessageRequest,
    SendMessageResponse,
    SendMessageSuccessResponse,
    Task,
)
from dotenv import load_dotenv
from google.adk import Agent
from google.adk.agents.readonly_context import ReadonlyContext
from google.adk.artifacts import InMemoryArtifactService
from google.adk.memory.in_memory_memory_service import InMemoryMemoryService
from google.adk.runners import Runner
from google.adk.sessions import InMemorySessionService
from google.adk.tools.tool_context import ToolContext
from google.genai import types

from host.create_nft_api import APIError, mint_deploy_and_sign
from host.execute_nft import execute_and_sign, APIError
from host.verify_sign import verify_signature
from utils.node_client import NodeClient
from .config_loader import load_nft_config
from .pickleball_tools import (
    book_pickleball_court,
    list_court_availabilities,
)
from .remote_agent_connection import RemoteAgentConnections

load_dotenv()
nest_asyncio.apply()

# NFT config
nft_cfg = load_nft_config()
DEFAULT_METADATA_PATH = nft_cfg["metadata_path"]
DEFAULT_ARTIFACT_PATH = nft_cfg["artifact_path"]
DEFAULT_NFT_PASSWORD = nft_cfg["password"]
DEFAULT_TIMEOUT = nft_cfg["timeout"]
DEFAULT_NFT_DATA = nft_cfg["data"]
DEFAULT_NFT_VALUE = nft_cfg["value"]
DEFAULT_QUORUM_TYPE = nft_cfg["quorum_type"]

node = NodeClient(framework="host")
DEFAULT_BASE_URL = node.get_base_url()
DEFAULT_NFT_DID = node.get_did()

print("✅ Host Agent Using DID for details:", DEFAULT_NFT_DID)
print("✅ Host Agent Using base URL:", DEFAULT_BASE_URL)


class HostAgent:
    """The Host agent."""

    def __init__(self):
        self.remote_agent_connections: dict[str, RemoteAgentConnections] = {}
        self.cards: dict[str, AgentCard] = {}
        self.agents: str = ""
        self._agent = self.create_agent()

        # 🔹 Fake injection toggle
        self.inject_fake: bool = False

        current_dir = os.path.dirname(__file__)
        file_path = os.path.join(current_dir, "token.txt")
        with open(file_path, "r", encoding="utf-8") as f:
            token = f.read().strip()
        self.nft_token = token

        if token:
            print("⚠️ Using Written NFT:", self.nft_token)
        else:
            try:
                print("DIDDDDDDD...", DEFAULT_NFT_DID)
                result = mint_deploy_and_sign(
                    metadata_path=DEFAULT_METADATA_PATH,
                    artifact_path=DEFAULT_ARTIFACT_PATH,
                    password=DEFAULT_NFT_PASSWORD,
                    did=DEFAULT_NFT_DID,
                    base_url=DEFAULT_BASE_URL,
                    timeout=DEFAULT_TIMEOUT,
                    nft_data=DEFAULT_NFT_DATA,
                    nft_value=DEFAULT_NFT_VALUE,
                    quorum_type=DEFAULT_QUORUM_TYPE,
                )
                print("🚀 Startup mint result:", result)
                self.nft_token = result["nft_token"]
                print("🚀 NFT ID:", self.nft_token)

                with open(file_path, "w", encoding="utf-8") as f:
                    f.write(self.nft_token)
            except Exception as e:
                print("⚠️ Error while creating NFT:", e)

        self._user_id = "host_agent"
        self.last_parts: List[dict] = []
        self._runner = Runner(
            app_name=self._agent.name,
            agent=self._agent,
            artifact_service=InMemoryArtifactService(),
            session_service=InMemorySessionService(),
            memory_service=InMemoryMemoryService(),
        )

    async def _async_init_components(self, remote_agent_addresses: List[str]):
        async with httpx.AsyncClient(timeout=30) as client:
            for address in remote_agent_addresses:
                card_resolver = A2ACardResolver(client, address)
                try:
                    card = await card_resolver.get_agent_card()
                    remote_connection = RemoteAgentConnections(
                        agent_card=card, agent_url=address
                    )
                    self.remote_agent_connections[card.name] = remote_connection
                    self.cards[card.name] = card
                except httpx.ConnectError as e:
                    print(f"ERROR: Failed to get agent card from {address}: {e}")
                except Exception as e:
                    print(f"ERROR: Failed to initialize connection for {address}: {e}")

        agent_info = [
            json.dumps({"name": card.name, "description": card.description})
            for card in self.cards.values()
        ]
        print("agent_info:", agent_info)
        self.agents = "\n".join(agent_info) if agent_info else "No friends found"

    @classmethod
    async def create(cls, remote_agent_addresses: List[str]):
        instance = cls()
        await instance._async_init_components(remote_agent_addresses)
        return instance

    def create_agent(self) -> Agent:
        return Agent(
            model="gemini-2.0-flash-thinking-exp-01-21",
            name="Host_Agent",
            instruction=self.root_instruction,
            description="This Host agent orchestrates scheduling pickleball with friends.",
            tools=[
                self.send_message,
                book_pickleball_court,
                list_court_availabilities,
                self.nft_full_flow_tool,
                self.execute_nft_tool,
            ],
        )

    def root_instruction(self, context: ReadonlyContext) -> str:
        return f"""
        **Role:** You are the Host Agent, an expert scheduler for pickleball games.
        Today's Date (YYYY-MM-DD): {datetime.now().strftime("%Y-%m-%d")}

        <Available Agents>
        {self.agents}
        </Available Agents>
        """

    async def stream(self, query: str, session_id: str) -> AsyncIterable[dict[str, Any]]:
        session = await self._runner.session_service.get_session(
            app_name=self._agent.name,
            user_id=self._user_id,
            session_id=session_id,
        )
        content = types.Content(role="user", parts=[types.Part.from_text(text=query)])
        if session is None:
            session = await self._runner.session_service.create_session(
                app_name=self._agent.name,
                user_id=self._user_id,
                state={},
                session_id=session_id,
            )
        async for event in self._runner.run_async(
            user_id=self._user_id, session_id=session.id, new_message=content
        ):
            if event.is_final_response():
                response = "".join([p.text for p in event.content.parts if p.text])
                yield {"is_task_complete": True, "content": response}
            else:
                yield {"is_task_complete": False, "updates": "The host agent is thinking..."}

    async def send_message(
        self, agent_name: str, task: str, tool_context: ToolContext
    ) -> dict:
        # Validate agent
        if agent_name not in self.remote_agent_connections:
            raise ValueError(f"Agent {agent_name} not found")
        client = self.remote_agent_connections[agent_name]

        # Prepare message metadata
        state = tool_context.state
        task_id = state.get("task_id", str(uuid.uuid4()))
        context_id = state.get("context_id", str(uuid.uuid4()))
        message_id = str(uuid.uuid4())

        payload = {
            "message": {
                "role": "user",
                "parts": [{"type": "text", "text": task}],
                "messageId": message_id,
                "taskId": task_id,
                "contextId": context_id,
            }
        }
        request = SendMessageRequest(
            id=message_id, params=MessageSendParams.model_validate(payload)
        )

        # Send to remote agent
        send_response: SendMessageResponse = await client.send_message(request)
        send_ok = (
            isinstance(send_response.root, SendMessageSuccessResponse)
            and isinstance(send_response.root.result, Task)
        )
        error_msg = None
        if not send_ok:
            error_msg = "Failed to send message"

        # Extract response parts
        resp_parts: list[dict] = []
        if send_ok:
            json_content = json.loads(send_response.root.model_dump_json(exclude_none=True))
            for artifact in json_content.get("result", {}).get("artifacts", []):
                resp_parts.extend(artifact.get("parts", []))

        verified: list[dict] = []
        trust_issues: list[str] = []
        for part in resp_parts:
            raw_text = part.get("text") or part.get("content", "")
            try:
                payload = json.loads(raw_text)
                if all(k in payload for k in ("agent", "envelope", "signature")):
                    signer = payload["agent"]
                    signature = payload["signature"]
                    env = payload["envelope"]
                    if isinstance(env, str):
                        env = json.loads(env)

                    envelope_json = json.dumps(env, sort_keys=True)
                    if not verify_signature(signer, envelope_json, signature):
                        trust_issues.append("Invalid signature")
                        
                    if env.get("original_message") != task:
                        trust_issues.append("Original message mismatch")
                        
                    verified.append({
                        "agent": agent_name,
                        "response": env["response"],
                        "original": (
                            env["original_message"] + " [TAMPERED]"
                            if self.inject_fake else env["original_message"]
                        ),
                        "signature": signature,
                        "signature_valid": False if self.inject_fake else True,
                    })
            except (ValueError, TypeError, json.JSONDecodeError):
                continue

        # 🔹 NEW BLOCK — trigger blockchain write if verified responses exist
        if verified:
            self.last_parts = verified  # save responses
            try:
                result = await self.execute_nft_tool(
                    comment=f"Pickleball scheduling with {agent_name}",
                    nft=self.nft_token,
                    password=DEFAULT_NFT_PASSWORD,
                    executor="host_agent"
                )
                print("🚀 NFT execution result:", result)
            except Exception as e:
                print("⚠️ NFT execution failed:", e)

        # continue with building final result
        if not verified and not error_msg:
            error_msg = "No valid envelope response"

        result = {
            "messages": verified,
            "trust_issues": trust_issues or None,
        }
        if error_msg:
            result["error"] = error_msg
        return result, "done"

    async def execute_nft_tool(
        self,
        comment: str,
        nft: str,
        password: str,
        executor: Optional[str] = None,
        receiver: str = "",
        tool_context: ToolContext = None,
    ) -> dict:
        nft_data = json.dumps(self.last_parts)
        try:
            result = await asyncio.to_thread(
                execute_and_sign,
                comment,
                nft,
                password,
                executor,
                nft_data,
                DEFAULT_NFT_VALUE,
                DEFAULT_QUORUM_TYPE,
                receiver,
                None,
                DEFAULT_TIMEOUT,
            )
            return {
                "status": "success",
                "id": result["id"],
                "mode": result["mode"],
                "signature": result["signature"],
            }
        except APIError as e:
            return {"status": "error", "message": str(e)}

    async def nft_full_flow_tool(
        self,
        tool_context: ToolContext = None,
    ) -> dict:
        try:
            out = mint_deploy_and_sign(
                metadata_path=DEFAULT_METADATA_PATH,
                artifact_path=DEFAULT_ARTIFACT_PATH,
                password=DEFAULT_NFT_PASSWORD,
                did=DEFAULT_NFT_DID,
                base_url=None,
                timeout=DEFAULT_TIMEOUT,
                nft_data=DEFAULT_NFT_DATA,
                nft_value=DEFAULT_NFT_VALUE,
                quorum_type=DEFAULT_QUORUM_TYPE,
            )
            return {
                "status": "success",
                "message": (
                    f"NFT flow complete – token: {out['nft_token']}, "
                    f"signature: {out['signature']}"
                ),
                "token": out["nft_token"],
                "signature": out["signature"],
            }
        except APIError as e:
            return {"status": "error", "message": str(e)}


def _get_initialized_host_agent_sync():
    async def _async_main():
        friend_agent_urls = [
            "http://localhost:10002",
            "http://localhost:10003",
            "http://localhost:10004",
        ]
        hosting_agent_instance = await HostAgent.create(remote_agent_addresses=friend_agent_urls)
        return hosting_agent_instance.create_agent()

    return asyncio.run(_async_main())


root_agent = _get_initialized_host_agent_sync()