import asyncio
import json
import os
from pathlib import Path
from dotenv import load_dotenv
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, FileResponse, StreamingResponse
from pydantic import BaseModel
from groq import AsyncGroq
from google import genai

env_path = Path(__file__).resolve().parent.parent / ".env"

load_dotenv(dotenv_path=env_path)

groq_client = AsyncGroq(api_key=os.environ.get("GROQ_AI_API_KEY"))
gemini_client = genai.Client(api_key=os.environ.get("GOOGLE_AI_API_KEY"))

@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await groq_client.close()
    await gemini_client.aio.aclose()

app = FastAPI(lifespan=lifespan)

def format_sse(data: dict) -> str:
    return f"data: {json.dumps(data)}\n\n"

async def stream_tokens(request: Request, prompt: str, provider: str) -> AsyncGenerator[str, None]:
    try:
        if "gemini" == provider:
            stream = await gemini_client.aio.interactions.create(
                model="gemini-3.5-flash-lite", 
                input=prompt,
                stream=True,
                store=False
            )
            
            async with stream:
                async for event in stream:
                    if await request.is_disconnected():
                        print("[Backend] Client disconnected, closing gemini stream")
                        break
                
                    isDeltaEventType = "step.delta" == event.event_type
                
                    if isDeltaEventType:
                        delta = getattr(event, "delta", None)
                        text = getattr(delta, "text", None)
                        
                        if text:
                            yield format_sse({"token": text})
        else:
            stream = await groq_client.chat.completions.create(
                model="openai/gpt-oss-20b",  # Or "openai/gpt-oss-120b"
                messages=[{"role": "user", "content": prompt}],
                stream=True,
            )
            
            async with stream:
                async for chunk in stream:
                    if await request.is_disconnected():
                        print("[Backend] Client disconnected, stopping groq stream")
                        break 
                
                    token = chunk.choices[0].delta.content
                
                    if token:
                        yield format_sse({"token": token})
                    
        yield "data: [DONE]\n\n"
        
    except asyncio.CancelledError:
        print("[Backend] Stream cancelled")

class StreamRequest(BaseModel):
    prompt: str
    provider: str = "groq"

@app.get("/")
async def hanlde_index_html():
  with open("index.html", "r", encoding="utf-8") as f:
      return HTMLResponse(f.read())

@app.get("/styles.css")
async def handle_styles_css():
  return FileResponse("styles.css")

@app.get("/app.js")
async def handle_app_js():
  return FileResponse("app.js")

@app.post("/sse")
async def handle_sse(req: StreamRequest, request: Request):
    return StreamingResponse(
        stream_tokens(request, req.prompt, req.provider),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no"
        },
    )
