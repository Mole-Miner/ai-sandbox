import asyncio
import json
import os
from pathlib import Path
from dotenv import load_dotenv
from fastapi import FastAPI, Request
from collections.abc import AsyncIterable, AsyncGenerator
from fastapi.responses import HTMLResponse, FileResponse, StreamingResponse
from fastapi.sse import EventSourceResponse, ServerSentEvent
from pydantic import BaseModel
from groq import AsyncGroq
from google import genai

env_path = Path(__file__).resolve().parent / ".env"

load_dotenv(dotenv_path=env_path)

app = FastAPI()
# groq_client = AsyncGroq(api_key=os.environ.get("GROQ_AI_API_KEY"))
# gemini_client = genai.Client(api_key=os.environ.get("GOOGLE_AI_API_KEY"))

class StreamRequest(BaseModel):
    prompt: str
    provider: str = "groq"

class Update(BaseModel):
    step: int
    message: str

def format_sse(data: dict) -> str:
    return f"data: {json.dumps(data)}\n\n"

async def stream_tokens(request: Request, prompt: str, provider: str):
    try:
        if "gemini" == provider:
            stream = await gemini_client.aio.models.generate_content_stream(model="gemini-2.5-flash", contents=prompt)
            
            async for chunk in stream:
                if await request.is_disconnected():
                    print("[Backend] Client disconnected, stopping gemini stream")
                    break
                
                if chunk.text:
                    yield format_sse({"token": chunk.text})
        else:
            stream = await groq_client.chat.completions.create(
                model="llama-3.3-70b-versatile",
                messages=[{"role": "user", "content": prompt}],
                stream=True,
            )
            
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

@app.get("/")
async def hanlde_index_html():
  with open("index.html", "r", encoding="utf-8") as f:
      return HTMLResponse(f.read())

@app.get("/app.js")
async def handle_app_js():
  return FileResponse("./app.js")

@app.get("/sse", response_class=EventSourceResponse)
async def sse() -> AsyncIterable[ServerSentEvent]:
    for i in range(1, 6):
        yield ServerSentEvent(data=Update(step=i, message=f"Processing step {i}"), event="progress", id=str(i))
        await asyncio.sleep(1)
        
    yield ServerSentEvent(raw_data="[DONE]", event="done")
