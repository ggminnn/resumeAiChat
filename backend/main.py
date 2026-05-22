from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from routers.chatRouter import router as chatRouter

app = FastAPI(title="Resume Chatbot API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(chatRouter, prefix="/api")


@app.get("/health")
async def health():
    return {"status": "ok"}
