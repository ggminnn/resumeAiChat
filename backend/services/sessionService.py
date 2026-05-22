import json
import uuid
import redis


class SessionService:
    SESSION_TTL = 3600  # 1시간

    def __init__(self, redisClient: redis.Redis):
        self.redis = redisClient

    def createSession(self) -> str:
        sessionId = str(uuid.uuid4())
        self.redis.setex(f"session:{sessionId}", self.SESSION_TTL, json.dumps([]))
        return sessionId

    def getHistory(self, sessionId: str) -> list[dict]:
        raw = self.redis.get(f"session:{sessionId}")
        if raw:
            self.redis.expire(f"session:{sessionId}", self.SESSION_TTL)
            return json.loads(raw)
        return []

    def appendMessage(self, sessionId: str, role: str, content: str) -> None:
        history = self.getHistory(sessionId)
        history.append({"role": role, "content": content})
        self.redis.setex(f"session:{sessionId}", self.SESSION_TTL, json.dumps(history))

    def clearSession(self, sessionId: str) -> None:
        self.redis.delete(f"session:{sessionId}")
