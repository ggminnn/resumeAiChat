import { useState, useRef, useEffect, useCallback } from "react";

const API_URL = import.meta.env.VITE_API_URL || "http://localhost:8000";

const INITIAL_MESSAGE = {
  role: "assistant",
  content: "안녕하세요! 이력서에 대해 궁금한 점을 자유롭게 질문해주세요.",
};

export default function ChatPage() {
  const [messages, setMessages] = useState([INITIAL_MESSAGE]);
  const [input, setInput] = useState("");
  const [isLoading, setIsLoading] = useState(false);
  const [sessionId, setSessionId] = useState(null);

  const messagesEndRef = useRef(null);
  const textareaRef = useRef(null);

  useEffect(() => {
    messagesEndRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages]);

  useEffect(() => {
    initSession();
  }, []);

  const initSession = async () => {
    try {
      const res = await fetch(`${API_URL}/api/session`, { method: "POST" });
      const data = await res.json();
      setSessionId(data.sessionId);
    } catch (err) {
      console.error("세션 생성 실패:", err);
    }
  };

  const clearChat = async () => {
    if (sessionId) {
      await fetch(`${API_URL}/api/session/${sessionId}`, { method: "DELETE" }).catch(() => {});
    }
    setMessages([{ role: "assistant", content: "대화가 초기화되었습니다. 새로운 질문을 해주세요." }]);
    await initSession();
  };

  const appendStreamingToken = useCallback((token) => {
    setMessages((prev) => {
      const updated = [...prev];
      const last = { ...updated[updated.length - 1] };
      last.content += token;
      updated[updated.length - 1] = last;
      return updated;
    });
  }, []);

  const finalizeLastMessage = useCallback((overrideContent) => {
    setMessages((prev) => {
      const updated = [...prev];
      const last = { ...updated[updated.length - 1], isStreaming: false };
      if (overrideContent !== undefined) last.content = overrideContent;
      updated[updated.length - 1] = last;
      return updated;
    });
  }, []);

  const sendMessage = useCallback(async () => {
    if (!input.trim() || isLoading) return;

    const userMessage = input.trim();
    setInput("");
    if (textareaRef.current) {
      textareaRef.current.style.height = "48px";
    }

    setMessages((prev) => [
      ...prev,
      { role: "user", content: userMessage },
      { role: "assistant", content: "", isStreaming: true },
    ]);
    setIsLoading(true);

    try {
      const response = await fetch(`${API_URL}/api/chat`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ sessionId, message: userMessage }),
      });

      if (!response.ok) throw new Error(`HTTP ${response.status}`);

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";

      while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split("\n");
        buffer = lines.pop() ?? "";

        for (const line of lines) {
          if (!line.startsWith("data: ")) continue;
          try {
            const data = JSON.parse(line.slice(6));
            if (data.type === "token") {
              appendStreamingToken(data.content);
            } else if (data.type === "info") {
              appendStreamingToken(`\n[${data.content}]\n`);
            } else if (data.type === "done") {
              finalizeLastMessage();
            } else if (data.type === "error") {
              finalizeLastMessage(`오류가 발생했습니다: ${data.content}`);
            }
          } catch {
            // 파싱 불가 라인 무시
          }
        }
      }
    } catch (err) {
      finalizeLastMessage("연결 오류가 발생했습니다. 잠시 후 다시 시도해주세요.");
    } finally {
      setIsLoading(false);
    }
  }, [input, isLoading, sessionId, appendStreamingToken, finalizeLastMessage]);

  const handleKeyDown = (e) => {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      sendMessage();
    }
  };

  const handleTextareaInput = (e) => {
    e.target.style.height = "auto";
    e.target.style.height = `${Math.min(e.target.scrollHeight, 120)}px`;
  };

  return (
    <div className="flex flex-col h-screen bg-gray-50">
      {/* 헤더 */}
      <header className="bg-white border-b border-gray-200 px-6 py-4 flex items-center justify-between shadow-sm flex-shrink-0">
        <div>
          <h1 className="text-xl font-semibold text-gray-800">이력서 AI 챗봇</h1>
          <p className="text-sm text-gray-500 mt-0.5">이력서에 관한 질문을 자유롭게 해보세요</p>
        </div>
        <button
          onClick={clearChat}
          disabled={isLoading}
          className="text-sm text-gray-500 hover:text-gray-700 border border-gray-300 rounded-lg px-3 py-1.5 hover:bg-gray-50 disabled:opacity-40 transition-colors"
        >
          대화 초기화
        </button>
      </header>

      {/* 메시지 목록 */}
      <div className="flex-1 overflow-y-auto px-4 py-6">
        <div className="max-w-3xl mx-auto space-y-4">
          {messages.map((msg, idx) => (
            <div
              key={idx}
              className={`flex items-end gap-2 ${msg.role === "user" ? "justify-end" : "justify-start"}`}
            >
              {msg.role === "assistant" && (
                <div className="w-8 h-8 rounded-full bg-indigo-600 flex items-center justify-center text-white text-xs font-bold flex-shrink-0">
                  AI
                </div>
              )}

              <div
                className={`max-w-[75%] rounded-2xl px-4 py-3 text-sm leading-relaxed whitespace-pre-wrap break-words ${
                  msg.role === "user"
                    ? "bg-indigo-600 text-white rounded-br-sm"
                    : "bg-white text-gray-800 shadow-sm border border-gray-100 rounded-bl-sm"
                }`}
              >
                {msg.content}
                {msg.isStreaming && (
                  <span className="inline-block w-0.5 h-4 bg-gray-400 ml-0.5 align-text-bottom animate-pulse" />
                )}
              </div>
            </div>
          ))}
          <div ref={messagesEndRef} />
        </div>
      </div>

      {/* 입력창 */}
      <div className="bg-white border-t border-gray-200 px-4 py-4 flex-shrink-0">
        <div className="flex items-end gap-3 max-w-3xl mx-auto">
          <textarea
            ref={textareaRef}
            value={input}
            onChange={(e) => setInput(e.target.value)}
            onKeyDown={handleKeyDown}
            onInput={handleTextareaInput}
            placeholder="질문을 입력하세요... (Shift+Enter 줄바꿈)"
            rows={1}
            disabled={isLoading}
            className="flex-1 resize-none rounded-xl border border-gray-300 px-4 py-3 text-sm focus:outline-none focus:ring-2 focus:ring-indigo-400 focus:border-transparent bg-gray-50 disabled:opacity-50"
            style={{ minHeight: "48px", maxHeight: "120px" }}
          />
          <button
            onClick={sendMessage}
            disabled={isLoading || !input.trim()}
            className="bg-indigo-600 hover:bg-indigo-700 disabled:bg-gray-300 text-white rounded-xl px-5 py-3 text-sm font-medium transition-colors flex-shrink-0 flex items-center justify-center min-w-[64px] h-12"
          >
            {isLoading ? (
              <svg className="animate-spin h-4 w-4" fill="none" viewBox="0 0 24 24">
                <circle
                  className="opacity-25"
                  cx="12"
                  cy="12"
                  r="10"
                  stroke="currentColor"
                  strokeWidth="4"
                />
                <path
                  className="opacity-75"
                  fill="currentColor"
                  d="M4 12a8 8 0 018-8V0C5.373 0 0 5.373 0 12h4z"
                />
              </svg>
            ) : (
              "전송"
            )}
          </button>
        </div>
      </div>
    </div>
  );
}
