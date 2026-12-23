"""A fake Telegram and a fake model, for the tests in virtual machines.

The user is `curl HOST:8000/say --data TEXT`, and HOST:8000/sent shows what they
got. The model runs each line of the message as a command, and then answers with
the last output.
"""

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

USER = 4242
updates = []
sent = []
number = 0
lock = threading.Lock()


def next_number():
    global number
    with lock:
        number += 1
        return number


def telegram(method, body):
    if method == "getUpdates":
        # Like Telegram, it forgets what is confirmed.
        updates[:] = [u for u in updates if u["update_id"] >= body["offset"]]
        end = time.time() + min(body["timeout"], 5)
        while True:
            if updates or time.time() >= end:
                return list(updates)
            time.sleep(0.1)
    if method in ("sendMessage", "sendRichMessage"):
        text = body.get("text") or body["rich_message"]["markdown"]
        sent.append(text.strip().replace("  \n", "\n").replace("&lt;", "<"))
        return {"message_id": next_number()}
    return {}


def think(body):
    lines, done, last = [], 0, ""
    for item in body["input"]:
        if item.get("role") == "user":
            content = item["content"]
            if not isinstance(content, str):
                content = content[0]["text"]
            lines, done = content.splitlines(), 0
        elif item.get("type") == "function_call_output":
            done, last = done + 1, str(item["output"])
    if done < len(lines):
        arguments = {"command": lines[done], "timeout_seconds": 900}
        item = {
            "type": "function_call",
            "id": f"f{time.time_ns()}",
            "call_id": f"c{time.time_ns()}",
            "status": "completed",
            "name": "shell",
            "arguments": json.dumps(arguments),
        }
    else:
        text = {"type": "output_text", "text": "ANSWER " + last, "annotations": []}
        item = {
            "type": "message",
            "id": "m1",
            "role": "assistant",
            "status": "completed",
            "content": [text],
        }
    usage = {
        "input_tokens": 100,
        "input_tokens_details": {"cached_tokens": 80},
        "output_tokens": 5,
    }
    events = [
        {"type": "response.output_item.done", "item": item},
        {"type": "response.completed", "response": {"output": [], "usage": usage}},
    ]
    return "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def answer(self, text, kind="application/json"):
        data = text.encode()
        self.send_response(200)
        self.send_header("content-type", kind)
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/sent":
            self.answer("\n---\n".join(sent) + "\n")
        else:
            self.answer(json.dumps({"data": [{"id": "test"}]}))

    def do_POST(self):
        text = self.rfile.read(int(self.headers["content-length"])).decode()
        if self.path == "/say":
            new = next_number()
            who = {"id": USER}
            message = {"message_id": new, "from": who, "chat": who, "text": text}
            updates.append({"update_id": new, "message": message})
            self.answer("")
        elif self.path.endswith("/responses"):
            self.answer(think(json.loads(text)), "text/event-stream")
        else:
            result = telegram(self.path.split("/")[-1], json.loads(text))
            self.answer(json.dumps({"ok": True, "result": result}))


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
