import os
import json
import logging
import httpx

from fastapi import APIRouter, Request, BackgroundTasks
from multi_rag import stream_answer

router = APIRouter()
logger = logging.getLogger(__name__)


def detect_language(text: str) -> str:
    if any('\u0C80' <= c <= '\u0CFF' for c in text):
        return "Kannada"
    if any('\u0900' <= c <= '\u097F' for c in text):
        return "Hindi"
    if any('\u0C00' <= c <= '\u0C7F' for c in text):
        return "Telugu"
    if any('\u0B80' <= c <= '\u0BFF' for c in text):
        return "Tamil"
    return "English"


async def generate_agri_answer(text: str, sender: str) -> str:
    language = detect_language(text)
    answer = ""

    async for event in stream_answer(
        query=text,
        language=language,
        session_id=f"whatsapp_{sender}"
    ):
        if event.startswith("data: ") and event.strip() != "data: [DONE]":
            try:
                data = json.loads(event[6:])
                answer += data.get("chunk", "")
            except json.JSONDecodeError:
                continue

    return answer.strip() or "Sorry, I could not generate an answer. Please try again."


async def send_whatsapp_message(to: str, message: str):
    token = os.getenv("WHATSAPP_TOKEN")
    phone_id = os.getenv("WHATSAPP_PHONE_NUMBER_ID")
    version = os.getenv("WHATSAPP_API_VERSION", "v26.0")

    if not token or not phone_id:
        logger.error("WhatsApp credentials are missing.")
        return

    url = f"https://graph.facebook.com/{version}/{phone_id}/messages"

    payload = {
        "messaging_product": "whatsapp",
        "to": to,
        "type": "text",
        "text": {
            "body": message[:4096]
        }
    }

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.post(
            url,
            json=payload,
            headers=headers
        )
        response.raise_for_status()


async def process_message(sender: str, message: str):
    try:
        answer = await generate_agri_answer(message, sender)
        await send_whatsapp_message(sender, answer)
        logger.info("WhatsApp reply sent successfully to %s", sender)

    except Exception:
        logger.exception("WhatsApp message processing failed")


@router.get("/webhook")
async def verify_webhook(request: Request):
    params = request.query_params

    mode = params.get("hub.mode")
    token = params.get("hub.verify_token")
    challenge = params.get("hub.challenge")

    verify_token = os.getenv("WHATSAPP_VERIFY_TOKEN")

    if mode == "subscribe" and token == verify_token and challenge:
        return int(challenge)

    from fastapi import Response
    return Response(status_code=403)


@router.post("/webhook")
async def receive_webhook(
    request: Request,
    background_tasks: BackgroundTasks
):
    body = await request.json()

    for entry in body.get("entry", []):
        for change in entry.get("changes", []):
            value = change.get("value", {})

            for message in value.get("messages", []):
                sender = message.get("from")
                message_type = message.get("type")

                if message_type == "text" and sender:
                    text = message.get("text", {}).get("body", "")

                    if text:
                        background_tasks.add_task(
                            process_message,
                            sender,
                            text
                        )

    return {"status": "received"}