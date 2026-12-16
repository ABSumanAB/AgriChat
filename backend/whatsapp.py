import os
import json
import logging
import time
import re
import httpx

from fastapi import APIRouter, Request, BackgroundTasks, Response
from multi_rag import stream_answer

router = APIRouter()
logger = logging.getLogger(__name__)

# --------------------------------------------------
# LOGGING CONFIGURATION
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)


# --------------------------------------------------
# FAST GREETING HANDLER
# --------------------------------------------------

GREETINGS = {
    "hi",
    "hello",
    "hey",
    "hai",
    "good morning",
    "good afternoon",
    "good evening",
    "namaste",
    "hi there",
    "hello there"
}


def get_fast_response(text: str):
    """
    Returns a direct response for greetings.
    Returns None if the message needs AI processing.
    """

    normalized = re.sub(r"[^\w\s]", "", text.lower()).strip()
    normalized = " ".join(normalized.split())

    if normalized in GREETINGS:
        return (
            "Hello! 👋 Welcome to AgriAI! 🌱\n"
            "I'm your agricultural assistant.\n"
            "How can I help you today?"
        )

    return None


# --------------------------------------------------
# LANGUAGE DETECTION
# --------------------------------------------------

def detect_language(text: str) -> str:

    start = time.perf_counter()

    if any('\u0C80' <= c <= '\u0CFF' for c in text):
        language = "Kannada"

    elif any('\u0900' <= c <= '\u097F' for c in text):
        language = "Hindi"

    elif any('\u0C00' <= c <= '\u0C7F' for c in text):
        language = "Telugu"

    elif any('\u0B80' <= c <= '\u0BFF' for c in text):
        language = "Tamil"

    else:
        language = "English"

    elapsed = time.perf_counter() - start

    logger.info(
        "[LANGUAGE] Detected: %s | Time: %.4f seconds",
        language,
        elapsed
    )

    return language


# --------------------------------------------------
# AI ANSWER GENERATION
# --------------------------------------------------

async def generate_agri_answer(text: str, sender: str) -> str:

    total_start = time.perf_counter()

    logger.info("[AI] Starting multi-agent answer generation")

    language = detect_language(text)

    answer = ""
    event_count = 0
    first_chunk_logged = False

    try:

        logger.info("[AI] Calling stream_answer()")

        async for event in stream_answer(
            query=text,
            language=language,
            session_id=f"whatsapp_{sender}"
        ):

            event_count += 1

            if event.startswith("data: ") and event.strip() != "data: [DONE]":

                try:

                    data = json.loads(event[6:])
                    chunk = data.get("chunk", "")

                    if chunk:

                        if not first_chunk_logged:

                            logger.info(
                                "[AI] First response chunk received after %.2f seconds",
                                time.perf_counter() - total_start
                            )

                            first_chunk_logged = True

                        answer += chunk

                except json.JSONDecodeError:

                    logger.warning("[AI] Invalid JSON event received")

        elapsed = time.perf_counter() - total_start

        logger.info(
            "[AI] Generation completed | Events: %d | Characters: %d | Time: %.2f seconds",
            event_count,
            len(answer),
            elapsed
        )

        return answer.strip() or (
            "Sorry, I could not generate an answer. Please try again."
        )

    except Exception:

        logger.exception("[AI] Answer generation failed")
        raise


# --------------------------------------------------
# SEND WHATSAPP MESSAGE
# --------------------------------------------------

async def send_whatsapp_message(to: str, message: str):

    start = time.perf_counter()

    logger.info("[WHATSAPP SEND] Starting message delivery")

    token = os.getenv("WHATSAPP_TOKEN")
    phone_id = os.getenv("WHATSAPP_PHONE_NUMBER_ID")
    version = os.getenv("WHATSAPP_API_VERSION", "v26.0")

    if not token or not phone_id:

        logger.error("[WHATSAPP SEND] Credentials are missing")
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

    try:

        logger.info("[WHATSAPP SEND] Sending request to Meta API")

        async with httpx.AsyncClient(timeout=30) as client:

            response = await client.post(
                url,
                json=payload,
                headers=headers
            )

            elapsed = time.perf_counter() - start

            logger.info(
                "[WHATSAPP SEND] Meta response status: %s | Time: %.2f seconds",
                response.status_code,
                elapsed
            )

            if response.is_success:

                logger.info(
                    "[WHATSAPP SEND] Message accepted by Meta API: %s",
                    response.text
                )

            else:

                logger.error(
                    "[WHATSAPP SEND] Meta API error: %s",
                    response.text
                )

                response.raise_for_status()

    except Exception:

        logger.exception("[WHATSAPP SEND] Message delivery failed")
        raise


# --------------------------------------------------
# PROCESS WHATSAPP MESSAGE
# --------------------------------------------------

async def process_message(sender: str, message: str):

    total_start = time.perf_counter()

    logger.info("[PROCESS] ====================================")
    logger.info("[PROCESS] New WhatsApp message received")
    logger.info("[PROCESS] Message length: %d characters", len(message))

    try:

        # STEP 1: Check greeting

        step_start = time.perf_counter()

        answer = get_fast_response(message)

        if answer:

            logger.info(
                "[PROCESS] Fast greeting detected | Time: %.4f seconds",
                time.perf_counter() - step_start
            )

            logger.info("[PROCESS] Skipping AI and all agents")

        else:

            logger.info(
                "[PROCESS] Normal query detected | Starting AI pipeline"
            )

            # STEP 2: Generate AI answer

            ai_start = time.perf_counter()

            answer = await generate_agri_answer(message, sender)

            logger.info(
                "[PROCESS] AI pipeline completed | Time: %.2f seconds",
                time.perf_counter() - ai_start
            )

        # STEP 3: Send WhatsApp response

        send_start = time.perf_counter()

        await send_whatsapp_message(sender, answer)

        logger.info(
            "[PROCESS] WhatsApp delivery completed | Time: %.2f seconds",
            time.perf_counter() - send_start
        )

        # STEP 4: Total processing time

        logger.info(
            "[PROCESS] TOTAL PROCESSING TIME: %.2f seconds",
            time.perf_counter() - total_start
        )

        logger.info("[PROCESS] ====================================")

    except Exception:

        logger.exception("[PROCESS] Message processing failed")


# --------------------------------------------------
# WEBHOOK VERIFICATION
# --------------------------------------------------

@router.get("/webhook")
async def verify_webhook(request: Request):

    start = time.perf_counter()

    logger.info("[WEBHOOK VERIFY] Verification request received")

    params = request.query_params

    mode = params.get("hub.mode")
    token = params.get("hub.verify_token")
    challenge = params.get("hub.challenge")

    verify_token = os.getenv("WHATSAPP_VERIFY_TOKEN")

    if mode == "subscribe" and token == verify_token and challenge:

        logger.info(
            "[WEBHOOK VERIFY] Successful | Time: %.4f seconds",
            time.perf_counter() - start
        )

        return int(challenge)

    logger.warning("[WEBHOOK VERIFY] Verification failed")

    return Response(status_code=403)


# --------------------------------------------------
# RECEIVE WHATSAPP MESSAGES
# --------------------------------------------------

@router.post("/webhook")
async def receive_webhook(
    request: Request,
    background_tasks: BackgroundTasks
):

    start = time.perf_counter()

    logger.info("[WEBHOOK RECEIVE] Incoming webhook request")

    try:

        body = await request.json()

        logger.info("[WEBHOOK DEBUG] Full incoming payload: %s",json.dumps(body, ensure_ascii=False))

        logger.info("[WEBHOOK RECEIVE] JSON parsed successfully")

        message_count = 0

        for entry in body.get("entry", []):

            for change in entry.get("changes", []):

                value = change.get("value", {})

                logger.info("[WEBHOOK DEBUG] Message data: %s",json.dumps(value, ensure_ascii=False))

                for message in value.get("messages", []):

                    sender = message.get("from")
                    message_type = message.get("type")

                    if message_type == "text" and sender:

                        text = message.get("text", {}).get("body", "")

                        if text:

                            message_count += 1

                            logger.info(
                                "[WEBHOOK RECEIVE] Text message received | Length: %d",
                                len(text)
                            )

                            background_tasks.add_task(
                                process_message,
                                sender,
                                text
                            )

        logger.info(
            "[WEBHOOK RECEIVE] Scheduled %d message(s) | Time: %.4f seconds",
            message_count,
            time.perf_counter() - start
        )

        return {"status": "received"}

    except Exception:

        logger.exception("[WEBHOOK RECEIVE] Failed to process webhook")

        return {"status": "error"}