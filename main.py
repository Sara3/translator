"""
ConversationRelay-Translate: Real-time Medical Translation Service

CRITICAL SECURITY PRINCIPLE: Conversation Isolation
===============================================
Each caller ONLY hears translations of what the OTHER caller says.
- Source caller speaks → Target caller hears translation (not direct speech)
- Target caller speaks → Source caller hears translation (not direct speech)
- NO direct voice communication between callers - only translated content

This ensures privacy and prevents direct conversation while maintaining medical communication through translation.
"""

import os
import json
import uvicorn
import logging
from typing import Dict, Optional
from fastapi import FastAPI, WebSocket, Request
from fastapi.responses import Response
from openai import AsyncOpenAI
from dotenv import load_dotenv
from twilio.rest import Client
from fastapi.responses import HTMLResponse, FileResponse, RedirectResponse, JSONResponse
import time

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s.%(msecs)03d - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logging.getLogger('twilio').setLevel(logging.WARNING)

load_dotenv()
app = FastAPI()
openai_client = AsyncOpenAI(api_key=os.getenv("OPENAI_API_KEY"))
twilio_client = Client(os.getenv("TWILIO_ACCOUNT_SID"), os.getenv("TWILIO_AUTH_TOKEN"))
music_url = "https://pub-09065925c50a4711a49096e7dbee29ce.r2.dev/ringtone-02-133354.mp3"
wait_url = "https://pub-09065925c50a4711a49096e7dbee29ce.r2.dev/mixkit-marimba-ringtone-1359.wav"

# Session management for translation pairs
# Translation session management
class TranslationSession:
    def __init__(self, session_id: str, source_call_sid: Optional[str] = None):
        self.session_id = session_id
        self.source_call_sid = source_call_sid  # Incoming call SID (optional initially)
        self.target_call_sid: Optional[str] = None  # Outbound call SID
        self.source_websocket: Optional[WebSocket] = None  # Incoming caller's WebSocket
        self.target_websocket: Optional[WebSocket] = None  # Outbound caller's WebSocket
        self.source_phone_number = None  # Incoming caller's phone
        self.target_phone_number = None  # Outbound caller's phone
        self.source_language = ""  # Default source language
        self.target_language = ""  # Default target language
        self.source_tts_provider = "ElevenLabs"  # Default source TTS provider
        self.source_voice = ""  # Default source voice
        self.target_tts_provider = "ElevenLabs"  # Default target TTS provider
        self.target_voice = ""  # Default target voice
        self.host = None  # Request host for WebSocket URLs
        self.play_waiting_music = True  # Flag to control waiting music
        self.source_call_answered = False  # Track if source call is answered
        self.target_call_answered = False  # Track if target call is answered

# Session storage
translation_sessions: Dict[str, TranslationSession] = {}

async def translate_text_streaming(text: str, source_lang: str = "en-US", target_lang: str = "de-DE"):
    """Ultra-low latency streaming translation with error correction"""
    source_lang_name = source_lang.split('-')[0].upper()
    target_lang_name = target_lang.split('-')[0].upper()

    # Enhanced prompt for correcting STT errors (especially pronouns)
    system_prompt = f"""Translate {source_lang_name} to {target_lang_name}. 
Output ONLY the translation.
Fix speech recognition errors:
- "I hear me" → "I hear you"
- "Can I hear me" → "Can you hear me"  
- Wrong pronouns, articles, grammar
Translate naturally and correctly."""

    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": text}
    ]

    # Use gpt-4o-mini for speed
    try:
        stream = await openai_client.chat.completions.create(
            model="gpt-4o-mini",
            messages=messages,
            stream=True,
            temperature=0.2,  # Slightly higher for better error correction
            max_tokens=200,
        )
    except Exception as e:
        logging.error(f"Translation failed: {e}")
        raise

    full_translation = ""

    # Stream immediately - no batching
    async for chunk in stream:
        if chunk.choices[0].delta.content is not None:
            token = chunk.choices[0].delta.content
            full_translation += token
            
            # Send each token immediately
            yield {
                "token": token,
                "last": False,
                "type": "text",
            }

    logging.info(f"Translated: '{text}' -> '{full_translation}'")
    yield {
        "token": "",
        "type": "text",
        "last": True,
    }

def generate_conversation_relay_twiml(ws_url: str, language: str, tts_provider: str, voice: str = "") -> str:
    """Generate TwiML with optimized STT for accuracy"""
    if not language:
        language = "en-US"
    if not tts_provider:
        tts_provider = "ElevenLabs"
    
    voice_attr = f'voice="{voice}" ' if voice else ''
    
    # Use best STT for each language with aggressive error correction
    lang_code = language.split('-')[0].lower()
    if lang_code == 'ar':
        stt_config = 'transcriptionProvider="google"'
    elif lang_code == 'it':
        # Italian-specific: Use general model with smart formatting to avoid number confusion
        stt_config = 'transcriptionProvider="deepgram" transcriptionModel="nova-2-general" punctuate="true" smart_format="true"'
    elif lang_code in ['es', 'fr', 'de', 'pt']:
        # European languages
        stt_config = 'transcriptionProvider="deepgram" transcriptionModel="nova-2-general" punctuate="true" numerals="true"'
    elif lang_code == 'en':
        # English phonecall model with smart formatting
        stt_config = 'transcriptionProvider="deepgram" transcriptionModel="nova-2-phonecall" punctuate="true" smart_format="true"'
    else:
        stt_config = 'transcriptionProvider="deepgram" transcriptionModel="nova-2"'

    # Optimized TwiML with echo cancellation and voice activity detection
    twiml = f'''<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Connect>
        <ConversationRelay
            url="{ws_url}"
            language="{language}"
            ttsProvider="{tts_provider}"
            {voice_attr}{stt_config}
            inboundTimeout="1"
            dtmfDetection="false"
            profanityFilter="false"
            interruptible="true"
            interruptByDtmf="false"/>
    </Connect>
</Response>'''
    return twiml

async def check_session_readiness_and_notify(session: TranslationSession, session_id: str) -> bool:
    """Check if session is ready and send appropriate notifications to users.

    Returns:
        bool: True if session is ready for translation, False if still waiting
    """
    # Check if both calls are answered AND both websockets are connected
    source_ready = session.source_call_answered and session.source_websocket
    target_ready = session.target_call_answered and session.target_websocket

    if not (source_ready and target_ready):
        return False
    
    logging.info(f"Session {session_id} ready for translation")
    return True

async def cleanup_session(session_id: str):
    """Clean up a translation session, handling already-closed websockets gracefully"""
    if session_id not in translation_sessions:
        return
    
    session = translation_sessions[session_id]
    
    # Clean up source websocket
    if session.source_websocket:
        try:
            # Check if WebSocket is still open before trying to send/close
            client_state = getattr(session.source_websocket, 'client_state', None)
            if client_state and hasattr(client_state, 'name') and client_state.name == 'CONNECTED':
                try:
                    end_message = {
                        "type": "end",
                        "handoffData": "clean up session"
                    }
                    await session.source_websocket.send_json(end_message)
                except Exception as send_error:
                    # WebSocket might have closed between check and send
                    logging.debug(f"Could not send end message to source WebSocket: {send_error}")
                
                try:
                    await session.source_websocket.close()
                except Exception as close_error:
                    # WebSocket might already be closed
                    logging.debug(f"Could not close source WebSocket (may already be closed): {close_error}")
        except Exception as e:
            # Ignore errors when websocket is already closed
            logging.debug(f"Error cleaning up source WebSocket (may already be closed): {e}")
        finally:
            session.source_websocket = None
    
    # Clean up target websocket
    if session.target_websocket:
        try:
            # Check if WebSocket is still open before trying to send/close
            client_state = getattr(session.target_websocket, 'client_state', None)
            if client_state and hasattr(client_state, 'name') and client_state.name == 'CONNECTED':
                try:
                    end_message = {
                        "type": "end",
                        "handoffData": "clean up session"
                    }
                    await session.target_websocket.send_json(end_message)
                except Exception as send_error:
                    # WebSocket might have closed between check and send
                    logging.debug(f"Could not send end message to target WebSocket: {send_error}")
                
                try:
                    await session.target_websocket.close()
                except Exception as close_error:
                    # WebSocket might already be closed
                    logging.debug(f"Could not close target WebSocket (may already be closed): {close_error}")
        except Exception as e:
            # Ignore errors when websocket is already closed
            logging.debug(f"Error cleaning up target WebSocket (may already be closed): {e}")
        finally:
            session.target_websocket = None
    
    translation_sessions.pop(session_id, None)
    logging.info(f"Translation session {session_id} removed")

async def play_waiting_music(websocket: WebSocket):
    """Play music while waiting for response"""
    music_event = {
        "type": "play",
        "source": music_url,
        "loop": 0,
        "preemptible": True,
        "interruptible": True
    }
    await websocket.send_json(music_event)

async def create_outbound_target_call(session_id: str, host: str, target_number: str, twilio_number: str):
    """Create outbound call to target language speaker"""
    try:
        # Get existing session and update it
        if session_id not in translation_sessions:
            logging.error(f"Session {session_id} not found!")
            return

        session = translation_sessions[session_id]

        # Validate and format phone number (same as source)
        if not target_number.startswith('+'):
            target_number = '+' + target_number.lstrip('+')

        # Use the host passed from the incoming request
        webhook_url = f"https://{host}/voice/target/{session_id}"
        logging.info(f"Creating outbound call to target: {target_number}")
        
        call = twilio_client.calls.create(
            to=target_number,
            from_=twilio_number,
            url=webhook_url,
            method="POST",
            record=True,
            status_callback=webhook_url,  # Add status callback as backup
            status_callback_method="POST"
        )

        # Update session with target call info immediately
        session.target_call_sid = call.sid
        logging.info(f"Target call created: {call.sid} ({call.status})")

    except Exception as e:
        logging.error(f"Error creating outbound call: {e}")
        import traceback
        logging.error(f"Traceback: {traceback.format_exc()}")

async def create_outbound_source_call(session_id: str, host: str, source_number: str, twilio_number: str):
    """Create outbound call to source language speaker"""
    try:
        # Get existing session and update it
        if session_id not in translation_sessions:
            logging.error(f"Session {session_id} not found!")
            return

        session = translation_sessions[session_id]

        # Validate and format phone number
        if not source_number.startswith('+'):
            source_number = '+' + source_number.lstrip('+')

        # Use the host passed from the incoming request
        webhook_url = f"https://{host}/voice/source/{session_id}"
        logging.info(f"Creating outbound call to source: {source_number}")
        
        try:
            call = twilio_client.calls.create(
                to=source_number,
                from_=twilio_number,
                url=webhook_url,
                method="POST",
                record=True,
                status_callback=webhook_url,  # Add status callback as backup
                status_callback_method="POST"
            )
        except Exception as call_error:
            logging.error(f"Failed to create source call: {call_error}")
            raise  # Re-raise to be caught by outer try/except

        # Update session with source call info immediately
        session.source_call_sid = call.sid
        logging.info(f"Source call created: {call.sid} ({call.status})")

    except Exception as e:
        logging.error(f"Error creating outbound source call: {e}")
        import traceback
        logging.error(f"Traceback: {traceback.format_exc()}")

@app.websocket("/ws/source/{session_id}")
async def source_websocket_endpoint(websocket: WebSocket, session_id: str):
    """WebSocket endpoint for source language callers"""
    await websocket.accept()
    call_sid: Optional[str] = None
    logging.info(f"Source WebSocket connected for session {session_id}")

    try:
        while True:
            data = await websocket.receive_text()
            message = json.loads(data)
            msg_type = message.get("type", "unknown")

            if message["type"] == "setup":
                call_sid = message["callSid"]

                # Update session with source WebSocket
                if session_id in translation_sessions:
                    session = translation_sessions[session_id]
                    session.source_websocket = websocket

                    # Small delay to allow target WebSocket to connect if it's still establishing
                    import asyncio
                    await asyncio.sleep(0.1)

                    await check_session_readiness_and_notify(session, session_id)
                else:
                    logging.error(f"Session {session_id} not found")
                    continue

            if message["type"] == "prompt":
                prompt = message["voicePrompt"]

                # Get session for language configuration
                if session_id not in translation_sessions:
                    continue
                    
                session = translation_sessions[session_id]
                
                # Check if session is fully ready (both calls answered and websockets connected)
                if not (session.source_call_answered and session.target_call_answered and 
                        session.source_websocket and session.target_websocket):
                    continue  # Skip this prompt if session not fully ready
                
                source_lang = session.source_language
                target_lang = session.target_language

                # Translate and send to target
                try:
                    async for event in translate_text_streaming(prompt, source_lang, target_lang):
                        if "token" in event or event.get("last"):
                            try:
                                await session.target_websocket.send_json(event)
                            except Exception as send_error:
                                logging.error(f"Failed to send to target: {send_error}")
                                break
                except Exception as e:
                    logging.error(f"Translation error: {e}")

            if message["type"] == "error":
                logging.error(f"Source WebSocket error: {message}")

    except Exception as e:
        # Check if this is a normal close (code 1000) vs an actual error
        error_str = str(e)
        if "1000" in error_str or "Closing websocket session" in error_str:
            logging.info(f"Source WebSocket closed normally: {e}")
        else:
            logging.error(f"Source WebSocket error: {e}")
    finally:
        # Only cleanup if session still exists (avoid double cleanup)
        if session_id in translation_sessions:
            await cleanup_session(session_id)
        logging.info("Source client disconnected.")

@app.websocket("/ws/target/{session_id}")
async def target_websocket_endpoint(websocket: WebSocket, session_id: str):
    """WebSocket endpoint for target language callers"""
    await websocket.accept()
    call_sid: Optional[str] = None
    logging.info(f"Target WebSocket connected for session {session_id}")

    try:
        while True:
            data = await websocket.receive_text()
            message = json.loads(data)
            msg_type = message.get("type", "unknown")

            if message["type"] == "setup":
                call_sid = message["callSid"]

                # Update session with target WebSocket
                if session_id in translation_sessions:
                    session = translation_sessions[session_id]
                    session.target_call_sid = call_sid
                    session.target_websocket = websocket

                    # Small delay to allow source WebSocket to connect if it's still establishing
                    import asyncio
                    await asyncio.sleep(0.1)

                    await check_session_readiness_and_notify(session, session_id)
                else:
                    logging.error(f"Session {session_id} not found")
                    continue

            if message["type"] == "prompt":
                prompt = message["voicePrompt"]

                if session_id in translation_sessions:
                    session = translation_sessions[session_id]
                    
                    # Check if session is fully ready (both calls answered and websockets connected)
                    if not (session.source_call_answered and session.target_call_answered and 
                            session.source_websocket and session.target_websocket):
                        continue  # Skip this prompt if session not fully ready
                    
                    target_lang = session.target_language
                    source_lang = session.source_language

                    # Translate and send to source
                    try:
                        async for event in translate_text_streaming(prompt, target_lang, source_lang):
                            if "token" in event or event.get("last"):
                                try:
                                    await session.source_websocket.send_json(event)
                                except Exception as send_error:
                                    logging.error(f"Failed to send to source: {send_error}")
                                    break
                    except Exception as e:
                        logging.error(f"Translation error: {e}")

            if message["type"] == "error":
                logging.error(f"Target WebSocket error: {message}")

    except Exception as e:
        # Check if this is a normal close (code 1000) vs an actual error
        error_str = str(e)
        if "1000" in error_str or "Closing websocket session" in error_str:
            logging.info(f"Target WebSocket closed normally: {e}")
        else:
            logging.error(f"Target WebSocket error: {e}")
    finally:
        # Only cleanup if session still exists (avoid double cleanup)
        if session_id in translation_sessions:
            await cleanup_session(session_id)
        logging.info("Target client disconnected.")


@app.post("/voice/target/{session_id}")
async def target_voice_webhook(request: Request, session_id: str):
    """Handle outbound target language calls"""
    try:
        form_data = await request.form()
        call_sid = form_data.get("CallSid")
        call_status = form_data.get("CallStatus")

        # Check if this is a status callback
        callback_source = form_data.get("CallbackSource")
        is_status_callback = callback_source is not None

        if is_status_callback:
            if call_status in ["completed", "busy", "no-answer", "failed"]:
                if session_id in translation_sessions:
                    await cleanup_session(session_id)
            return Response(content='<?xml version="1.0" encoding="UTF-8"?><Response></Response>', media_type="text/xml")

        # Get the host from request headers
        host = request.headers.get('host')
        if not host:
            host = str(request.url).split('/')[2]

        # Extract hostname and construct WebSocket URL
        hostname = host.split(':')[0] if ':' in host else host
        ws_url = f"wss://{hostname}/ws/target/{session_id}"

        # Get target language and TTS settings from session or defaults
        target_language = "en-US"
        target_tts_provider = "ElevenLabs"
        target_voice = ""
        if session_id in translation_sessions:
            session = translation_sessions[session_id]
            target_language = session.target_language
            target_tts_provider = session.target_tts_provider
            target_voice = session.target_voice
            session.target_call_answered = True

        # Generate TwiML response
        twiml = generate_conversation_relay_twiml(
            ws_url=ws_url,
            language=target_language,
            tts_provider=target_tts_provider,
            voice=target_voice
        )

        return Response(content=twiml, media_type="text/xml")
    except Exception as e:
        logging.error(f"Error in target webhook: {e}")
        import traceback
        logging.error(f"Traceback: {traceback.format_exc()}")
        # Return a simple TwiML that says something went wrong
        error_twiml = '<?xml version="1.0" encoding="UTF-8"?><Response><Say>An error occurred connecting the call.</Say></Response>'
        return Response(content=error_twiml, media_type="text/xml")

@app.post("/voice/source/{session_id}")
async def source_voice_webhook(request: Request, session_id: str):
    """Handle outbound source language calls"""
    try:
        form_data = await request.form()
        call_sid = form_data.get("CallSid")
        call_status = form_data.get("CallStatus")

        # Check if this is a status callback
        callback_source = form_data.get("CallbackSource")
        is_status_callback = callback_source is not None

        if is_status_callback:
            if call_status in ["completed", "busy", "no-answer", "failed"]:
                if session_id in translation_sessions:
                    await cleanup_session(session_id)
            return Response(content='<?xml version="1.0" encoding="UTF-8"?><Response></Response>', media_type="text/xml")

        # Get the host from request headers
        host = request.headers.get('host')
        if not host:
            host = str(request.url).split('/')[2]

        # Extract hostname and construct WebSocket URL
        hostname = host.split(':')[0] if ':' in host else host
        ws_url = f"wss://{hostname}/ws/source/{session_id}"

        # Get source language and TTS settings from session or defaults
        source_language = "en-US"
        source_tts_provider = "ElevenLabs"
        source_voice = ""

        if session_id in translation_sessions:
            session = translation_sessions[session_id]
            source_language = session.source_language or "en-US"
            source_tts_provider = session.source_tts_provider or "ElevenLabs"
            source_voice = session.source_voice or ""
            session.source_call_answered = True
        else:
            logging.error(f"Session {session_id} not found")
            error_twiml = '<?xml version="1.0" encoding="UTF-8"?><Response><Say>Session not found. Please try again.</Say></Response>'
            return Response(content=error_twiml, media_type="text/xml")

        # Generate TwiML response
        twiml = generate_conversation_relay_twiml(
            ws_url=ws_url,
            language=source_language,
            tts_provider=source_tts_provider,
            voice=source_voice
        )

        return Response(content=twiml, media_type="text/xml")
    except Exception as e:
        logging.error(f"Error in source webhook: {e}")
        import traceback
        logging.error(f"Traceback: {traceback.format_exc()}")
        # Return a simple TwiML that says something went wrong
        error_twiml = '<?xml version="1.0" encoding="UTF-8"?><Response><Say>An error occurred connecting the call.</Say></Response>'
        return Response(content=error_twiml, media_type="text/xml")

@app.get("/test-webhook")
async def test_webhook():
    """Test endpoint to verify webhook URLs are working"""
    return {
        "status": "webhook endpoint is working",
        "timestamp": time.time(),
        "active_sessions": len(translation_sessions),
        "session_ids": list(translation_sessions.keys())
    }

@app.get("/")
async def call_form():
    """Serve HTML form for initiating translation calls"""
    return FileResponse("start.html")

@app.post("/initiate-call")
async def initiate_call(request: Request):
    """Handle form submission to initiate translation calls"""
    form_data = await request.form()
    from_number = form_data.get("from_number")
    to_number = form_data.get("to_number")
    source_language = form_data.get("source_language")
    target_language = form_data.get("target_language")
    source_tts_provider = form_data.get("source_tts_provider", "ElevenLabs")
    source_voice = form_data.get("source_voice", "")
    target_tts_provider = form_data.get("target_tts_provider", "ElevenLabs")
    target_voice = form_data.get("target_voice", "")
    play_waiting_music = form_data.get("play_waiting_music") == "on"

    # Validate and format phone numbers
    if from_number:
        from_number = from_number.strip()
        if not from_number.startswith('+'):
            from_number = '+' + from_number.lstrip('+')
    
    if to_number:
        to_number = to_number.strip()
        if not to_number.startswith('+'):
            to_number = '+' + to_number.lstrip('+')
    
    # Validate phone number format (basic check - should have at least 10 digits after +)
    if from_number and len(from_number.replace('+', '')) < 10:
        return HTMLResponse(
            content=f"<h1>Error: Invalid phone number</h1><p>Source phone number must be in international format (e.g., +1234567890)</p><a href='/'>Go back</a>",
            status_code=400
        )
    
    if to_number and len(to_number.replace('+', '')) < 10:
        return HTMLResponse(
            content=f"<h1>Error: Invalid phone number</h1><p>Target phone number must be in international format (e.g., +1234567890)</p><a href='/'>Go back</a>",
            status_code=400
        )

    # Validate required fields
    if not all([from_number, to_number, source_language, target_language]):
        return HTMLResponse(
            content="<h1>Error: All fields are required</h1><a href='/'>Go back</a>",
            status_code=400
        )

    # Get Twilio phone number from environment
    twilio_number = os.getenv("TWILIO_PHONE_NUMBER")
    if not twilio_number:
        return HTMLResponse(
            content="<h1>Error: Twilio phone number not configured</h1><a href='/'>Go back</a>",
            status_code=500
        )

    try:
        # Create unique session ID
        session_id = f"session_{int(time.time())}_{from_number.replace('+', '')}_{to_number.replace('+', '')}"

        # Create translation session
        session = TranslationSession(session_id)
        session.source_phone_number = from_number
        session.target_phone_number = to_number
        session.source_language = source_language
        session.target_language = target_language
        session.source_tts_provider = source_tts_provider
        session.source_voice = source_voice
        session.target_tts_provider = target_tts_provider
        session.target_voice = target_voice
        session.host = request.headers.get('host')
        session.play_waiting_music = play_waiting_music
        translation_sessions[session_id] = session

        logging.info(f"Created session: {from_number} ({source_language}) -> {to_number} ({target_language})")

        # Create outbound calls to both parties
        await create_outbound_source_call(session_id, session.host, from_number, twilio_number)
        await create_outbound_target_call(session_id, session.host, to_number, twilio_number)


        return JSONResponse(
            content={
                "status": "success",
                "message": "call started successfully",
                "session_id": session_id,
                "from_number": from_number,
                "to_number": to_number,
                "source_language": source_language,
                "target_language": target_language
            },
            status_code=200
        )

    except Exception as e:
        logging.error(f"Error initiating call: {e}")
        return HTMLResponse(
            content=f"<h1>Error: {str(e)}</h1><a href='/'>Go back</a>",
            status_code=500
        )

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080)

