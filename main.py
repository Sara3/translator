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
from litellm import acompletion
import litellm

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
    """Streaming translation function using OpenAI with high accuracy for medical contexts"""
    # Extract language codes for better prompt clarity
    source_lang_name = source_lang.split('-')[0].upper()  # e.g., "en" -> "EN"
    target_lang_name = target_lang.split('-')[0].upper()  # e.g., "it" -> "IT"
    
    messages = [
        {"role": "system", "content": f"You are a professional medical interpreter providing real-time translation from {source_lang_name} ({source_lang}) to {target_lang_name} ({target_lang}). Critical requirements:\n1. Provide ONLY the direct, accurate translation - no explanations, notes, or additional commentary\n2. Maintain medical terminology accuracy - preserve exact medical terms and meanings\n3. If transcription contains errors, infer the most likely intended meaning based on medical context\n4. Keep translations clear, precise, and natural for spoken medical conversations\n5. Preserve the speaker's tone and intent while ensuring clarity\n6. Handle common medical phrases and terms with highest accuracy\n7. Never omit or add information - translate exactly what is said"},
        {"role": "user", "content": text}
    ]
    # logging.info(f"Translating text: {text} from {source_lang} to {target_lang}")
    stream = await acompletion(
        model="gpt-4o",  # Use full GPT-4o for higher accuracy in medical contexts
        messages=messages,
        stream=True,
        temperature=0.1,  # Lower temperature for more consistent, accurate translations
    )

    full_translation = ""
    token_count = 0
    async for chunk in stream:
        if chunk.choices[0].delta.content is not None:
            token = chunk.choices[0].delta.content
            full_translation += token
            token_count += 1
            # logging.info(f"Received token from llm: {token}")
            yield {
                "token": token,
                "last": False,
                "type": "text",
            }

    logging.info(f"Translation completed: '{text}' -> '{full_translation}' (sent {token_count} tokens)")
    yield {
        "token": "",
        "type": "text",
        "last": True,
    }

def generate_conversation_relay_twiml(ws_url: str, language: str, tts_provider: str, voice: str = "") -> str:
    """Generate TwiML response for ConversationRelay with language and TTS settings"""
      # Validate required parameters
    if not language:
        language = "en-US"  # Default fallback
    if not tts_provider:
        tts_provider = "ElevenLabs"  # Default fallback
    
    voice_attr = f' voice="{voice}"' if voice else ''
    
    # Set transcription provider and model based on language for better accuracy
    if language.startswith('ar-'):
        stt_attr = f' transcriptionProvider="google"'
    else:
        # Use Deepgram with enhanced model for better accuracy
        stt_attr = f' transcriptionProvider="deepgram" transcriptionModel="nova-2"'

    twiml = '''<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Pause length="1"/>
    <Connect>
        <ConversationRelay
            debug="speaker-events"
            url="''' + ws_url + '''"
            language="''' + language + '''"
            ttsProvider="''' + tts_provider + '''"
            ''' + voice_attr + '''
            ''' + stt_attr + '''/>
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

    logging.info(f"Session {session_id} readiness check - Source answered: {session.source_call_answered}, Target answered: {session.target_call_answered}, Source WS: {session.source_websocket is not None}, Target WS: {session.target_websocket is not None}")

    if not (source_ready and target_ready):
        logging.info(f"Session {session_id} not ready - waiting for both parties to connect")

        wait_event = {
            "type": "play",
            "source": wait_url,
            "loop": 0,
            "preemptible": True,
            "interruptible": False
        }

        # Send waiting message only to the connected party
        if source_ready and not target_ready:
            # Only source is connected, tell them target is connecting
            wait_message = {
                "type": "text",
                "token": "Waiting for the other party to connect...",
                "last": True
            }
            try:
                if session.source_websocket:
                    await session.source_websocket.send_json(wait_message)
                    logging.info(f"Sent waiting message to source WebSocket")
            except Exception as e:
                logging.error(f"Error sending wait message to source WebSocket: {e}")
        elif target_ready and not source_ready:
            # Only target is connected, tell them source is connecting
            wait_message = {
                "type": "text",
                "token": "Waiting for the other party to connect...",
                "last": True
            }
            try:
                if session.target_websocket:
                    await session.target_websocket.send_json(wait_message)
                    logging.info(f"Sent waiting message to target WebSocket")
            except Exception as e:
                logging.error(f"Error sending wait message to target WebSocket: {e}")

        return False
    else:
        # Session is ready - both calls answered and websockets connected
        logging.info(f"Session {session_id} ready for translation - both calls answered and websockets connected")

        # Send a ready message to both parties
        ready_event = {
            "type": "text",
            "token": "Translation session started. You can now speak.",
            "last": True
        }

        try:
            if session.source_websocket:
                await session.source_websocket.send_json(ready_event)
                logging.info(f"Sent ready message to source WebSocket")
        except Exception as e:
            logging.error(f"Error sending ready message to source WebSocket: {e}")

        try:
            if session.target_websocket:
                await session.target_websocket.send_json(ready_event)
                logging.info(f"Sent ready message to target WebSocket")
        except Exception as e:
            logging.error(f"Error sending ready message to target WebSocket: {e}")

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
            logging.info(f"Formatted target number to: {target_number}")

        # Use the host passed from the incoming request
        webhook_url = f"https://{host}/voice/target/{session_id}"
        logging.info(f"Webhook URL for target caller: {webhook_url}")
        logging.info(f"Creating outbound call: from={twilio_number}, to={target_number}")
        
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
        logging.info(f"Created outbound call to target number: {call.sid}, Status: {call.status}")
        logging.info(f"Call SID: {call.sid}, Webhook URL: {webhook_url}")
        
        # Log call details for debugging
        from_number = getattr(call, 'from_', getattr(call, 'from', 'unknown'))
        logging.info(f"Target call details - SID: {call.sid}, Status: {call.status}, To: {call.to}, From: {from_number}")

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
            logging.info(f"Formatted source number to: {source_number}")

        # Use the host passed from the incoming request
        webhook_url = f"https://{host}/voice/source/{session_id}"
        logging.info(f"Webhook URL for source caller: {webhook_url}")
        logging.info(f"Host used for webhook: {host}")
        logging.info(f"Session ID for webhook: {session_id}")
        logging.info(f"Creating outbound call: from={twilio_number}, to={source_number}")
        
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
        logging.info(f"Created outbound call to source number: {call.sid}, Status: {call.status}")
        logging.info(f"Call SID: {call.sid}, Webhook URL: {webhook_url}")
        
        # Log call details for debugging
        from_number = getattr(call, 'from_', getattr(call, 'from', 'unknown'))
        logging.info(f"Source call details - SID: {call.sid}, Status: {call.status}, To: {call.to}, From: {from_number}")
        
        # Fetch updated call status after delays to track progress
        import asyncio
        for delay in [2, 5, 10, 15]:
            await asyncio.sleep(delay - (2 if delay == 2 else delay - 5))
            try:
                updated_call = twilio_client.calls(call.sid).fetch()
                logging.info(f"Source call status after {delay}s - SID: {updated_call.sid}, Status: {updated_call.status}")
                
                if updated_call.status == 'failed':
                    error_code = getattr(updated_call, 'error_code', None)
                    error_message = getattr(updated_call, 'error_message', 'No error message')
                    logging.error(f"Source call FAILED! Error Code: {error_code}, Message: {error_message}")
                    logging.error(f"Check Twilio console for call SID: {call.sid}")
                    logging.error(f"This usually means:")
                    logging.error(f"  1. Phone number is not verified (Trial account restriction)")
                    logging.error(f"  2. Phone number format is invalid")
                    logging.error(f"  3. Call was blocked or rejected")
                    break
                elif updated_call.status == 'completed':
                    logging.info(f"Source call completed successfully")
                    break
                elif updated_call.status in ['no-answer', 'busy', 'canceled']:
                    logging.warning(f"Source call ended with status: {updated_call.status}")
                    if updated_call.status == 'no-answer':
                        logging.warning(f"Source phone did not answer. Make sure the phone is on and can receive calls.")
                    break
                elif updated_call.status == 'in-progress':
                    logging.info(f"Source call is in progress - phone should be ringing")
            except Exception as e:
                logging.error(f"Error fetching source call status: {e}")

    except Exception as e:
        logging.error(f"Error creating outbound source call: {e}")
        import traceback
        logging.error(f"Traceback: {traceback.format_exc()}")

@app.websocket("/ws/source/{session_id}")
async def source_websocket_endpoint(websocket: WebSocket, session_id: str):
    """WebSocket endpoint for source language callers"""
    await websocket.accept()
    call_sid: Optional[str] = None

    try:
        while True:
            data = await websocket.receive_text()
            message = json.loads(data)
            logging.info(f"Source WebSocket Message: {message}")

            if message["type"] == "setup":
                call_sid = message["callSid"]
                logging.info(f"Source setup initiated for call SID: {call_sid}")

                # Update session with source WebSocket
                if session_id in translation_sessions:
                    session = translation_sessions[session_id]
                    session.source_websocket = websocket
                    logging.info(f"Source WebSocket connected for session {session_id}")

                    # Small delay to allow target WebSocket to connect if it's still establishing
                    import asyncio
                    await asyncio.sleep(0.1)

                    if not await check_session_readiness_and_notify(session, session_id):
                        continue  # Skip this prompt if not ready
                else:
                    logging.error(f"Source WebSocket setup failed - session {session_id} not found")
                    continue

            if message["type"] == "prompt":
                prompt = message["voicePrompt"]
                logging.info(f"Source prompt: {prompt}")

                # Get session for language configuration
                if session_id in translation_sessions:
                    session = translation_sessions[session_id]
                    
                    # Check if session is fully ready (both calls answered and websockets connected)
                    if not (session.source_call_answered and session.target_call_answered and 
                            session.source_websocket and session.target_websocket):
                        logging.warning(f"Session not fully ready - Source answered: {session.source_call_answered}, "
                                      f"Target answered: {session.target_call_answered}, "
                                      f"Source WS: {session.source_websocket is not None}, "
                                      f"Target WS: {session.target_websocket is not None}")
                        logging.warning("Skipping source prompt - waiting for both parties to be ready")
                        continue  # Skip this prompt if session not fully ready
                    
                    source_lang = session.source_language
                    target_lang = session.target_language
                    
                    # Debug: Log the languages being used
                    logging.info(f"=== TRANSLATION DEBUG ===")
                    logging.info(f"Source language from session: '{source_lang}'")
                    logging.info(f"Target language from session: '{target_lang}'")
                    logging.info(f"Translating: '{prompt}' from {source_lang} to {target_lang}")

                    # BIDIRECTIONAL TRANSLATION: Source speaks → translate to target's language → target hears
                    # Source speaks source_lang → target hears target_lang
                    try:
                        event_count = 0
                        async for event in translate_text_streaming(prompt, source_lang, target_lang):
                            # Send each token as it comes to the TARGET (receiver)
                            # Check for token key existence OR last flag (handles empty strings correctly)
                            if "token" in event or event.get("last"):
                                try:
                                    event_count += 1
                                    await session.target_websocket.send_json(event)
                                    logging.debug(f"Sending translation event #{event_count} to target: {event}")
                                except Exception as send_error:
                                    logging.error(f"Failed to send translation event to target WebSocket: {send_error}")
                                    break  # Stop sending if WebSocket is broken
                    except Exception as e:
                        logging.error(f"Translation error in source WebSocket: {e}")

                    logging.info(f"Source spoke in {source_lang}, target hears in {target_lang}")

            if message["type"] == "info":
                logging.info(f"Source info: {message}")
                # When agentSpeaking is on, it means the call is active and ready
                # This is a good sign that the call is connected
                if message.get("name") == "agentSpeaking" and message.get("value") == "on":
                    logging.info(f"Source call is active - agent speaking detected")

            if message["type"] == "interrupt":
                logging.info("Source interrupted")

            if message["type"] == "error":
                logging.error("Source WebSocket error")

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

    try:
        while True:
            data = await websocket.receive_text()
            message = json.loads(data)
            # logging.info(f"Target WebSocket Message: {message}")

            if message["type"] == "setup":
                call_sid = message["callSid"]
                logging.info(f"Target ws setup initiated for call SID: {call_sid}")

                # Update session with target WebSocket
                if session_id in translation_sessions:
                    session = translation_sessions[session_id]
                    session.target_call_sid = call_sid
                    session.target_websocket = websocket
                    logging.info(f"Target WebSocket connected for session {session_id}")

                    # Small delay to allow source WebSocket to connect if it's still establishing
                    import asyncio
                    await asyncio.sleep(0.1)

                    if not await check_session_readiness_and_notify(session, session_id):
                        continue  # Skip this prompt if not ready
                else:
                    logging.error(f"Target WebSocket setup failed - session {session_id} not found")
                    continue

            if message["type"] == "prompt":
                # TWO-WAY TRANSLATION: Target speaks → translate → source hears
                prompt = message["voicePrompt"]
                logging.info(f"Target prompt: {prompt}")

                if session_id in translation_sessions:
                    session = translation_sessions[session_id]
                    
                    # Check if session is fully ready (both calls answered and websockets connected)
                    if not (session.source_call_answered and session.target_call_answered and 
                            session.source_websocket and session.target_websocket):
                        logging.warning(f"Session not fully ready - Source answered: {session.source_call_answered}, "
                                      f"Target answered: {session.target_call_answered}, "
                                      f"Source WS: {session.source_websocket is not None}, "
                                      f"Target WS: {session.target_websocket is not None}")
                        logging.warning("Skipping target prompt - waiting for both parties to be ready")
                        continue  # Skip this prompt if session not fully ready
                    
                    target_lang = session.target_language
                    source_lang = session.source_language
                    
                    # Debug: Log the languages being used
                    logging.info(f"=== TRANSLATION DEBUG (Target to Source) ===")
                    logging.info(f"Target language: '{target_lang}'")
                    logging.info(f"Source language: '{source_lang}'")
                    logging.info(f"Translating: '{prompt}' from {target_lang} to {source_lang}")

                    # BIDIRECTIONAL TRANSLATION: Target speaks → translate to source's language → source hears
                    # Target speaks target_lang → source hears source_lang
                    try:
                        event_count = 0
                        async for event in translate_text_streaming(prompt, target_lang, source_lang):
                            # Send each token as it comes to the SOURCE (receiver)
                            # Check for token key existence OR last flag (handles empty strings correctly)
                            if "token" in event or event.get("last"):
                                try:
                                    event_count += 1
                                    await session.source_websocket.send_json(event)
                                    logging.debug(f"Sending translation event #{event_count} to source: {event}")
                                except Exception as send_error:
                                    logging.error(f"Failed to send translation event to source WebSocket: {send_error}")
                                    break  # Stop sending if WebSocket is broken
                    except Exception as e:
                        logging.error(f"Translation error in target WebSocket: {e}")

                    logging.info(f"Target spoke in {target_lang}, source hears in {source_lang}")

            if message["type"] == "info":
                logging.info(f"Target info: {message}")
                # When agentSpeaking is on, it means the call is active and ready
                # This is a good sign that the call is connected
                if message.get("name") == "agentSpeaking" and message.get("value") == "on":
                    logging.info(f"Target call is active - agent speaking detected")

            if message["type"] == "interrupt":
                logging.warning("Target interrupted")

            if message["type"] == "error":
                logging.error("Target WebSocket error")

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
        logging.info(f"=== TARGET WEBHOOK CALLED === Session: {session_id}")
        logging.info(f"Request URL: {request.url}")
        logging.info(f"Request headers: {dict(request.headers)}")
        
        form_data = await request.form()
        call_sid = form_data.get("CallSid")
        from_number = form_data.get("From")
        to_number = form_data.get("To")
        call_status = form_data.get("CallStatus")

        logging.info(f"Outbound target call from {from_number} to {to_number} with SID: {call_sid}, Status: {call_status}")
        logging.info(f"All form data keys: {list(form_data.keys())}")
        logging.info(f"Request headers: {dict(request.headers)}")
        logging.info(f"Request URL: {request.url}")

        # Check if this is a status callback
        # Status callbacks have CallbackSource field
        callback_source = form_data.get("CallbackSource")
        is_status_callback = callback_source is not None

        logging.info(f"Webhook analysis - CallbackSource: {callback_source}, CallStatus: {call_status}, IsStatusCallback: {is_status_callback}")

        if is_status_callback:
            logging.info(f"Target status callback received: {call_status}")
            # Only mark as answered for completed status callbacks that indicate successful call completion
            # Don't mark as answered for "in-progress" status callbacks as that's handled by the main webhook
            if call_status in ["completed", "busy", "no-answer", "failed"]:
                logging.info(f"Target call ended with status: {call_status}")
                # Clean up session if call failed
                if session_id in translation_sessions:
                    await cleanup_session(session_id)
                return Response(content='<?xml version="1.0" encoding="UTF-8"?><Response></Response>', media_type="text/xml")
            else:
                # For other statuses like "in-progress", just acknowledge without marking as answered
                return Response(content='<?xml version="1.0" encoding="UTF-8"?><Response></Response>', media_type="text/xml")

        # For outbound calls, Twilio calls the webhook when the call is answered
        # The status should be 'in-progress' or 'ringing' when the webhook is called
        # We always return TwiML to connect the call to ConversationRelay

        # Get the host from request headers
        host = request.headers.get('host')
        if not host:
            # Fallback to using the request URL
            host = str(request.url).split('/')[2]

        # Extract hostname and construct WebSocket URL
        # Handle cases like 'example.com:443' or 'example.com'
        hostname = host.split(':')[0] if ':' in host else host
        ws_url = f"wss://{hostname}/ws/target/{session_id}"
        logging.info(f"Target WebSocket URL: {ws_url}")

        logging.info(f"=== PROCESSING MAIN TARGET WEBHOOK - Generating TwiML ===")

        # Get target language and TTS settings from session or defaults
        target_language = "en-US"  # Default fallback
        target_tts_provider = "ElevenLabs"  # Default fallback
        target_voice = ""
        if session_id in translation_sessions:
            session = translation_sessions[session_id]
            target_language = session.target_language
            target_tts_provider = session.target_tts_provider
            target_voice = session.target_voice
            # Mark target call as answered (SID should already be set)
            session.target_call_answered = True
            logging.info(f"Target webhook - Marked call as answered: call_sid={call_sid}, answered={session.target_call_answered}, ws: {session.target_websocket is not None}")
        else:
            logging.warning(f"Target webhook - Session {session_id} not found! Using defaults.")

        # Generate TwiML response using the new function
        twiml = generate_conversation_relay_twiml(
            ws_url=ws_url,
            language=target_language,
            tts_provider=target_tts_provider,
            voice=target_voice
        )

        logging.info(f"Returning TwiML for target call {call_sid} with ConversationRelay")
        logging.info(f"Target TwiML content: {twiml}")

        logging.info(f"=== MAIN TARGET WEBHOOK - TwiML Response Sent ===")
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
        # Log immediately when webhook is called
        logging.info(f"=== SOURCE WEBHOOK CALLED === Session: {session_id}")

        form_data = await request.form()
        call_sid = form_data.get("CallSid")
        from_number = form_data.get("From")
        to_number = form_data.get("To")
        call_status = form_data.get("CallStatus")

        logging.info(f"Outbound source call from {from_number} to {to_number} with SID: {call_sid}, Status: {call_status}")
        logging.info(f"All form data keys: {list(form_data.keys())}")
        logging.info(f"Request headers: {dict(request.headers)}")
        logging.info(f"Request URL: {request.url}")

        # Check if this is a status callback
        # Status callbacks have CallbackSource field
        callback_source = form_data.get("CallbackSource")
        is_status_callback = callback_source is not None

        logging.info(f"Webhook analysis - CallbackSource: {callback_source}, CallStatus: {call_status}, IsStatusCallback: {is_status_callback}")

        if is_status_callback:
            logging.info(f"Source status callback received: {call_status}")
            # Only mark as answered for completed status callbacks that indicate successful call completion
            # Don't mark as answered for "in-progress" status callbacks as that's handled by the main webhook
            if call_status in ["completed", "busy", "no-answer", "failed"]:
                logging.info(f"Source call ended with status: {call_status}")
                # Clean up session if call failed
                if session_id in translation_sessions:
                    await cleanup_session(session_id)
                return Response(content='<?xml version="1.0" encoding="UTF-8"?><Response></Response>', media_type="text/xml")
            else:
                # For other statuses like "in-progress", just acknowledge without marking as answered
                return Response(content='<?xml version="1.0" encoding="UTF-8"?><Response></Response>', media_type="text/xml")

        # For outbound calls, Twilio calls the webhook when the call is answered
        # The status should be 'in-progress' or 'ringing' when the webhook is called
        # We always return TwiML to connect the call to ConversationRelay

        # Get the host from request headers
        host = request.headers.get('host')
        if not host:
            # Fallback to using the request URL
            host = str(request.url).split('/')[2]

        # Extract hostname and construct WebSocket URL
        # Handle cases like 'example.com:443' or 'example.com'
        hostname = host.split(':')[0] if ':' in host else host
        ws_url = f"wss://{hostname}/ws/source/{session_id}"
        logging.info(f"Source WebSocket URL: {ws_url}")

        logging.info(f"=== PROCESSING MAIN SOURCE WEBHOOK - Generating TwiML ===")

        # Get source language and TTS settings from session or defaults
        source_language = "en-US"  # Default fallback
        source_tts_provider = "ElevenLabs"  # Default fallback
        source_voice = ""

        if session_id in translation_sessions:
            session = translation_sessions[session_id]
            source_language = session.source_language or "en-US"
            source_tts_provider = session.source_tts_provider or "ElevenLabs"
            source_voice = session.source_voice or ""

            # Log session details before updating
            logging.info(f"Source webhook - Session found with SID: {session.source_call_sid}, answered: {session.source_call_answered}, ws: {session.source_websocket is not None}")

            # Mark source call as answered (SID should already be set)
            session.source_call_answered = True
            logging.info(f"Source webhook - Marked call as answered: call_sid={call_sid}, answered={session.source_call_answered}")
        else:
            logging.error(f"Source webhook - Session {session_id} not found! Available sessions: {list(translation_sessions.keys())}")
            # Return error TwiML if session not found
            error_twiml = '<?xml version="1.0" encoding="UTF-8"?><Response><Say>Session not found. Please try again.</Say></Response>'
            return Response(content=error_twiml, media_type="text/xml")

         # Generate TwiML response using the new function
        twiml = generate_conversation_relay_twiml(
            ws_url=ws_url,
            language=source_language,
            tts_provider=source_tts_provider,
            voice=source_voice
        )

        logging.info(f"Returning TwiML for source call {call_sid} with ConversationRelay")
        logging.info(f"Source TwiML content: {twiml}")

        logging.info(f"=== MAIN SOURCE WEBHOOK - TwiML Response Sent ===")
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

    # Debug: Log raw form data
    logging.info(f"=== RAW FORM DATA ===")
    logging.info(f"Raw from_number: '{from_number}' (length: {len(from_number) if from_number else 0})")
    logging.info(f"Raw to_number: '{to_number}' (length: {len(to_number) if to_number else 0})")
    logging.info(f"All form data keys: {list(form_data.keys())}")

    # Validate and format phone numbers
    if from_number:
        from_number = from_number.strip()
        if not from_number.startswith('+'):
            from_number = '+' + from_number.lstrip('+')
        logging.info(f"Formatted from_number: '{from_number}' (length: {len(from_number)})")
    
    if to_number:
        to_number = to_number.strip()
        if not to_number.startswith('+'):
            to_number = '+' + to_number.lstrip('+')
        logging.info(f"Formatted to_number: '{to_number}' (length: {len(to_number)})")
    
    # Validate phone number format (basic check - should have at least 10 digits after +)
    if from_number and len(from_number.replace('+', '')) < 10:
        return HTMLResponse(
            content=f"<h1>Error: Invalid source phone number format: {from_number}</h1><p>Phone numbers must be in international format with country code (e.g., +1234567890). Received length: {len(from_number.replace('+', ''))} digits</p><a href='/'>Go back</a>",
            status_code=400
        )
    
    if to_number and len(to_number.replace('+', '')) < 10:
        return HTMLResponse(
            content=f"<h1>Error: Invalid target phone number format: {to_number}</h1><p>Phone numbers must be in international format with country code (e.g., +1234567890). Received length: {len(to_number.replace('+', ''))} digits</p><a href='/'>Go back</a>",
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
    
    # Log the Twilio number being used
    logging.info(f"Using Twilio number: {twilio_number} for both calls")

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
        session.play_waiting_music = play_waiting_music  # Set the flag
        translation_sessions[session_id] = session

        logging.info(f"Created manual translation session: {session_id}")
        logging.info(f"From: {from_number} ({source_language}) -> To: {to_number} ({target_language})")
        logging.info(f"Source TTS: {source_tts_provider}/{source_voice}, Target TTS: {target_tts_provider}/{target_voice}")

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

