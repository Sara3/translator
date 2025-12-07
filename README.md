# ConversationRelay Translate

Real-time voice translation for phone calls using FastAPI, Twilio, and OpenAI.

## Quick Start

### 1. Set Up Virtual Environment (Recommended)

```bash
# Create virtual environment
python -m venv venv

# Activate it
# On macOS/Linux:
source venv/bin/activate

# On Windows:
# venv\Scripts\activate
```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure Environment

Create a `.env` file with your API credentials:

```bash
# Copy the example file
cp .env.example .env

# Then edit .env with your actual credentials
```

Your `.env` file should contain:

```env
# Twilio Configuration
TWILIO_ACCOUNT_SID=your_twilio_account_sid
TWILIO_AUTH_TOKEN=your_twilio_auth_token
TWILIO_PHONE_NUMBER=+1234567890  # Your Twilio phone number

# OpenAI Configuration
OPENAI_API_KEY=sk-your_openai_api_key
```

**Note**: Phone numbers for callers are entered in the web interface, NOT in the `.env` file.

### 4. Run the Application

```bash
python main.py
```

The server will start on `http://localhost:8080`

### 5. Expose with Ngrok

In a new terminal window:

```bash
ngrok http 8080
```

### 6. Access the Interface

Open the Ngrok public URL in your browser (e.g., `https://abc123.ngrok.io`)

**Important**: Use the Ngrok URL, not localhost, as Twilio needs to access your webhooks.

### 7. Make a Call

In the web interface:
1. Enter the source caller's phone number (international format: +1234567890)
2. Enter the target caller's phone number (international format: +1234567890)
3. Select languages for both parties
4. Click "Start Call"

Both phones will ring, and once answered, translation begins automatically!

## Features

- **Bidirectional Translation**: Both parties hear translations in their language
- **Real-time Streaming**: Instant translation with minimal delay
- **Multiple Languages**: Support for English, Spanish, French, German, Italian, Arabic, Chinese, and more
- **Web Interface**: Browser-based call initiation
- **Session Management**: Automatic cleanup and error handling

## Important Notes

- Phone numbers must be in international format (e.g., +1234567890)
- For Twilio trial accounts, verify recipient phone numbers first

## Architecture

```
Source Caller → WebSocket → Translation → WebSocket → Target Caller
     ↑                                                      ↓
     ←──────── WebSocket ← Translation ←────────    WebSocket
```

Each caller speaks in their language and hears translations in real-time.
