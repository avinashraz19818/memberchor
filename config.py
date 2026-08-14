"""
Members Chor Bot - Configuration File
Fill in your actual values below.
"""

# ==================== TELEGRAM API CREDENTIALS ====================
# Get from https://my.telegram.org/apps
API_ID = 21538384          # Replace with your API ID (integer)
API_HASH = "9b8e9b10a5c34b67054aceca02bf423e"  # Replace with your API Hash

# Bot token from @BotFather
BOT_TOKEN = "8751251889:AAEnJAARXQeEoU2KramnouCxynoD3WSKFV8"  # Replace with your bot token

# ==================== ADMIN SETTINGS ====================
# List of Telegram user IDs who have admin access
ADMIN_IDS = [8015937475]    # Replace with your Telegram user ID

# ==================== DATABASE ====================
DATABASE_FILE = "bot_data.db"

# ==================== DELAYS (in seconds) ====================
# Delay between each account joining a channel (avoid flood)
JOIN_DELAY = 3

# Delay between each account joining live VC
LIVE_DELAY = 2

# Delay between sending DMs to users
MSG_DELAY = 15

# ==================== LIMITS ====================
# Maximum characters allowed in DM message
MAX_MSG_LEN = 4000
