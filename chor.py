import asyncio
import logging
import re
import sys
import datetime
import time
import random
import json
import os
from typing import List, Dict, Optional, Tuple
from telethon import TelegramClient, events, Button
from telethon.tl import types as _tl_types
from telethon.sessions import StringSession
from telethon.errors import (
    SessionPasswordNeededError,
    FloodWaitError,
    UserAlreadyParticipantError,
    InviteRequestSentError,
    MessageNotModifiedError,
    RPCError,
    PhoneNumberInvalidError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
    PhoneNumberBannedError,
    PhoneNumberFloodError,
    AuthKeyDuplicatedError
)
from telethon.tl.functions.messages import ImportChatInviteRequest, CheckChatInviteRequest
from telethon.tl.functions.channels import JoinChannelRequest, LeaveChannelRequest, GetFullChannelRequest
from telethon.tl.functions.account import UpdateStatusRequest, GetAuthorizationsRequest, ResetAuthorizationRequest
from telethon.tl.functions.phone import JoinGroupCallRequest, LeaveGroupCallRequest, GetGroupCallRequest
from telethon.tl.types import DataJSON, InputGroupCall
try:
    from motor.motor_asyncio import AsyncIOMotorClient
    MOTOR_AVAILABLE = True
except ImportError:
    AsyncIOMotorClient = None
    MOTOR_AVAILABLE = False

logging.basicConfig(format='%(asctime)s - %(name)s - %(levelname)s - %(message)s', level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------- CONFIG ----------
API_ID = 21538384  # Replace with your API ID
API_HASH = "9b8e9b10a5c34b67054aceca02bf423e"
BOT_TOKEN = "8751251889:AAEnJAARXQeEoU2KramnouCxynoD3WSKFV8"
MONGO_URI = "mongodb+srv://avinash:avinash12@cluster0.wnwd1fv.mongodb.net/?appName=Cluster0"

WELCOME_IMAGE_URL = None
OWNER_IDS = [8015937475]
KEEP_ALIVE_INTERVAL = 300
START_TIME = datetime.datetime.now()

# ---------- LOGGING CONFIG (defaults; overridden by saved settings) ----------
LOG_CHANNEL_ID = -1003713673579
LOG_ENABLED = True

# ---------- AUTO VC CONFIG ----------
AUTO_VC_POLL_INTERVAL = 45  # seconds between live-VC checks

# ---------- SUBSCRIPTION PACKAGES ----------
SUBSCRIPTION_PACKAGES = {
    '10': {'name': '10 Live Accounts', 'price': 1299, 'accounts': 10},
    '20': {'name': '20 Live Accounts', 'price': 2499, 'accounts': 20},
    '30': {'name': '30 Live Accounts', 'price': 3499, 'accounts': 30},
    '40': {'name': '40 Live Accounts', 'price': 4499, 'accounts': 40},
    '50': {'name': '50 Live Accounts', 'price': 5499, 'accounts': 50},
}

active_clients = {}

# Pending flow states. Every state automatically carries an activity
# timestamp (_ts) so stale flows can be expired — this stops the
# "bot answers something on EVERY message" problem caused by forgotten
# half-finished flows (e.g. user tapped ADD ACCOUNT hours ago and left).
STATE_TTL = 900  # seconds of inactivity after which a pending flow dies

class _StateStore(dict):
    def __setitem__(self, key, value):
        if isinstance(value, dict) and '_ts' not in value:
            value['_ts'] = time.time()
        super().__setitem__(key, value)

task_states = _StateStore()

# ---------- IN-MEMORY STORAGE ----------
in_memory_approved = set()
in_memory_accounts = {}  # user_id -> {phone: session_str}
in_memory_2fa = {}  # (user_id, phone) -> password
in_memory_otp = {}  # (user_id, phone) -> otp
in_memory_channels = {}  # user_id -> {channel_key: {...}}
in_memory_autovc = {}  # user_id -> {channel_key: {...}}
in_memory_settings = {}  # key -> value
in_memory_subscriptions = {}  # user_id -> {package, price, accounts_limit, start_date, end_date, active}
in_memory_blocked_usernames = {}  # owner user_id -> set of usernames (lowercase, no @)
in_memory_blocked_user_ids = {}  # owner user_id -> set of Telegram user IDs
_approval_fail_cache = {}  # user_id -> timestamp of last failed approval check (saves DB hits)
DATA_LOADED = False

# ---------- LOCAL PERSISTENT BACKUP ----------
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'data')
LOCAL_STORE_PATH = os.path.join(DATA_DIR, 'bot_store.json')
_local_store_lock = asyncio.Lock()

def _empty_store():
    return {'approved': [], 'accounts': {}, '2fa': {}, 'otp': {},
            'channels': {}, 'autovc': {}, 'settings': {},
            'subscriptions': {}, 'blocked_usernames': {}, 'blocked_user_ids': {}}

def load_local_store() -> dict:
    try:
        if os.path.exists(LOCAL_STORE_PATH):
            with open(LOCAL_STORE_PATH, 'r', encoding='utf-8') as f:
                data = json.load(f)
            store = _empty_store()
            store.update({k: v for k, v in data.items() if k in store})
            return store
    except Exception as e:
        logger.error(f"Local store read failed: {e}")
    return _empty_store()

async def save_local_store():
    """Mirror everything to disk so a restart never loses state."""
    async with _local_store_lock:
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            store = {
                'approved': sorted(in_memory_approved),
                'accounts': {str(uid): accs for uid, accs in in_memory_accounts.items()},
                '2fa': {f"{uid}|{phone}": pw for (uid, phone), pw in in_memory_2fa.items()},
                'otp': {f"{uid}|{phone}": otp for (uid, phone), otp in in_memory_otp.items()},
                'channels': {str(uid): chans for uid, chans in in_memory_channels.items()},
                'autovc': {str(uid): cfgs for uid, cfgs in in_memory_autovc.items()},
                'settings': in_memory_settings,
                'subscriptions': {str(uid): sub for uid, sub in in_memory_subscriptions.items()},
                'blocked_usernames': {str(uid): sorted(unames) for uid, unames in in_memory_blocked_usernames.items()},
                'blocked_user_ids': {str(uid): sorted(ids) for uid, ids in in_memory_blocked_user_ids.items()},
            }
            tmp = LOCAL_STORE_PATH + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(store, f, indent=2)
            os.replace(tmp, LOCAL_STORE_PATH)
        except Exception as e:
            logger.error(f"Local store write failed: {e}")

# ---------- MONGODB ----------
mongo_client = None
db = None
col_sessions = None
col_history = None
col_approved = None
col_2fa = None
col_user_accounts = None
col_user_otp = None
col_channels = None
col_autovc = None
col_settings = None
col_subscriptions = None
col_blocked_usernames = None
DB_AVAILABLE = False

async def init_db():
    global mongo_client, db, col_sessions, col_history, col_approved, col_2fa
    global col_user_accounts, col_user_otp, col_channels, col_autovc, col_settings
    global col_subscriptions, col_blocked_usernames, DB_AVAILABLE
    if not MOTOR_AVAILABLE:
        logger.warning("⚠️ motor not installed — using local file storage (data/bot_store.json)")
        DB_AVAILABLE = False
        return False
    try:
        mongo_client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=8000)
        db = mongo_client['tg_manager_bot']
        col_sessions = db['bot_sessions']
        col_history = db['bot_history']
        col_approved = db['bot_approved_users']
        col_2fa = db['bot_2fa']
        col_user_accounts = db['user_accounts']
        col_user_otp = db['user_otp']
        col_channels = db['user_channels']
        col_autovc = db['user_autovc']
        col_settings = db['bot_settings']
        col_subscriptions = db['user_subscriptions']
        col_blocked_usernames = db['user_blocked_usernames']

        await mongo_client.admin.command('ping')
        DB_AVAILABLE = True
        logger.info("✅ MongoDB Connected Successfully")
        return True
    except Exception as e:
        logger.warning(f"⚠️ MongoDB Connection Error: {e}")
        logger.warning("⚠️ Using local file storage as fallback (data/bot_store.json)")
        DB_AVAILABLE = False
        return False

# ---------- LOAD DATA FROM DATABASE ----------
async def load_all_data():
    global in_memory_approved, in_memory_accounts, in_memory_2fa, in_memory_otp
    global in_memory_channels, in_memory_autovc, in_memory_settings, DATA_LOADED
    global LOG_ENABLED, LOG_CHANNEL_ID

    # 1) Always load the local file first — this is the restart-safe baseline.
    store = load_local_store()
    in_memory_approved = set(store.get('approved', [])) | set(OWNER_IDS)
    in_memory_accounts = {int(uid): accs for uid, accs in store.get('accounts', {}).items()}
    in_memory_channels = {int(uid): chans for uid, chans in store.get('channels', {}).items()}
    in_memory_autovc = {int(uid): cfgs for uid, cfgs in store.get('autovc', {}).items()}
    in_memory_settings = store.get('settings', {}) or {}
    in_memory_subscriptions.update({int(uid): sub for uid, sub in store.get('subscriptions', {}).items()})
    in_memory_blocked_usernames.update({int(uid): set(unames) for uid, unames in store.get('blocked_usernames', {}).items()})
    in_memory_blocked_user_ids.update({
        int(uid): {int(blocked_id) for blocked_id in ids}
        for uid, ids in store.get('blocked_user_ids', {}).items()
    })
    for key, pw in store.get('2fa', {}).items():
        uid, _, phone = key.partition('|')
        in_memory_2fa[(int(uid), phone)] = pw
    for key, otp in store.get('otp', {}).items():
        uid, _, phone = key.partition('|')
        in_memory_otp[(int(uid), phone)] = otp
    logger.info(f"💾 Local store: {sum(len(a) for a in in_memory_accounts.values())} accounts, "
                f"{sum(len(c) for c in in_memory_channels.values())} channels")

    # 2) Merge MongoDB on top (authoritative when reachable).
    if DB_AVAILABLE:
        try:
            async for doc in col_approved.find({'is_approved': True}):
                in_memory_approved.add(doc['user_id'])

            async for doc in col_user_accounts.find({}):
                uid = doc['user_id']
                in_memory_accounts.setdefault(uid, {}).update(doc.get('accounts', {}) or {})

            async for doc in col_2fa.find({}):
                in_memory_2fa[(doc['user_id'], doc['phone'])] = doc.get('password')

            async for doc in col_user_otp.find({}):
                in_memory_otp[(doc['user_id'], doc['phone'])] = doc.get('otp')

            async for doc in col_channels.find({}):
                uid = doc['user_id']
                in_memory_channels.setdefault(uid, {}).update(doc.get('channels', {}) or {})

            async for doc in col_autovc.find({}):
                uid = doc['user_id']
                in_memory_autovc.setdefault(uid, {}).update(doc.get('configs', {}) or {})

            async for doc in col_settings.find({}):
                in_memory_settings[doc['key']] = doc.get('value')

            if col_subscriptions is not None:
                async for doc in col_subscriptions.find({}):
                    uid = doc['user_id']
                    in_memory_subscriptions[uid] = doc.get('subscription', {})

            if col_blocked_usernames is not None:
                async for doc in col_blocked_usernames.find({}):
                    uid = doc['user_id']
                    # Merge instead of replacing so entries saved during a DB outage survive.
                    in_memory_blocked_usernames.setdefault(uid, set()).update(doc.get('usernames', []))
                    in_memory_blocked_user_ids.setdefault(uid, set()).update(
                        int(blocked_id) for blocked_id in doc.get('user_ids', [])
                    )
        except Exception as e:
            logger.error(f"❌ Mongo load failed (local data retained): {e}")

    # Migrate IDs that older versions accidentally stored in the username list.
    for uid, usernames in list(in_memory_blocked_usernames.items()):
        numeric_entries = {str(value) for value in usernames if str(value).isdigit()}
        if numeric_entries:
            in_memory_blocked_user_ids.setdefault(uid, set()).update(int(value) for value in numeric_entries)
            in_memory_blocked_usernames[uid] = {
                value for value in usernames if str(value) not in numeric_entries
            }
            logger.info(f"🚫 Migrated {len(numeric_entries)} blocked user ID(s) for owner {uid}")

    for owner in OWNER_IDS:
        in_memory_approved.add(owner)

    # 3) Apply persisted runtime settings.
    if 'log_enabled' in in_memory_settings:
        LOG_ENABLED = bool(in_memory_settings['log_enabled'])
    if in_memory_settings.get('log_channel_id'):
        try:
            LOG_CHANNEL_ID = int(in_memory_settings['log_channel_id'])
        except (TypeError, ValueError):
            pass

    DATA_LOADED = True
    await save_local_store()

    logger.info(f"✅ Approved users: {len(in_memory_approved)}")
    logger.info(f"✅ Users with accounts: {len(in_memory_accounts)}")
    logger.info(f"✅ Saved channels: {sum(len(c) for c in in_memory_channels.values())}")
    logger.info(f"✅ Auto-VC configs: {sum(len(c) for c in in_memory_autovc.values())}")
    logger.info(f"✅ Logging: {'ON' if LOG_ENABLED else 'OFF'} → {LOG_CHANNEL_ID}")

# ---------- SETTINGS ----------
async def save_setting(key: str, value):
    in_memory_settings[key] = value
    await save_local_store()
    if DB_AVAILABLE and col_settings is not None:
        try:
            await col_settings.update_one({'key': key}, {'$set': {'key': key, 'value': value}}, upsert=True)
        except Exception as e:
            logger.error(f"Save setting failed: {e}")

async def set_log_enabled(enabled: bool):
    global LOG_ENABLED
    LOG_ENABLED = enabled
    await save_setting('log_enabled', enabled)

async def set_log_channel(channel_id: int):
    global LOG_CHANNEL_ID
    LOG_CHANNEL_ID = channel_id
    await save_setting('log_channel_id', channel_id)

# ---------- SUBSCRIPTION FUNCTIONS ----------
async def create_subscription(user_id: int, package_key: str, price: int, accounts_limit: int, created_by: int, months: int = 1) -> dict:
    now = datetime.datetime.utcnow()
    end = now + datetime.timedelta(days=30 * months)
    sub = {
        'user_id': user_id,
        'package': package_key,
        'price': price,
        'accounts_limit': accounts_limit,
        'start_date': now.isoformat(),
        'end_date': end.isoformat(),
        'active': True,
        'created_by': created_by,
        'months': months,
    }
    in_memory_subscriptions[user_id] = sub
    await save_local_store()
    if DB_AVAILABLE and col_subscriptions is not None:
        try:
            await col_subscriptions.update_one(
                {'user_id': user_id},
                {'$set': {'user_id': user_id, 'subscription': sub}},
                upsert=True
            )
        except Exception as e:
            logger.error(f"Save subscription failed: {e}")
    return sub

async def get_subscription(user_id: int) -> Optional[dict]:
    if user_id in in_memory_subscriptions:
        return in_memory_subscriptions[user_id]
    if DB_AVAILABLE and col_subscriptions is not None:
        try:
            doc = await col_subscriptions.find_one({'user_id': user_id})
            if doc:
                sub = doc.get('subscription', {})
                in_memory_subscriptions[user_id] = sub
                return sub
        except Exception as e:
            logger.error(f"Get subscription failed: {e}")
    return None

async def remove_subscription(user_id: int):
    in_memory_subscriptions.pop(user_id, None)
    await save_local_store()
    if DB_AVAILABLE and col_subscriptions is not None:
        try:
            await col_subscriptions.delete_one({'user_id': user_id})
        except Exception as e:
            logger.error(f"Remove subscription failed: {e}")

async def extend_subscription(user_id: int, extra_months: int) -> Optional[dict]:
    sub = await get_subscription(user_id)
    if not sub:
        return None
    try:
        end = datetime.datetime.fromisoformat(sub['end_date'])
    except Exception:
        end = datetime.datetime.utcnow()
    new_end = end + datetime.timedelta(days=30 * extra_months)
    sub['end_date'] = new_end.isoformat()
    sub['active'] = True
    in_memory_subscriptions[user_id] = sub
    await save_local_store()
    if DB_AVAILABLE and col_subscriptions is not None:
        try:
            await col_subscriptions.update_one({'user_id': user_id}, {'$set': {'subscription': sub}})
        except Exception as e:
            logger.error(f"Extend subscription failed: {e}")
    return sub

async def upgrade_subscription(user_id: int, new_package: str, new_price: int, new_limit: int) -> Optional[dict]:
    sub = await get_subscription(user_id)
    if not sub:
        return None
    sub['package'] = new_package
    sub['price'] = new_price
    sub['accounts_limit'] = new_limit
    in_memory_subscriptions[user_id] = sub
    await save_local_store()
    if DB_AVAILABLE and col_subscriptions is not None:
        try:
            await col_subscriptions.update_one({'user_id': user_id}, {'$set': {'subscription': sub}})
        except Exception as e:
            logger.error(f"Upgrade subscription failed: {e}")
    return sub

def is_subscription_active(sub: dict) -> bool:
    if not sub or not sub.get('active'):
        return False
    try:
        end = datetime.datetime.fromisoformat(sub['end_date'])
        return datetime.datetime.utcnow() < end
    except Exception:
        return False

async def get_subscription_accounts_limit(user_id: int) -> int:
    if user_id in OWNER_IDS:
        return 9999
    sub = await get_subscription(user_id)
    if sub and is_subscription_active(sub):
        return sub.get('accounts_limit', 0)
    return 0

# ---------- BLOCKED USERS FUNCTIONS ----------
async def _save_blocklist(user_id: int):
    """Persist both username- and ID-based block entries for one bot user."""
    await save_local_store()
    if DB_AVAILABLE and col_blocked_usernames is not None:
        try:
            await col_blocked_usernames.update_one(
                {'user_id': user_id},
                {'$set': {
                    'user_id': user_id,
                    'usernames': sorted(in_memory_blocked_usernames.get(user_id, set())),
                    'user_ids': sorted(in_memory_blocked_user_ids.get(user_id, set())),
                }},
                upsert=True
            )
        except Exception as e:
            logger.error(f"Save blocked users failed: {e}")

async def add_blocked_username(user_id: int, username: str):
    username = username.lstrip('@').lower().strip()
    if not username:
        return False
    in_memory_blocked_usernames.setdefault(user_id, set()).add(username)
    await _save_blocklist(user_id)
    return True

async def add_blocked_user_id(user_id: int, blocked_user_id: int):
    try:
        blocked_user_id = int(blocked_user_id)
    except (TypeError, ValueError):
        return False
    if blocked_user_id <= 0:
        return False
    in_memory_blocked_user_ids.setdefault(user_id, set()).add(blocked_user_id)
    await _save_blocklist(user_id)
    return True

async def remove_blocked_username(user_id: int, username: str):
    username = username.lstrip('@').lower().strip()
    in_memory_blocked_usernames.get(user_id, set()).discard(username)
    await _save_blocklist(user_id)

async def remove_blocked_user_id(user_id: int, blocked_user_id: int):
    try:
        blocked_user_id = int(blocked_user_id)
    except (TypeError, ValueError):
        return
    in_memory_blocked_user_ids.get(user_id, set()).discard(blocked_user_id)
    await _save_blocklist(user_id)

def is_user_blocked(owner_user_id: int, target_user_id=None, username: Optional[str] = None) -> bool:
    """Check a DM recipient against both their immutable Telegram ID and username."""
    try:
        if target_user_id is not None:
            normalized_id = int(target_user_id)
            if normalized_id in in_memory_blocked_user_ids.get(owner_user_id, set()):
                return True
            # Compatibility with IDs saved as usernames by older bot versions.
            if str(normalized_id) in in_memory_blocked_usernames.get(owner_user_id, set()):
                return True
    except (TypeError, ValueError):
        pass
    if username:
        return username.lstrip('@').lower() in in_memory_blocked_usernames.get(owner_user_id, set())
    return False

def is_username_blocked(user_id: int, username: Optional[str]) -> bool:
    """Backward-compatible username-only block check."""
    return is_user_blocked(user_id, username=username)

# ---------- MULTI-USER APPROVAL FUNCTIONS ----------
async def approve_user(user_id: int, approved_by: int) -> bool:
    in_memory_approved.add(user_id)
    _approval_fail_cache.pop(user_id, None)
    await save_local_store()

    if DB_AVAILABLE and col_approved is not None:
        try:
            existing = await col_approved.find_one({'user_id': user_id})
            if existing:
                await col_approved.update_one(
                    {'user_id': user_id},
                    {'$set': {
                        'approved_by': approved_by,
                        'approved_at': datetime.datetime.utcnow(),
                        'is_approved': True
                    }}
                )
            else:
                await col_approved.insert_one({
                    'user_id': user_id,
                    'approved_by': approved_by,
                    'approved_at': datetime.datetime.utcnow(),
                    'is_approved': True
                })
            logger.info(f"✅ User {user_id} approved by {approved_by}")
            return True
        except Exception as e:
            logger.error(f"DB approve failed: {e}")
            return True
    return True

async def unapprove_user(user_id: int) -> bool:
    if user_id in in_memory_approved:
        in_memory_approved.remove(user_id)
    await save_local_store()

    if DB_AVAILABLE and col_approved is not None:
        try:
            result = await col_approved.delete_one({'user_id': user_id})
            if result.deleted_count > 0:
                logger.info(f"❌ User {user_id} unapproved")
                return True
        except Exception as e:
            logger.error(f"DB unapprove failed: {e}")
    return True

async def is_user_approved(user_id: int) -> bool:
    if user_id in OWNER_IDS:
        return True

    if user_id in in_memory_approved:
        return True

    # Negative cache — a stranger's every message must NOT become a MongoDB
    # query. Re-check the DB at most once a minute per unknown user.
    last = _approval_fail_cache.get(user_id)
    if last and time.time() - last < 60:
        return False

    if DB_AVAILABLE and col_approved is not None:
        try:
            doc = await col_approved.find_one({'user_id': user_id, 'is_approved': True})
            if doc:
                in_memory_approved.add(user_id)
                return True
        except Exception as e:
            logger.error(f"DB check failed: {e}")

    _approval_fail_cache[user_id] = time.time()
    return False

async def get_approved_users() -> List[dict]:
    users = []
    for uid in in_memory_approved:
        users.append({
            'user_id': uid,
            'approved_by': 'system',
            'approved_at': None
        })
    
    if DB_AVAILABLE and col_approved is not None:
        try:
            cursor = col_approved.find({'is_approved': True})
            async for doc in cursor:
                if doc['user_id'] not in [u['user_id'] for u in users]:
                    users.append({
                        'user_id': doc['user_id'],
                        'approved_by': doc.get('approved_by'),
                        'approved_at': doc.get('approved_at')
                    })
        except Exception as e:
            logger.error(f"Get approved users failed: {e}")
    
    return users

# ---------- MULTI-USER SESSION FUNCTIONS ----------
async def get_user_accounts(user_id: int) -> dict:
    """Get only this user's accounts"""
    if user_id in in_memory_accounts:
        return in_memory_accounts[user_id]
    
    if DB_AVAILABLE and col_user_accounts is not None:
        try:
            doc = await col_user_accounts.find_one({'user_id': user_id})
            if doc:
                accounts = doc.get('accounts', {})
                in_memory_accounts[user_id] = accounts
                return accounts
        except Exception as e:
            logger.error(f"Get user accounts failed: {e}")
    
    return {}

async def get_all_user_accounts() -> dict:
    """Get all accounts from all users (Owner only)"""
    all_accounts = {}
    
    for user_id, accounts in in_memory_accounts.items():
        for phone, session_str in accounts.items():
            all_accounts[phone] = {
                'session': session_str,
                'user_id': user_id
            }
    
    if DB_AVAILABLE and col_user_accounts is not None:
        try:
            cursor = col_user_accounts.find({})
            async for doc in cursor:
                user_id = doc['user_id']
                accounts = doc.get('accounts', {})
                for phone, session_str in accounts.items():
                    if phone not in all_accounts:
                        all_accounts[phone] = {
                            'session': session_str,
                            'user_id': user_id
                        }
        except Exception as e:
            logger.error(f"Get all accounts failed: {e}")
    
    return all_accounts

async def get_all_users_with_accounts() -> List[dict]:
    """Get all users who have accounts (Owner only)"""
    users_with_accounts = []
    
    # Get from in_memory
    for user_id, accounts in in_memory_accounts.items():
        if accounts:
            users_with_accounts.append({
                'user_id': user_id,
                'account_count': len(accounts)
            })
    
    # Get from DB
    if DB_AVAILABLE and col_user_accounts is not None:
        try:
            cursor = col_user_accounts.find({})
            async for doc in cursor:
                user_id = doc['user_id']
                accounts = doc.get('accounts', {})
                if accounts:
                    # Check if already in list
                    existing = next((u for u in users_with_accounts if u['user_id'] == user_id), None)
                    if existing:
                        existing['account_count'] = len(accounts)
                    else:
                        users_with_accounts.append({
                            'user_id': user_id,
                            'account_count': len(accounts)
                        })
        except Exception as e:
            logger.error(f"Get users with accounts failed: {e}")
    
    return users_with_accounts

async def save_user_account(user_id: int, phone: str, session_str: str):
    if user_id not in in_memory_accounts:
        in_memory_accounts[user_id] = {}
    in_memory_accounts[user_id][phone] = session_str
    await save_local_store()

    if DB_AVAILABLE and col_user_accounts is not None:
        try:
            await col_user_accounts.update_one(
                {'user_id': user_id},
                {'$set': {
                    f'accounts.{phone}': session_str,
                    'updated_at': datetime.datetime.utcnow()
                }},
                upsert=True
            )
        except Exception as e:
            logger.error(f"Save user account failed: {e}")

async def remove_user_account(user_id: int, phone: str):
    if user_id in in_memory_accounts and phone in in_memory_accounts[user_id]:
        del in_memory_accounts[user_id][phone]
    await save_local_store()

    if phone in active_clients:
        try:
            client = active_clients[phone]
            await client.disconnect()
        except:
            pass
        del active_clients[phone]

    if DB_AVAILABLE and col_user_accounts is not None:
        try:
            await col_user_accounts.update_one(
                {'user_id': user_id},
                {'$unset': {f'accounts.{phone}': ""}}
            )
        except Exception as e:
            logger.error(f"Remove user account failed: {e}")

# ---------- SAVED CHANNELS ----------
def channel_key(target: str) -> str:
    """Stable dict/callback-safe key for a channel target."""
    return re.sub(r'[^A-Za-z0-9_-]', '_', str(target).strip())[:48] or "ch"

async def get_user_channels(user_id: int) -> dict:
    return in_memory_channels.get(user_id, {})

async def save_user_channel(user_id: int, target: str, title: str = None, resolved_id: int = None) -> str:
    key = channel_key(target)
    in_memory_channels.setdefault(user_id, {})[key] = {
        'target': target.strip(),
        'title': title or target.strip(),
        'resolved_id': resolved_id,
        'added_at': datetime.datetime.utcnow().isoformat()
    }
    await save_local_store()

    if DB_AVAILABLE and col_channels is not None:
        try:
            await col_channels.update_one(
                {'user_id': user_id},
                {'$set': {f'channels.{key}': in_memory_channels[user_id][key]}},
                upsert=True
            )
        except Exception as e:
            logger.error(f"Save channel failed: {e}")
    return key

async def remove_user_channel(user_id: int, key: str):
    in_memory_channels.get(user_id, {}).pop(key, None)
    in_memory_autovc.get(user_id, {}).pop(key, None)
    await save_local_store()

    if DB_AVAILABLE:
        try:
            if col_channels is not None:
                await col_channels.update_one({'user_id': user_id}, {'$unset': {f'channels.{key}': ""}})
            if col_autovc is not None:
                await col_autovc.update_one({'user_id': user_id}, {'$unset': {f'configs.{key}': ""}})
        except Exception as e:
            logger.error(f"Remove channel failed: {e}")

# ---------- AUTO VC CONFIGS ----------
async def get_user_autovc(user_id: int) -> dict:
    return in_memory_autovc.get(user_id, {})

async def save_autovc_config(user_id: int, key: str, config: dict):
    in_memory_autovc.setdefault(user_id, {})[key] = config
    await save_local_store()

    if DB_AVAILABLE and col_autovc is not None:
        try:
            await col_autovc.update_one(
                {'user_id': user_id},
                {'$set': {f'configs.{key}': config}},
                upsert=True
            )
        except Exception as e:
            logger.error(f"Save autovc failed: {e}")

async def remove_autovc_config(user_id: int, key: str):
    in_memory_autovc.get(user_id, {}).pop(key, None)
    await save_local_store()

    if DB_AVAILABLE and col_autovc is not None:
        try:
            await col_autovc.update_one({'user_id': user_id}, {'$unset': {f'configs.{key}': ""}})
        except Exception as e:
            logger.error(f"Remove autovc failed: {e}")

# ---------- MULTI-USER 2FA FUNCTIONS ----------
async def save_2fa_password(user_id: int, phone: str, password: str):
    in_memory_2fa[(user_id, phone)] = password
    await save_local_store()

    if DB_AVAILABLE and col_2fa is not None:
        try:
            await col_2fa.update_one(
                {'user_id': user_id, 'phone': phone},
                {'$set': {
                    'user_id': user_id,
                    'phone': phone,
                    'password': password,
                    'updated_at': datetime.datetime.utcnow()
                }},
                upsert=True
            )
            return True
        except Exception as e:
            logger.error(f"Save 2FA failed: {e}")
    return True

async def get_2fa_password(user_id: int, phone: str):
    if (user_id, phone) in in_memory_2fa:
        return in_memory_2fa[(user_id, phone)]
    
    if DB_AVAILABLE and col_2fa is not None:
        try:
            doc = await col_2fa.find_one({'user_id': user_id, 'phone': phone})
            if doc:
                password = doc.get('password')
                in_memory_2fa[(user_id, phone)] = password
                return password
        except Exception as e:
            logger.error(f"Get 2FA failed: {e}")
    
    return None

# ---------- MULTI-USER OTP FUNCTIONS ----------
async def save_latest_otp(user_id: int, phone: str, otp: str):
    in_memory_otp[(user_id, phone)] = otp
    await save_local_store()

    if DB_AVAILABLE and col_user_otp is not None:
        try:
            await col_user_otp.update_one(
                {'user_id': user_id, 'phone': phone},
                {'$set': {
                    'user_id': user_id,
                    'phone': phone,
                    'otp': otp,
                    'fetched_at': datetime.datetime.utcnow()
                }},
                upsert=True
            )
        except Exception as e:
            logger.error(f"Save OTP failed: {e}")

async def get_latest_otp_from_db(user_id: int, phone: str) -> Optional[str]:
    if (user_id, phone) in in_memory_otp:
        return in_memory_otp[(user_id, phone)]
    
    if DB_AVAILABLE and col_user_otp is not None:
        try:
            doc = await col_user_otp.find_one({'user_id': user_id, 'phone': phone})
            if doc:
                otp = doc.get('otp')
                in_memory_otp[(user_id, phone)] = otp
                return otp
        except Exception as e:
            logger.error(f"Get OTP failed: {e}")
    
    return None

async def get_latest_otp_from_client(client, phone: str, user_id: int) -> Optional[str]:
    try:
        dialogs = await client.get_dialogs(limit=30)
        
        otp_patterns = [
            r'\b(\d{4,8})\b',
            r'OTP[:\s]*(\d{4,8})',
            r'code[:\s]*(\d{4,8})',
            r'verification[:\s]*(\d{4,8})',
            r'(\d{4,8})\s+is your',
            r'your\s+(\d{4,8})',
            r'(\d{4,8})\s+is your OTP',
            r'login code[:\s]*(\d{4,8})'
        ]
        
        for dialog in dialogs:
            try:
                messages = await client.get_messages(dialog.entity, limit=10)
                for msg in messages:
                    if msg.text and msg.text.strip():
                        for pattern in otp_patterns:
                            match = re.search(pattern, msg.text, re.IGNORECASE)
                            if match:
                                otp = match.group(1) if match.lastindex else match.group(0)
                                if otp.isdigit() and 4 <= len(otp) <= 8:
                                    await save_latest_otp(user_id, phone, otp)
                                    return otp
            except:
                continue
        return None
    except Exception as e:
        print(f"Error getting OTP: {e}")
        return None

async def get_account_display_name(client, phone: str) -> str:
    try:
        me = await client.get_me()
        name = me.first_name or ""
        if me.last_name:
            name += f" {me.last_name}"
        if name.strip():
            return f"{name.strip()}"
        elif me.username:
            return f"@{me.username}"
        else:
            return phone[-10:]
    except:
        return phone[-10:]

async def get_account_sessions(client, phone: str) -> List[dict]:
    try:
        result = await client(GetAuthorizationsRequest())
        session_list = []
        
        for session in result.authorizations:
            device_info = {
                'hash': session.hash,
                'device_model': session.device_model or "Unknown Device",
                'platform': session.platform or "Unknown OS",
                'system_version': session.system_version or "Unknown",
                'api_id': session.api_id,
                'app_name': session.app_name or "Telegram",
                'app_version': session.app_version or "Unknown",
                'date_created': session.date_created,
                'date_active': session.date_active,
                'ip': session.ip or "Unknown",
                'country': session.country or "Unknown",
                'region': session.region or "Unknown",
                'is_current': getattr(session, 'current', False)
            }
            session_list.append(device_info)
        
        return session_list
    except Exception as e:
        print(f"Error getting sessions for {phone}: {e}")
        return []

async def terminate_session(client, session_hash: int) -> bool:
    try:
        await client(ResetAuthorizationRequest(hash=session_hash))
        return True
    except Exception as e:
        print(f"Error terminating session: {e}")
        return False

async def terminate_all_except_current(client, phone: str) -> int:
    try:
        result = await client(GetAuthorizationsRequest())
        terminated = 0
        
        for session in result.authorizations:
            if not getattr(session, 'current', False):
                try:
                    await client(ResetAuthorizationRequest(hash=session.hash))
                    terminated += 1
                    await asyncio.sleep(0.5)
                except Exception as e:
                    print(f"Error terminating session: {e}")
                    continue
        
        return terminated
    except Exception as e:
        print(f"Error terminating all sessions: {e}")
        return 0

async def get_all_sessions():
    all_accounts = await get_all_user_accounts()
    sessions = {}
    for phone, data in all_accounts.items():
        sessions[phone] = data['session']
    return sessions

async def add_session(user_id: int, phone: str, session_str: str):
    await save_user_account(user_id, phone, session_str)

async def remove_session(user_id: int, phone: str):
    await remove_user_account(user_id, phone)

async def log_activity(phone, action, target, status):
    if not DB_AVAILABLE or col_history is None:
        return
    try:
        await col_history.insert_one({
            'phone': phone,
            'action': action,
            'target': target,
            'status': status,
            'timestamp': datetime.datetime.utcnow()
        })
    except:
        pass

# ---------- INSTANT LOGGING SYSTEM ----------
async def send_instant_log(log_type: str, data: dict):
    if not LOG_ENABLED or not LOG_CHANNEL_ID:
        return
    
    timestamp = datetime.datetime.now().strftime("%H:%M:%S")
    
    if log_type == "DM_SENT":
        message = f"✅ [{timestamp}] {data.get('account_name', '?')} → @{data.get('username', '?')} | {data.get('message_preview', '')[:60]}"
    elif log_type == "DM_FAILED":
        message = f"❌ [{timestamp}] {data.get('account_name', '?')} → @{data.get('username', '?')} | {data.get('error', '?')[:50]}"
    elif log_type == "VC_JOIN_ATTEMPT":
        message = f"🎤 [{timestamp}] {data.get('phone', '?')} joining {data.get('target', '?')[:25]}"
    elif log_type == "VC_JOIN_SUCCESS":
        message = f"✅ [{timestamp}] {data.get('phone', '?')} | {data.get('dm_sent', 0)}/{data.get('dm_failed', 0)} DMs | {data.get('total_participants', 0)} members"
    elif log_type == "BATCH_START":
        message = f"🚀 [{timestamp}] {data.get('phone', '?')} starting {data.get('total_users', 0)} DMs | {data.get('message_type', 'Text')[:15]}"
    elif log_type == "BATCH_END":
        rate = data.get('success_rate', 0)
        emoji = "✅" if rate > 80 else "⚠️" if rate > 50 else "❌"
        message = f"{emoji} [{timestamp}] {data.get('phone', '?')} done: {data.get('success', 0)} success, {data.get('failed', 0)} failed ({rate}%)"
    elif log_type == "CHANNEL_JOIN":
        status_emoji = "✅" if data.get('status') == "Success" else "⚠️" if data.get('status') == "Already member" else "❌"
        message = f"{status_emoji} [{timestamp}] {data.get('phone', '?')} joined {data.get('channel', '?')[:20]} | {data.get('status', '?')}"
    elif log_type == "ACCOUNT_ADDED":
        message = f"🔐 [{timestamp}] Added {data.get('phone', '?')} ({data.get('name', '?')}) by {data.get('added_by', '?')}"
    elif log_type == "ACCOUNT_REMOVED":
        message = f"🗑️ [{timestamp}] Removed {data.get('phone', '?')} by {data.get('removed_by', '?')}"
    elif log_type == "DM_BLOCKED":
        message = f"🚫 [{timestamp}] {data.get('account_name', '?')} blocked by @{data.get('username', '?')}"
    elif log_type == "FLOOD_WAIT":
        message = f"⏱️ [{timestamp}] {data.get('account_name', '?')} flood wait {data.get('seconds', 0)}s"
    elif log_type == "AUTO_VC_TRIGGER":
        message = f"🤖 [{timestamp}] AUTO-VC live on {str(data.get('target', '?'))[:25]} | firing {data.get('accounts', 0)} accounts"
    elif log_type == "AUTO_VC_DONE":
        message = f"🤖 [{timestamp}] AUTO-VC done {str(data.get('target', '?'))[:25]} | {data.get('success', 0)}/{data.get('total', 0)} joined"
    else:
        message = f"ℹ️ [{timestamp}] {log_type}: {str(data)[:150]}"
    
    try:
        await bot.send_message(LOG_CHANNEL_ID, message)
    except Exception as e:
        logger.error(f"Failed to send log: {e}")

async def log_dm_sent_instant(phone: str, account_name: str, user_id: int, username: str, name: str, message_preview: str):
    await send_instant_log("DM_SENT", {
        "account_name": account_name[:12],
        "username": username if username else str(user_id)[-4:],
        "message_preview": message_preview
    })

async def log_dm_failed_instant(phone: str, account_name: str, user_id: int, username: str, name: str, error: str, message_preview: str):
    await send_instant_log("DM_FAILED", {
        "account_name": account_name[:12],
        "username": username if username else str(user_id)[-4:],
        "error": error
    })

async def log_vc_attempt(phone: str, target: str, dm_payload: str):
    await send_instant_log("VC_JOIN_ATTEMPT", {
        "phone": phone,
        "target": target
    })

async def log_vc_success_instant(phone: str, target: str, total_participants: int, dm_sent: int, dm_failed: int):
    await send_instant_log("VC_JOIN_SUCCESS", {
        "phone": phone,
        "target": target,
        "total_participants": total_participants,
        "dm_sent": dm_sent,
        "dm_failed": dm_failed
    })

async def log_batch_start(phone: str, total_users: int, message_type: str, target: str):
    await send_instant_log("BATCH_START", {
        "phone": phone,
        "total_users": total_users,
        "message_type": message_type
    })

async def log_batch_end(phone: str, success: int, failed: int):
    await send_instant_log("BATCH_END", {
        "phone": phone,
        "success": success,
        "failed": failed,
        "success_rate": (success / (success + failed) * 100) if (success + failed) > 0 else 0
    })

async def log_channel_join_instant(phone: str, channel: str, status: str):
    await send_instant_log("CHANNEL_JOIN", {
        "phone": phone,
        "channel": channel,
        "status": status
    })

async def log_account_added_instant(phone: str, name: str, added_by: int):
    await send_instant_log("ACCOUNT_ADDED", {
        "phone": phone,
        "name": name,
        "added_by": added_by
    })

async def log_account_removed_instant(phone: str, removed_by: int):
    await send_instant_log("ACCOUNT_REMOVED", {
        "phone": phone,
        "removed_by": removed_by
    })

# ---------- KEEP ALIVE ----------
async def keep_alive(client, phone):
    while True:
        try:
            await client(UpdateStatusRequest(offline=False))
            await asyncio.sleep(2)
            await client.get_me()
        except:
            pass
        await asyncio.sleep(KEEP_ALIVE_INTERVAL)

async def start_saved_clients_for_user(user_id: int):
    """Start only this user's accounts. Never deletes on transient errors."""
    accounts = await get_user_accounts(user_id)
    loaded_count = 0

    logger.info(f"Loading sessions for user {user_id}...")
    for phone, session_str in list(accounts.items()):
        if phone in active_clients:
            loaded_count += 1
            continue
        ok = await _connect_account(user_id, phone, session_str)
        if ok:
            loaded_count += 1

    logger.info(f"✅ Connected {loaded_count} active accounts for user {user_id}")
    return loaded_count

async def _connect_account(user_id: int, phone: str, session_str: str) -> bool:
    """Connect one saved session.

    Only an explicitly revoked/banned auth key removes the account — a network
    blip at restart must never wipe a working login.
    """
    try:
        client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
        await client.connect()
        if await client.is_user_authorized():
            active_clients[phone] = client
            asyncio.create_task(keep_alive(client, phone))
            logger.info(f"✅ Connected: {phone} (user {user_id})")
            return True

        logger.warning(f"⚠️ {phone} not authorized — session revoked, removing.")
        try:
            await client.disconnect()
        except:
            pass
        await remove_user_account(user_id, phone)
        return False
    except (AuthKeyDuplicatedError, PhoneNumberBannedError) as e:
        logger.warning(f"⚠️ {phone} permanently invalid ({type(e).__name__}), removing.")
        await remove_user_account(user_id, phone)
        return False
    except Exception as e:
        logger.error(f"❌ Could not connect {phone} right now: {e} — KEEPING saved session.")
        return False

async def start_all_saved_clients():
    """Start all accounts from all users."""
    all_accounts = await get_all_user_accounts()
    logger.info(f"Loading {len(all_accounts)} sessions from all users...")

    loaded_count = 0
    for phone, data in list(all_accounts.items()):
        if phone in active_clients:
            loaded_count += 1
            continue
        user_id = data.get('user_id')
        if not user_id:
            continue
        if await _connect_account(user_id, phone, data['session']):
            loaded_count += 1

    logger.info(f"✅ Connected {loaded_count} active accounts out of {len(all_accounts)}")
    return loaded_count

async def reconnect_loop():
    """Periodically retry accounts that are saved but not currently connected."""
    while True:
        await asyncio.sleep(180)
        try:
            all_accounts = await get_all_user_accounts()
            for phone, data in list(all_accounts.items()):
                if phone in active_clients:
                    continue
                user_id = data.get('user_id')
                if user_id:
                    await _connect_account(user_id, phone, data['session'])
        except Exception as e:
            logger.error(f"Reconnect loop error: {e}")

async def subscription_expiry_checker():
    """Check every 12 hours — send reminder 3 days before expiry, deactivate expired."""
    await asyncio.sleep(60)
    logger.info("🔔 Subscription expiry checker started")
    while True:
        try:
            now = datetime.datetime.utcnow()
            for uid, sub in list(in_memory_subscriptions.items()):
                if not sub.get('active'):
                    continue
                try:
                    end = datetime.datetime.fromisoformat(sub['end_date'])
                except Exception:
                    continue
                days_left = (end - now).days

                if days_left < 0:
                    sub['active'] = False
                    in_memory_subscriptions[uid] = sub
                    await save_local_store()
                    try:
                        await bot.send_message(
                            uid,
                            "⚠️ **SUBSCRIPTION EXPIRED!**\n\n"
                            "Your subscription has expired.\n"
                            "Contact admin to renew and continue using the bot."
                        )
                    except Exception:
                        pass
                    try:
                        await bot.send_message(
                            OWNER_IDS[0],
                            f"🔴 **CLIENT SUBSCRIPTION EXPIRED**\n\n"
                            f"👤 Client: `{uid}`\n"
                            f"📦 Package: {sub.get('accounts_limit', 0)} accounts\n"
                            f"Action needed: renew or remove."
                        )
                    except Exception:
                        pass

                elif days_left <= 3:
                    reminder_key = f"reminded_{uid}_{end.date().isoformat()}"
                    if in_memory_settings.get(reminder_key):
                        continue
                    await save_setting(reminder_key, True)
                    try:
                        await bot.send_message(
                            uid,
                            f"🔔 **SUBSCRIPTION EXPIRY REMINDER**\n\n"
                            f"Your subscription expires in **{days_left} day(s)**!\n"
                            f"📅 Expiry Date: {end.strftime('%d %B %Y')}\n\n"
                            f"Contact admin to renew before it expires."
                        )
                    except Exception:
                        pass
                    try:
                        await bot.send_message(
                            OWNER_IDS[0],
                            f"⏰ **EXPIRY REMINDER**\n\n"
                            f"👤 Client: `{uid}`\n"
                            f"📅 Expires in {days_left} day(s): {end.strftime('%d %B %Y')}\n"
                            f"Consider renewing their subscription."
                        )
                    except Exception:
                        pass
        except Exception as e:
            logger.error(f"Expiry checker error: {e}")
        await asyncio.sleep(43200)  # check every 12 hours

# ---------- UTILITIES ----------
def get_uptime():
    diff = datetime.datetime.now() - START_TIME
    minutes = int(diff.total_seconds() / 60)
    if minutes < 60:
        return f"{minutes}m"
    elif minutes < 1440:
        return f"{minutes // 60}h {minutes % 60}m"
    else:
        return f"{minutes // 1440}d"

async def get_today_joins():
    if not DB_AVAILABLE or col_history is None:
        return 0
    try:
        today = datetime.datetime.now().date()
        count = 0
        async for doc in col_history.find({
            'action': 'JOIN',
            'timestamp': {'$gte': datetime.datetime.combine(today, datetime.time.min)}
        }):
            count += 1
        return count
    except:
        return 0

# ---------- MAIN MENU ----------
async def show_menu(event, user_id, user_name, edit_msg=None):
    accounts = await get_user_accounts(user_id)
    accounts_count = len(accounts)

    active_for_user = 0
    for phone in accounts.keys():
        if phone in active_clients:
            active_for_user += 1

    today_joins_count = await get_today_joins()
    uptime = get_uptime()

    saved_channels = await get_user_channels(user_id)
    autovc_cfgs = await get_user_autovc(user_id)
    autovc_on = sum(1 for c in autovc_cfgs.values() if c.get('enabled'))

    admin_hint = ("👑 ADMIN MODE: this is your user panel — the ADMIN PANEL\n"
                  "button below opens the separate admin console. 👇\n\n") if user_id in OWNER_IDS else ""

    menu = (
        f"✨ WELCOME {user_name} ✨\n\n"
        f"🤖 VOICE MANAGER BOT\n"
        f"├ 👥 Your Accounts: {accounts_count}\n"
        f"├ 🟢 Active: {active_for_user}\n"
        f"├ 📢 Saved Channels: {len(saved_channels)}\n"
        f"├ 🤖 Auto-VC Active: {autovc_on}\n"
        f"├ 📊 Today Joins: {today_joins_count}\n"
        f"├ ⏱️ Uptime: {uptime}\n"
        f"├ ⏲️ DM Delay: 15s (fixed)\n"
        f"├ 💾 Storage: {'MongoDB + Local' if DB_AVAILABLE else 'Local File'}\n"
        f"└ 🟢 Status: Online 24/7\n\n"
        f"{admin_hint}"
        f"🎯 Select an option:\n"
    )

    # The USER panel is IDENTICAL for everyone, owner included — every
    # client feature (accounts, channels, Auto-VC, blocked users, ...)
    # works for the admin too. The only difference: admins get one extra
    # button that opens the SEPARATE admin panel, so admin tools and user
    # tools never get mixed together.
    buttons = [
        [_btn("➕ Add Account", b"add"), _btn("📱 My Accounts", b"my_accounts")],
        [_btn("📢 My Channels", b"channels"), _btn("🤖 Auto VC", b"autovc")],
        [_btn("🔊 Join Channel", b"join_channel"), _btn("🎤 VC Select", b"vc_select")],
        [_btn("🚪 Leave All VCs", b"leave_vc_all"), _btn("🚫 Blocked Users", b"blocked_usernames")],
    ]
    if user_id in OWNER_IDS:
        buttons.append([_btn("👑 ADMIN PANEL", b"admin_panel")])

    if edit_msg:
        try:
            await edit_msg.edit(menu, buttons=buttons)
        except Exception as e:
            print(f"Edit failed: {e}")
            await event.respond(menu, buttons=buttons)
    else:
        await event.respond(menu, buttons=buttons)

# ---------- ADMIN PANEL (OWNER ONLY) ----------
# Everything admin-only lives here. The owner's own accounts/channels/etc.
# stay in the normal user menu — the two never get mixed.
async def _render_admin_panel(event, user_id):
    users_with_accounts = await get_all_users_with_accounts()
    approved = await get_approved_users()
    total_accounts = sum(len(a) for a in in_memory_accounts.values())
    active_subs = sum(1 for s in in_memory_subscriptions.values() if is_subscription_active(s))

    text = (
        "👑 **ADMIN PANEL**\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"👥 Users with accounts: {len(users_with_accounts)}\n"
        f"✅ Approved users: {len(approved)}\n"
        f"🎫 Active subscriptions: {active_subs}\n"
        f"📱 Total accounts: {total_accounts}\n"
        f"🟢 Connected now: {len(active_clients)}\n\n"
        "All admin tools are here. Your own accounts,\n"
        "channels & blocked list live in the USER menu."
    )
    buttons = [
        [_btn("👥 Manage Users", b"manage_users"), _btn("🎫 Add Client", b"add_client")],
        [_btn("📋 Client Subs", b"manage_clients"), _btn("👑 Approve", b"approve")],
        [_btn("📋 Approved List", b"list"), _btn("📊 Stats", b"stats")],
        [_btn("🚫 Blocked Users", b"blocked_usernames"), _btn("⚙️ Log Settings", b"logsettings")],
        [_btn("◀️ USER MENU", b"back")],
    ]
    try:
        await event.edit(text, buttons=buttons)
    except MessageNotModifiedError:
        pass
    except Exception:
        await event.respond(text, buttons=buttons)

def get_cancel():
    return [[_btn("❌ BACK", b"back")]]

def get_qty_buttons():
    return [
        [_btn("🔟 10", b"qty_10"), _btn("🖐️ 50", b"qty_50")],
        [_btn("💯 100", b"qty_100"), _btn("♾️ ALL", b"qty_all")],
        [_btn("🔢 CUSTOM", b"qty_custom")],
        [_btn("❌ BACK", b"back")]
    ]

async def _render_vc_target_picker(event, user_id, state):
    """After choosing accounts, pick a saved channel or type a target manually."""
    channels = await get_user_channels(user_id)
    buttons = []
    for key, ch in channels.items():
        buttons.append([_btn(f"📢 {ch.get('title', ch['target'])[:28]}", f"vcch_{key}")])
    buttons.append([_btn("✍️ TYPE LINK / ID MANUALLY", b"vc_manual_target")])
    buttons.append([_btn("➕ ADD NEW CHANNEL", b"ch_add")])
    buttons.append([_btn("◀️ BACK", b"back")])

    if channels:
        text = (f"🎤 **SELECT TARGET**\n\n"
                f"👥 Accounts selected: {len(state['selected'])}\n\n"
                f"Tap one of your saved channels, or type a link/ID manually.")
    else:
        text = (f"🎤 **SELECT TARGET**\n\n"
                f"👥 Accounts selected: {len(state['selected'])}\n\n"
                f"You have no saved channels yet. Add one, or type a link/ID manually.")
    try:
        await event.edit(text, buttons=buttons)
    except MessageNotModifiedError:
        pass

async def _render_channel_view(event, user_id, key):
    """Detail screen for one saved channel."""
    channels = await get_user_channels(user_id)
    if key not in channels:
        return await event.answer("❌ Channel not found!", alert=True)
    ch = channels[key]
    cfg = (await get_user_autovc(user_id)).get(key)

    text = f"📢 **{ch.get('title', ch['target'])}**\n\n🎯 Target: `{ch['target']}`\n\n"
    if cfg:
        payload = cfg.get('dm_payload')
        if payload is None:
            p_desc = "No DM (join only)"
        elif isinstance(payload, str) and payload.startswith("__SAVED_FORWARD__:"):
            p_desc = f"Forward last {payload.split(':')[1]} saved messages"
        else:
            p_desc = f"Text: {str(payload)[:60]}"
        text += (f"🤖 **AUTO-VC:** {'🟢 ON' if cfg.get('enabled') else '🔴 OFF'}\n"
                 f"👥 Accounts: {len(cfg.get('phones', []))}\n"
                 f"📨 Message: {p_desc}\n"
                 f"🔁 Runs: {cfg.get('run_count', 0)}\n")
    else:
        text += "🤖 **AUTO-VC:** Not configured\n"

    buttons = [[_btn("🤖 SETUP AUTO-VC", f"av_setup_{key}")]]
    if cfg:
        buttons.append([_btn("🔴 TURN OFF" if cfg.get('enabled') else "🟢 TURN ON", f"av_toggle_{key}")])
    buttons.append([_btn("🗑️ DELETE CHANNEL", f"ch_del_{key}")])
    buttons.append([_btn("◀️ BACK", b"channels")])
    try:
        await event.edit(text, buttons=buttons)
    except MessageNotModifiedError:
        pass

async def _render_autovc_accounts(event, state):
    """Account multi-select screen for Auto-VC setup."""
    account_list = state['account_list']
    selected = state['selected']
    buttons = []
    for i, phone in enumerate(account_list, 1):
        check = "✅ " if phone in selected else "⬜ "
        client = active_clients.get(phone)
        try:
            display = await get_account_display_name(client, phone) if client else phone[-10:]
        except Exception:
            display = phone[-10:]
        buttons.append([_btn(f"{check}{i}. {display[:22]}", f"av_acc_{i}")])

    all_label = "❎ UNSELECT ALL" if len(selected) == len(account_list) else "☑️ SELECT ALL"
    buttons.append([_btn(all_label, b"av_acc_all")])
    buttons.append([_btn("➡️ NEXT", b"av_acc_done")])
    buttons.append([_btn("◀️ BACK", b"autovc")])

    text = (f"🤖 **AUTO-VC — SELECT ACCOUNTS**\n\n"
            f"📢 Channel: `{state.get('title') or state['target']}`\n"
            f"✅ Selected: {len(selected)}/{len(account_list)}\n\n"
            f"These accounts will auto-join whenever a VC goes live here.")
    try:
        await event.edit(text, buttons=buttons)
    except MessageNotModifiedError:
        pass

# ---------- SAVED MESSAGE FORWARD SYSTEM ----------
async def get_last_n_saved_messages(client, n: int):
    try:
        if n <= 0:
            return []
        messages = await client.get_messages('me', limit=n)
        if not messages:
            return []
        return [msg.id for msg in reversed(messages)]
    except Exception as e:
        print(f"Error fetching saved messages: {e}")
        return []

async def forward_saved_messages_to_participants(client, msg_ids, participants, delay, phone, owner_user_id: int):
    count = 0
    failed_count = 0

    try:
        me = await client.get_me()
        account_name = me.first_name or me.username or phone
    except:
        account_name = phone

    await log_batch_start(phone, len(participants), "Saved Messages Forward", f"{len(msg_ids)} messages")

    for user_id in participants:
        try:
            user_entity = await client.get_entity(user_id)
            username = user_entity.username if hasattr(user_entity, 'username') else None
            name = user_entity.first_name if hasattr(user_entity, 'first_name') else None
        except:
            username = None
            name = None

        if owner_user_id and is_user_blocked(owner_user_id, user_id, username):
            logger.info(f"🚫 DM skipped for blocked user {user_id} (@{username or 'no_username'}), owner={owner_user_id}")
            continue

        try:
            await client.forward_messages(user_id, messages=msg_ids, from_peer='me')
            count += 1

            await log_dm_sent_instant(
                phone=phone,
                account_name=account_name,
                user_id=user_id,
                username=username,
                name=name,
                message_preview=f"Forwarded {len(msg_ids)} messages"
            )

            await asyncio.sleep(delay)

        except FloodWaitError as e:
            error_msg = f"Flood wait {e.seconds}s"
            await log_dm_failed_instant(
                phone=phone,
                account_name=account_name,
                user_id=user_id,
                username=username,
                name=name,
                error=error_msg,
                message_preview=f"Forward {len(msg_ids)} messages"
            )
            print(f"Flood wait {e.seconds}s")
            break

        except Exception as e:
            error_msg = str(e)[:100]
            await log_dm_failed_instant(
                phone=phone,
                account_name=account_name,
                user_id=user_id,
                username=username,
                name=name,
                error=error_msg,
                message_preview=f"Forward {len(msg_ids)} messages"
            )
            print(f"Forward error: {e}")
            # NOTE: the old auto-/start ping to @spambot on EVERY failed
            # message is gone — it fired the spam-bot once per failure.
            failed_count += 1
            continue

    await log_batch_end(phone, count, failed_count)
    return count, failed_count

async def send_custom_message_to_participants(client, message_text, participants, delay, phone, owner_user_id: int):
    count = 0
    failed_count = 0

    try:
        me = await client.get_me()
        account_name = me.first_name or me.username or phone
    except:
        account_name = phone

    await log_batch_start(phone, len(participants), "Custom Text Message", message_text[:50])

    for user_id in participants:
        try:
            user_entity = await client.get_entity(user_id)
            username = user_entity.username if hasattr(user_entity, 'username') else None
            name = user_entity.first_name if hasattr(user_entity, 'first_name') else None
        except:
            username = None
            name = None

        if owner_user_id and is_user_blocked(owner_user_id, user_id, username):
            logger.info(f"🚫 DM skipped for blocked user {user_id} (@{username or 'no_username'}), owner={owner_user_id}")
            continue

        try:
            await client.send_message(user_id, message_text)
            count += 1

            await log_dm_sent_instant(
                phone=phone,
                account_name=account_name,
                user_id=user_id,
                username=username,
                name=name,
                message_preview=message_text[:150]
            )

            await asyncio.sleep(delay)

        except FloodWaitError as e:
            error_msg = f"Flood wait {e.seconds}s"
            await log_dm_failed_instant(
                phone=phone,
                account_name=account_name,
                user_id=user_id,
                username=username,
                name=name,
                error=error_msg,
                message_preview=message_text[:100]
            )
            print(f"Flood wait {e.seconds}s")
            break

        except Exception as e:
            error_msg = str(e)[:100]
            await log_dm_failed_instant(
                phone=phone,
                account_name=account_name,
                user_id=user_id,
                username=username,
                name=name,
                error=error_msg,
                message_preview=message_text[:100]
            )
            print(f"Send error: {e}")
            # NOTE: the old auto-/start ping to @spambot on EVERY failed
            # message is gone — it fired the spam-bot once per failure.
            failed_count += 1
            continue

    await log_batch_end(phone, count, failed_count)
    return count, failed_count

async def dm_vc_participants(client, call_obj, phone, dm_payload, delay, owner_user_id: int):
    try:
        call_input = InputGroupCall(id=call_obj.id, access_hash=call_obj.access_hash)
        result = await client(GetGroupCallRequest(call=call_input, limit=100))
        me = await client.get_me()
        participants = []

        for p in result.participants:
            user_id = p.peer.user_id if hasattr(p.peer, 'user_id') else None
            if user_id and user_id != me.id:
                participants.append(user_id)

        participants = list(dict.fromkeys(participants))

        if not participants:
            await log_vc_success_instant(phone, "Voice Chat", 0, 0, 0)
            return 0, 0

        if dm_payload is None:
            return 0, 0

        elif isinstance(dm_payload, str) and dm_payload.startswith("__SAVED_FORWARD__:"):
            cnt = int(dm_payload.split(":")[1])
            msg_ids = await get_last_n_saved_messages(client, cnt)
            if not msg_ids:
                await log_vc_attempt(phone, "Saved Messages", f"No messages found (requested: {cnt})")
                return 0, 0
            success, failed = await forward_saved_messages_to_participants(client, msg_ids, participants, delay, phone, owner_user_id)
            return success, failed

        elif isinstance(dm_payload, str):
            success, failed = await send_custom_message_to_participants(client, dm_payload, participants, delay, phone, owner_user_id)
            return success, failed
        else:
            return 0, 0

    except Exception as e:
        error_msg = str(e)[:200]
        await log_vc_attempt(phone, "DM Participants", f"Error: {error_msg}")
        print(f"[{phone}] Failed to DM participants: {e}")
        return 0, 0

# ---------- VC & CHANNEL FEATURES ----------
def parse_link(link):
    link = link.strip().replace(" ", "")
    for prefix in ["https://", "http://", "www.", "t.me/", "telegram.me/"]:
        link = link.replace(prefix, "")
    if "?" in link:
        link = link.split("?")[0]
    is_private = False
    identifier = link
    if "joinchat/" in link:
        is_private = True
        identifier = link.split("joinchat/")[1].replace("/", "")
    elif link.startswith("+"):
        is_private = True
        identifier = link[1:].replace("/", "")
    else:
        is_private = False
        identifier = link.replace("@", "").replace("/", "")
    return is_private, identifier

async def resolve_entity_from_id_or_username(identifier, client):
    try:
        if str(identifier).startswith('-100') or (str(identifier).isdigit() and int(identifier) < 0):
            entity_id = int(identifier)
            try:
                return await client.get_entity(entity_id)
            except:
                pass
        if identifier.startswith('@'):
            identifier = identifier[1:]
        try:
            return await client.get_entity(identifier)
        except:
            pass
        return None
    except Exception:
        return None

async def leave_vc(client, call_obj, phone):
    try:
        await client(LeaveGroupCallRequest(call_obj))
    except Exception:
        pass

async def _worker_vc_join(client, phone, identifier, is_private, dm_payload, delay, owner_user_id: int):
    try:
        await log_vc_attempt(phone, identifier, dm_payload)
        
        entity = None
        if is_private:
            try:
                updates = await client(ImportChatInviteRequest(identifier))
                if updates and updates.chats:
                    entity = updates.chats[0]
            except UserAlreadyParticipantError:
                try:
                    invite_info = await client(CheckChatInviteRequest(identifier))
                    if invite_info:
                        if hasattr(invite_info, 'chat'):
                            entity = invite_info.chat
                        elif hasattr(invite_info, 'title'):
                            target_title = invite_info.title
                            async for dialog in client.iter_dialogs(limit=None):
                                if dialog.title == target_title:
                                    entity = dialog.entity
                                    break
                except:
                    pass
        else:
            try:
                await client(JoinChannelRequest(identifier))
            except:
                pass
            entity = await client.get_entity(identifier)

        if not entity:
            await log_vc_attempt(phone, identifier, "Could not resolve entity")
            return 0

        full_chat = await client(GetFullChannelRequest(entity))
        if not full_chat or not full_chat.full_chat.call:
            await log_vc_attempt(phone, identifier, "No active voice chat found")
            return 0

        call_obj = full_chat.full_chat.call

        try:
            my_ssrc = random.randint(10000, 99999999)
            params = DataJSON(data=json.dumps({"min_version": 2, "ssrc": my_ssrc, "muted": True}))
            await client(JoinGroupCallRequest(call=call_obj, join_as=await client.get_input_entity('me'), params=params, muted=True))
        except Exception as e:
            if "SSRC" in str(e):
                my_ssrc = random.randint(10000, 99999999)
                params = DataJSON(data=json.dumps({"min_version": 2, "ssrc": my_ssrc, "muted": True}))
                await client(JoinGroupCallRequest(call=call_obj, join_as=await client.get_input_entity('me'), params=params, muted=True))
            else:
                await log_vc_attempt(phone, identifier, f"Join VC failed: {str(e)[:100]}")
                return 0

        success_count, fail_count = 0, 0
        if dm_payload is not None:
            success_count, fail_count = await dm_vc_participants(
                client, call_obj, phone, dm_payload, delay, owner_user_id
            )
        
        total_participants = success_count + fail_count
        await log_vc_success_instant(phone, identifier, total_participants, success_count, fail_count)

        await leave_vc(client, call_obj, phone)
        return 1
        
    except Exception as e:
        error_msg = str(e)[:200]
        await log_vc_attempt(phone, identifier, f"ERROR: {error_msg}")
        print(f"Worker error {phone}: {e}")
        return 0

async def _worker_vc_join_by_entity(client, phone, target, dm_payload, delay, owner_user_id: int):
    try:
        await log_vc_attempt(phone, target, dm_payload)
        
        entity = await resolve_entity_from_id_or_username(target, client)
        if not entity:
            await log_vc_attempt(phone, target, "Could not resolve entity")
            return 0

        try:
            await client(JoinChannelRequest(entity))
        except:
            pass

        full_chat = await client(GetFullChannelRequest(entity))
        if not full_chat or not full_chat.full_chat.call:
            await log_vc_attempt(phone, target, "No active voice chat found")
            return 0

        call_obj = full_chat.full_chat.call

        try:
            my_ssrc = random.randint(10000, 99999999)
            params = DataJSON(data=json.dumps({"min_version": 2, "ssrc": my_ssrc, "muted": True}))
            await client(JoinGroupCallRequest(call=call_obj, join_as=await client.get_input_entity('me'), params=params, muted=True))
        except Exception as e:
            if "SSRC" in str(e):
                my_ssrc = random.randint(10000, 99999999)
                params = DataJSON(data=json.dumps({"min_version": 2, "ssrc": my_ssrc, "muted": True}))
                await client(JoinGroupCallRequest(call=call_obj, join_as=await client.get_input_entity('me'), params=params, muted=True))
            else:
                await log_vc_attempt(phone, target, f"Join VC failed: {str(e)[:100]}")
                return 0

        success_count, fail_count = 0, 0
        if dm_payload is not None:
            success_count, fail_count = await dm_vc_participants(
                client, call_obj, phone, dm_payload, delay, owner_user_id
            )
        
        total_participants = success_count + fail_count
        await log_vc_success_instant(phone, target, total_participants, success_count, fail_count)

        await leave_vc(client, call_obj, phone)
        return 1
        
    except Exception as e:
        error_msg = str(e)[:200]
        await log_vc_attempt(phone, target, f"ERROR: {error_msg}")
        print(f"Worker error {phone}: {e}")
        return 0

DM_DELAY = 15

async def process_voice_join_selected(event, target, selected_accounts, dm_payload, owner_user_id: int):
    is_private = False
    identifier = target.strip()
    if 't.me/' in target or 'telegram.me/' in target or target.startswith('+') or 'joinchat/' in target:
        is_private, identifier = parse_link(target)
    else:
        is_private = False
        if identifier.startswith('@'):
            identifier = identifier[1:]

    msg = await event.respond(f"🎤 Joining VC with {len(selected_accounts)} selected accounts...")
    tasks = []
    for phone, client in selected_accounts:
        if 't.me/' in target or target.startswith('+') or 'joinchat/' in target:
            tasks.append(_worker_vc_join(client, phone, identifier, is_private, dm_payload, DM_DELAY, owner_user_id))
        else:
            tasks.append(_worker_vc_join_by_entity(client, phone, identifier, dm_payload, DM_DELAY, owner_user_id))
        await asyncio.sleep(0.1)

    results = await asyncio.gather(*tasks)
    total = sum(results)
    await msg.edit(f"✅ VC JOIN COMPLETED. Total successful: {total}/{len(selected_accounts)}")
    await event.respond("📌 Done!", buttons=[[_btn("◀️ BACK TO MENU", b"back")]])

async def process_join_channel(event, link, qty, user_id):
    is_private, identifier = parse_link(link)
    if not identifier:
        await event.respond("❌ Invalid link!")
        return
    
    user_accounts = await get_user_accounts(user_id)
    
    msg = await event.respond(f"Joining channel: {link}\nQuantity: {qty}")
    success = 0
    for phone, session_str in user_accounts.items():
        if success >= qty:
            break
        client = active_clients.get(phone)
        if not client:
            continue
        try:
            if is_private:
                await client(ImportChatInviteRequest(identifier))
            else:
                await client(JoinChannelRequest(identifier))
            success += 1
            await log_channel_join_instant(phone, link, "Success")
            await log_activity(phone, "JOIN", link, "Success")
        except UserAlreadyParticipantError:
            success += 1
            await log_channel_join_instant(phone, link, "Already member")
            await log_activity(phone, "JOIN", link, "Already member")
        except Exception as e:
            await log_channel_join_instant(phone, link, f"Failed: {str(e)[:50]}")
            await log_activity(phone, "JOIN", link, str(e)[:30])
        await asyncio.sleep(0.5)
        await msg.edit(f"Joined: {success}/{qty}")
    await msg.edit(f"✅ Join completed. Successful: {success}/{qty}")
    await event.respond("📌 Done!", buttons=[[_btn("◀️ BACK TO MENU", b"back")]])

async def process_join_by_id(event, target, qty, user_id):
    user_accounts = await get_user_accounts(user_id)
    
    msg = await event.respond(f"Joining by ID/Username: {target}\nQuantity: {qty}")
    success = 0
    for phone, session_str in user_accounts.items():
        if success >= qty:
            break
        client = active_clients.get(phone)
        if not client:
            continue
        try:
            entity = await resolve_entity_from_id_or_username(target, client)
            if not entity:
                continue
            await client(JoinChannelRequest(entity))
            success += 1
            await log_channel_join_instant(phone, target, "Success")
            await log_activity(phone, "JOIN", target, "Success")
        except UserAlreadyParticipantError:
            success += 1
            await log_channel_join_instant(phone, target, "Already member")
            await log_activity(phone, "JOIN", target, "Already member")
        except Exception as e:
            await log_channel_join_instant(phone, target, f"Failed: {str(e)[:50]}")
            await log_activity(phone, "JOIN", target, str(e)[:30])
        await asyncio.sleep(0.5)
        await msg.edit(f"Joined: {success}/{qty}")
    await msg.edit(f"✅ Join completed. Successful: {success}/{qty}")
    await event.respond("📌 Done!", buttons=[[_btn("◀️ BACK TO MENU", b"back")]])

async def process_leave_all_vcs(event, user_id):
    user_accounts = await get_user_accounts(user_id)

    msg = await event.respond("🚪 Leaving all voice chats...")
    for phone, session_str in user_accounts.items():
        client = active_clients.get(phone)
        if not client:
            continue
        try:
            dialogs = await client.get_dialogs(limit=30)
            for dialog in dialogs:
                try:
                    full_chat = await client(GetFullChannelRequest(dialog.entity))
                    if full_chat and full_chat.full_chat.call:
                        await client(LeaveGroupCallRequest(full_chat.full_chat.call))
                        count += 1
                except:
                    pass
        except:
            pass
    await msg.edit(f"✅ Left {count} voice chats.")
    await event.respond("📌 Done!", buttons=[[_btn("◀️ BACK TO MENU", b"back")]])

# ---------- AUTO VC WATCHER ----------
# Remembers which call id each config already handled, so one live VC fires once.
autovc_handled = {}   # (user_id, key) -> call_id
autovc_running = set()  # (user_id, key) currently executing

async def _autovc_get_live_call(client, target, resolved_id=None):
    """Return the active group call for target, or None."""
    try:
        entity = None
        if resolved_id:
            for candidate in (resolved_id, int(f"-100{resolved_id}")):
                try:
                    entity = await client.get_entity(candidate)
                    break
                except Exception:
                    continue
        if not entity:
            entity = await resolve_entity_from_id_or_username(target, client)
        if not entity and ('t.me/' in target or 'joinchat/' in target or target.startswith('+')):
            is_private, identifier = parse_link(target)
            if not is_private:
                try:
                    entity = await client.get_entity(identifier)
                except Exception:
                    entity = None
        if not entity:
            return None
        full_chat = await client(GetFullChannelRequest(entity))
        if full_chat and full_chat.full_chat.call:
            return full_chat.full_chat.call
    except Exception:
        return None
    return None

async def _autovc_fire(user_id: int, key: str, config: dict, call_id):
    """Run the configured accounts against a live VC once."""
    marker = (user_id, key)
    if marker in autovc_running:
        return
    autovc_running.add(marker)
    try:
        target = config.get('target')
        phones = config.get('phones', [])
        dm_payload = config.get('dm_payload')

        selected = [(p, active_clients[p]) for p in phones if p in active_clients]
        if not selected:
            logger.warning(f"[AUTO-VC] {target}: no connected accounts of {len(phones)} configured")
            return

        logger.info(f"[AUTO-VC] LIVE detected on {target} — firing {len(selected)} accounts")
        autovc_handled[marker] = call_id
        await send_instant_log("AUTO_VC_TRIGGER", {
            'target': target, 'accounts': len(selected), 'user_id': user_id
        })

        is_link = ('t.me/' in target) or target.startswith('+') or ('joinchat/' in target)
        if is_link:
            is_private, identifier = parse_link(target)
        else:
            is_private, identifier = False, target.lstrip('@')

        tasks = []
        for phone, client in selected:
            if is_link:
                tasks.append(_worker_vc_join(client, phone, identifier, is_private, dm_payload, DM_DELAY, user_id))
            else:
                tasks.append(_worker_vc_join_by_entity(client, phone, identifier, dm_payload, DM_DELAY, user_id))
            await asyncio.sleep(0.1)

        results = await asyncio.gather(*tasks, return_exceptions=True)
        total = sum(r for r in results if isinstance(r, int))

        config['last_run'] = datetime.datetime.utcnow().isoformat()
        config['run_count'] = config.get('run_count', 0) + 1
        await save_autovc_config(user_id, key, config)

        await send_instant_log("AUTO_VC_DONE", {
            'target': target, 'success': total, 'total': len(selected)
        })

        try:
            await bot.send_message(
                user_id,
                f"🤖 **AUTO-VC TRIGGERED**\n\n"
                f"📢 Channel: `{config.get('title', target)}`\n"
                f"✅ Joined: {total}/{len(selected)} accounts\n"
                f"🔁 Total runs: {config['run_count']}"
            )
        except Exception:
            pass
    except Exception as e:
        logger.error(f"[AUTO-VC] fire error for {key}: {e}")
    finally:
        autovc_running.discard(marker)

async def autovc_watcher():
    """Poll every enabled auto-VC config; fire when a VC goes live."""
    await asyncio.sleep(20)
    logger.info("🤖 Auto-VC watcher started")
    while True:
        try:
            for user_id, configs in list(in_memory_autovc.items()):
                for key, config in list(configs.items()):
                    if not config.get('enabled'):
                        continue
                    marker = (user_id, key)
                    if marker in autovc_running:
                        continue

                    probe = None
                    for phone in config.get('phones', []):
                        if phone in active_clients:
                            probe = active_clients[phone]
                            break
                    if not probe:
                        continue

                    call = await _autovc_get_live_call(probe, config.get('target'),
                                                       config.get('resolved_id'))
                    if not call:
                        # VC ended — allow the next one to fire.
                        autovc_handled.pop(marker, None)
                        continue

                    if autovc_handled.get(marker) == call.id:
                        continue  # already handled this exact call

                    asyncio.create_task(_autovc_fire(user_id, key, config, call.id))
                    await asyncio.sleep(1)
        except Exception as e:
            logger.error(f"Auto-VC watcher error: {e}")
        await asyncio.sleep(AUTO_VC_POLL_INTERVAL)

# ---------- BOT INIT ----------
session_files = ['bot_session.session', 'bot_session.session-journal']
for session_file in session_files:
    if os.path.exists(session_file):
        try:
            os.remove(session_file)
            print(f"✅ Removed old session file: {session_file}")
        except Exception as e:
            print(f"⚠️ Could not remove {session_file}: {e}")

import tempfile
temp_session = tempfile.NamedTemporaryFile(prefix='bot_', suffix='.session', delete=False)
BOT_SESSION_NAME = temp_session.name.replace('.session', '')
temp_session.close()

bot = TelegramClient(BOT_SESSION_NAME, API_ID, API_HASH)

# ---------- PREMIUM EMOJI ----------
# Telethon only emits MessageEntityCustomEmoji from HTML's <tg-emoji> tag, but
# this file is written in markdown. This parse mode keeps the markdown syntax
# and upgrades every known unicode emoji to its premium counterpart, so all the
# existing f-strings gain premium emoji without being rewritten.
from telethon.extensions import markdown as _md
from telethon.tl.types import MessageEntityCustomEmoji, MessageEntityCode, MessageEntityPre

PREMIUM_EMOJI = {
    "✅": 5039844895779455925, "❌": 5040042498634810056,
    "⚠️": 5039665997506675838, "⛔": 5042042652019655612,
    "👑": 5039727497143387500, "⭐": 5042176294222037888,
    "🔥": 5389038097860144794, "📱": 5407025283456835913,
    "📢": 5041888071851705019, "📣": 5041888071851705019,
    "🗓": 5413879192267805083, "📅": 5413879192267805083,
    "⏰": 6285240160120477644, "⏱️": 6285240160120477644,
    "⏲️": 6285240160120477644, "⏳": 6285240160120477644,
    "🟢": 5039928501612839813, "🔴": 5042042652019655612,
    "🟡": 5339082633160703625, "🔒": 5305609152704297298,
    "🔐": 5305609152704297298, "🔑": 5305609152704297298,
    "🚀": 5389057356493511934, "🔔": 5042111805288089118,
    "🎁": 5039778134807806727, "📊": 5042290883949495533,
    "📈": 5042290883949495533, "📋": 5042290883949495533,
    "📄": 5042290883949495533, "👤": 6165860934242798778,
    "👥": 6165860934242798778, "🔄": 5041837837914211014,
    "🔁": 5041837837914211014, "🗑️": 5039614900280754969,
    "🗑": 5039614900280754969, "🛡": 5042328396193864923,
    "➕": 5039844895779455925, "✨": 5389038097860144794,
    "💖": 5040042498634810056, "🎯": 5041888071851705019,
    "💎": 6285240160120477644, "👁": 6165860934242798778,
    "👍": 5039844895779455925, "🤖": 5389057356493511934,
    "🎤": 5407025283456835913, "🔊": 5407025283456835913,
    "💾": 5042290883949495533, "📡": 5042111805288089118,
    "🚫": 5042042652019655612, "🧹": 5039614900280754969,
    "🔍": 6165860934242798778, "💡": 5339082633160703625,
    "📌": 5041888071851705019, "🎉": 5039778134807806727,
}

# Longest first so "⚠️" (with variation selector) wins over a bare "⚠".
_EMOJI_RE = re.compile("|".join(re.escape(e) for e in
                                sorted(PREMIUM_EMOJI, key=len, reverse=True)))

class PremiumMarkdown:
    """Markdown parser that also emits premium-emoji entities."""

    # Telegram rejects a custom-emoji entity that overlaps a code/pre block,
    # and caps entities per message.
    MAX_ENTITIES = 90

    @staticmethod
    def parse(text):
        text = _to_smallcaps(text)
        text, entities = _md.parse(text)
        try:
            blocked = [(e.offset, e.offset + e.length) for e in entities
                       if isinstance(e, (MessageEntityCode, MessageEntityPre))]
            budget = PremiumMarkdown.MAX_ENTITIES - len(entities)
            if budget > 0:
                extra = []
                for m in _EMOJI_RE.finditer(text):
                    if len(extra) >= budget:
                        break
                    doc_id = PREMIUM_EMOJI.get(m.group(0))
                    if not doc_id:
                        continue
                    # Telegram entity offsets are in UTF-16 code units.
                    offset = len(text[:m.start()].encode('utf-16-le')) // 2
                    length = len(m.group(0).encode('utf-16-le')) // 2
                    if any(s < offset + length and offset < e for s, e in blocked):
                        continue
                    extra.append(MessageEntityCustomEmoji(
                        offset=offset, length=length, document_id=doc_id))
                entities.extend(extra)
                entities.sort(key=lambda e: e.offset)
        except Exception as e:
            logger.error(f"Premium emoji parse failed: {e}")
        return text, entities

    @staticmethod
    def unparse(text, entities):
        entities = [e for e in (entities or [])
                    if not isinstance(e, MessageEntityCustomEmoji)]
        return _md.unparse(text, entities)

bot.parse_mode = PremiumMarkdown()

# ---------- SMALL CAPS FONT ----------
_SC_TRANS = str.maketrans({
    'A': 'ᴀ', 'B': 'ʙ', 'C': 'ᴄ', 'D': 'ᴅ', 'E': 'ᴇ', 'F': 'ꜰ', 'G': 'ɢ',
    'H': 'ʜ', 'I': 'ɪ', 'J': 'ᴊ', 'K': 'ᴋ', 'L': 'ʟ', 'M': 'ᴍ', 'N': 'ɴ',
    'O': 'ᴏ', 'P': 'ᴘ', 'Q': 'Q', 'R': 'ʀ', 'S': 'ꜱ', 'T': 'ᴛ', 'U': 'ᴜ',
    'V': 'ᴠ', 'W': 'ᴡ', 'X': 'x', 'Y': 'ʏ', 'Z': 'ᴢ',
    'a': 'ᴀ', 'b': 'ʙ', 'c': 'ᴄ', 'd': 'ᴅ', 'e': 'ᴇ', 'f': 'ꜰ', 'g': 'ɢ',
    'h': 'ʜ', 'i': 'ɪ', 'j': 'ᴊ', 'k': 'ᴋ', 'l': 'ʟ', 'm': 'ᴍ', 'n': 'ɴ',
    'o': 'ᴏ', 'p': 'ᴘ', 'q': 'Q', 'r': 'ʀ', 's': 'ꜱ', 't': 'ᴛ', 'u': 'ᴜ',
    'v': 'ᴠ', 'w': 'ᴡ', 'x': 'x', 'y': 'ʏ', 'z': 'ᴢ',
})

def _to_smallcaps(text: str) -> str:
    """Convert all Latin letters to Unicode small caps, preserving code spans (backtick blocks)."""
    parts = re.split(r'(`{1,3}[\s\S]*?`{1,3})', text)
    return ''.join(part if part.startswith('`') else part.translate(_SC_TRANS) for part in parts)

# ---------- STYLED BUTTONS (color + premium-emoji icon) ----------
# Telegram button styles (clients from Feb 9, 2026): deep blue = primary
# action, green = positive/confirm, red = destructive. A premium custom
# emoji can also ride on the button as its icon — here the leading unicode
# emoji of every label is automatically upgraded to the premium icon (the
# same document IDs already used in the message text). Older clients simply
# ignore style/icon and show the plain button.
_BTN_NEUTRAL_KEYS = ("BACK", "MENU", "SKIP", "◀", "⬅")
_BTN_DANGER_KEYS = ("REMOVE", "DELETE", "TERMINAT", "BLOCK", "REVOK",
                    "LEAVE ALL", "🗑", "🚫", "❌", "🔴")
_BTN_SUCCESS_KEYS = ("CONFIRM", "YES", "DONE", "APPROVE", "✅", "➕", "SETUP",
                     "ENABLE", "TURN ON", "NEXT", "GET OTP", "USE THIS",
                     "START", "SELECT", "ADD")

def _auto_btn_style(label: str) -> Optional[str]:
    """Pick a button color for a label. None = neutral/transparent."""
    first = label.lstrip()[:2]
    u = label.upper()
    # Status colors: 🟢 button = live/enable, 🔴 = offline/disable, ⚪ = neutral.
    if first.startswith("🟢"):
        return "success"
    if first.startswith("🔴"):
        return "danger"
    if first.startswith("⚪") or any(k in u for k in _BTN_NEUTRAL_KEYS):
        return None
    if any(k in u for k in _BTN_DANGER_KEYS):
        return "danger"
    if any(k in u for k in _BTN_SUCCESS_KEYS):
        return "success"
    return "primary"

def _btn(label: str, data, style: Optional[str] = None,
         icon: Optional[int] = None) -> _tl_types.KeyboardButtonCallback:
    """Styled inline button: auto color + premium-emoji icon + small caps."""
    if isinstance(data, str):
        data = data.encode()
    if style is None:
        style = _auto_btn_style(label)

    text = label
    if icon is None:
        m = _EMOJI_RE.search(label)
        if m and PREMIUM_EMOJI.get(m.group(0)):
            icon = PREMIUM_EMOJI[m.group(0)]
            stripped = (label[:m.start()] + label[m.end():]).strip()
            if stripped:
                # The premium icon replaces the unicode emoji on capable
                # clients, so drop it from the text to avoid a duplicate.
                text = stripped

    btn_style = None
    if style or icon:
        btn_style = _tl_types.KeyboardButtonStyle(
            bg_primary=(style == "primary"),
            bg_danger=(style == "danger"),
            bg_success=(style == "success"),
            icon=icon,
        )
    return _tl_types.KeyboardButtonCallback(_to_smallcaps(text), data, style=btn_style)

# ---------- COMMAND HANDLERS ----------
@bot.on(events.NewMessage(pattern=re.compile(r'^/start($|\s.*)')))
async def start_cmd(event):
    try:
        user_id = event.sender_id
        logger.info(f"📱 /start command from user: {user_id}")
        
        # Wait for data to load
        while not DATA_LOADED:
            await asyncio.sleep(0.5)
        
        if not await is_user_approved(user_id):
            logger.warning(f"⛔ Unauthorized access attempt from: {user_id}")
            await event.respond(
                f"⛔ **ACCESS DENIED**\n\n"
                f"You are not authorized to use this bot.\n\n"
                f"🆔 Your Chat ID: `{event.chat_id}`\n\n"
                f"Please send this Chat ID to the admin to get access.\n"
                f"👑 Admin: @zayro_o"
            )
            return
        
        # /start = fresh beginning — drop any half-finished flow so it can't
        # eat the user's next messages.
        task_states.pop(event.chat_id, None)

        # Load only this user's accounts
        await start_saved_clients_for_user(user_id)
        
        user_info = await event.client.get_entity(user_id)
        user_name = user_info.first_name or str(user_id)
        await show_menu(event, user_id, user_name)
        
    except Exception as e:
        logger.error(f"❌ Error in start_cmd: {e}")
        await event.respond(f"⚠️ Internal error: {str(e)[:100]}")

@bot.on(events.NewMessage(pattern='/sudo approve(?:@\\w+)?\\s+(\\S+)'))
async def approve_cmd(event):
    user_id = event.sender_id
    
    if user_id not in OWNER_IDS:
        await event.respond("⛔ **Owner Only!**\nThis command can only be used by the bot owner.")
        return
    
    try:
        target = event.pattern_match.group(1)
        logger.info(f"👑 Approve command from {user_id} for: {target}")
        
        if target.startswith('@'):
            try:
                entity = await bot.get_entity(target)
                target_id = entity.id
                target_name = entity.first_name or target
            except Exception as e:
                await event.respond(f"❌ Could not find user: {target}\nError: {str(e)[:50]}")
                return
        else:
            try:
                target_id = int(target)
                target_name = str(target_id)
            except ValueError:
                await event.respond(f"❌ Invalid user ID: {target}")
                return
        
        if await approve_user(target_id, user_id):
            await event.respond(f"✅ **User Approved!**\n\n"
                              f"👤 User: `{target_name}`\n"
                              f"🆔 ID: `{target_id}`\n"
                              f"👑 Approved by: `{user_id}`\n\n"
                              f"The user can now use the bot.")
            logger.info(f"✅ User {target_id} approved by {user_id}")
        else:
            await event.respond("❌ Failed to approve user.")
            
    except Exception as e:
        logger.error(f"❌ Approve error: {e}")
        await event.respond(f"❌ Error: {str(e)[:100]}")

@bot.on(events.NewMessage(pattern='/sudo1 unapprove(?:@\\w+)?\\s+(\\S+)'))
async def unapprove_cmd(event):
    user_id = event.sender_id
    
    if user_id not in OWNER_IDS:
        await event.respond("⛔ **Owner Only!**")
        return
    
    try:
        target = event.pattern_match.group(1)
        logger.info(f"👑 Unapprove command from {user_id} for: {target}")
        
        if target.startswith('@'):
            try:
                entity = await bot.get_entity(target)
                target_id = entity.id
                target_name = entity.first_name or target
            except Exception as e:
                await event.respond(f"❌ Could not find user: {target}")
                return
        else:
            try:
                target_id = int(target)
                target_name = str(target_id)
            except ValueError:
                await event.respond(f"❌ Invalid user ID: {target}")
                return
        
        if await unapprove_user(target_id):
            await event.respond(f"❌ **User Unapproved!**\n\n"
                              f"👤 User: `{target_name}`\n"
                              f"🆔 ID: `{target_id}`\n\n"
                              f"The user can no longer use the bot.")
            logger.info(f"❌ User {target_id} unapproved by {user_id}")
        else:
            await event.respond("❌ User was not approved or already unapproved.")
            
    except Exception as e:
        logger.error(f"❌ Unapprove error: {e}")
        await event.respond(f"❌ Error: {str(e)[:100]}")

@bot.on(events.NewMessage(pattern='/list'))
async def list_cmd(event):
    user_id = event.sender_id
    
    if user_id not in OWNER_IDS:
        return await event.respond("⛔ **Owner Only!**")
    
    users = await get_approved_users()
    if not users:
        await event.respond("📋 No approved users yet.\n\nUse `/sudo approve @username` to add users.")
        return
    
    msg = "📋 **APPROVED USERS**\n━━━━━━━━━━━━━━━━━━━━━━\n"
    for i, u in enumerate(users, 1):
        approved_by = u.get('approved_by', 'Unknown')
        approved_at = u.get('approved_at')
        if approved_at:
            time_str = approved_at.strftime("%d %b %Y")
        else:
            time_str = "Unknown"
        msg += f"{i}. `{u['user_id']}`\n   👑 By: `{approved_by}` | 📅 {time_str}\n"
    
    if len(msg) > 4000:
        msg = msg[:4000] + "\n\n... (truncated)"
    
    await event.respond(msg)

@bot.on(events.NewMessage(pattern='/clean'))
async def clean_cmd(event):
    if event.sender_id not in OWNER_IDS:
        return await event.respond("⛔ Owner only!")

    await event.respond("🧹 Checking sessions... (only revoked logins are removed)")

    all_accounts = await get_all_user_accounts()
    removed = 0
    active = 0
    skipped = 0

    for phone, data in all_accounts.items():
        try:
            client = TelegramClient(StringSession(data['session']), API_ID, API_HASH)
            await client.connect()
            authorized = await client.is_user_authorized()
            await client.disconnect()
            if authorized:
                active += 1
            else:
                user_id = data.get('user_id')
                if user_id:
                    await remove_user_account(user_id, phone)
                    removed += 1
        except Exception as e:
            # Network/timeout — never delete on an unknown error.
            logger.warning(f"/clean: could not verify {phone}: {e} — kept")
            skipped += 1

    await event.respond(f"✅ Removed {removed} revoked sessions\n"
                        f"✅ {active} sessions still valid\n"
                        f"⏭️ {skipped} could not be checked (kept safely)")

@bot.on(events.NewMessage(pattern='/backup'))
async def backup_cmd(event):
    if event.sender_id not in OWNER_IDS:
        return await event.respond("⛔ Owner only!")
    await save_local_store()
    try:
        await event.respond(
            f"💾 **BACKUP**\n\n"
            f"👥 Users with accounts: {len(in_memory_accounts)}\n"
            f"📱 Total accounts: {sum(len(a) for a in in_memory_accounts.values())}\n"
            f"📢 Saved channels: {sum(len(c) for c in in_memory_channels.values())}\n"
            f"🤖 Auto-VC configs: {sum(len(c) for c in in_memory_autovc.values())}\n"
            f"💾 Storage: {'MongoDB + Local file' if DB_AVAILABLE else 'Local file only'}\n\n"
            f"Sending the backup file...")
        await event.respond(file=LOCAL_STORE_PATH)
    except Exception as e:
        await event.respond(f"⚠️ Saved to disk, but could not send file: {str(e)[:100]}")

@bot.on(events.NewMessage(pattern='/dbstatus'))
async def dbstatus_cmd(event):
    user_id = event.sender_id
    
    if user_id not in OWNER_IDS:
        return await event.respond("⛔ **Owner Only!**")
    
    status = "🟢 ONLINE" if DB_AVAILABLE else "🔴 OFFLINE (local file storage active)"
    exists = "✅" if os.path.exists(LOCAL_STORE_PATH) else "❌"
    await event.respond(f"📊 **Storage Status**\n\n"
                        f"MongoDB: {status}\n"
                        f"Local backup: {exists} `{LOCAL_STORE_PATH}`\n\n"
                        f"👥 Approved users: {len(in_memory_approved)}\n"
                        f"📱 Total accounts: {sum(len(a) for a in in_memory_accounts.values())}\n"
                        f"📢 Saved channels: {sum(len(c) for c in in_memory_channels.values())}\n"
                        f"🤖 Auto-VC configs: {sum(len(c) for c in in_memory_autovc.values())}\n"
                        f"🟢 Connected now: {len(active_clients)}\n"
                        f"📡 Logs: {'ON' if LOG_ENABLED else 'OFF'} → `{LOG_CHANNEL_ID}`\n\n"
                        f"💾 All data survives restarts.")

# ---------- ACCOUNT MANAGEMENT HELPERS (SELF-SERVICE + OWNER) ----------
async def _find_account_owner(phone: str) -> Optional[int]:
    """Find which user_id owns a given account phone/key."""
    for uid, accs in in_memory_accounts.items():
        if phone in accs:
            return uid
    try:
        all_accounts = await get_all_user_accounts()
        data = all_accounts.get(phone)
        if data:
            return data.get('user_id')
    except Exception:
        pass
    return None

async def _render_my_accounts(event, user_id):
    """Self-service account list — shown for both owner and approved users."""
    accounts = await get_user_accounts(user_id)
    buttons = []
    active_n = 0
    for phone in accounts.keys():
        client = active_clients.get(phone)
        if client:
            status = "🟢"
            active_n += 1
            try:
                display = await get_account_display_name(client, phone)
            except Exception:
                display = phone[-10:]
        else:
            status = "🔴"
            display = phone[-10:]
        lock = "🔐 " if await get_2fa_password(user_id, phone) else ""
        buttons.append([_btn(f"{status} {lock}{display[:22]}", f"view_acc_{phone}")])
    buttons.append([_btn("➕ ADD ACCOUNT", b"add")])
    buttons.append([_btn("◀️ MENU", b"back")])
    text = (
        f"📱 **MY ACCOUNTS** ({len(accounts)})\n\n"
        f"🟢 Active: {active_n}   🔴 Offline: {len(accounts) - active_n}\n"
        f"🔐 = 2FA password saved\n\n"
        f"Tap an account for full control:\n"
        f"📲 Get OTP • 🔐 Update 2FA • 🔌 Sessions • 🗑️ Remove"
    )
    try:
        await event.edit(text, buttons=buttons)
    except MessageNotModifiedError:
        pass
    except Exception:
        await event.respond(text, buttons=buttons)

async def _render_user_account_list(event, target_user):
    """Owner view: account list of a specific user."""
    accounts = await get_user_accounts(target_user)
    task_states[event.chat_id] = {
        'type': 'manage_user_accounts',
        'target_user': target_user,
        'accounts': accounts,
        'back_to': 'manage_users',
    }
    buttons = []
    for phone in accounts.keys():
        client = active_clients.get(phone)
        if client:
            status = "🟢"
            try:
                display = await get_account_display_name(client, phone)
            except Exception:
                display = phone[-10:]
        else:
            status = "🔴"
            display = phone[-10:]
        lock = "🔐 " if await get_2fa_password(target_user, phone) else ""
        buttons.append([_btn(f"{status} {lock}{display[:22]}", f"view_acc_{phone}")])
    buttons.append([_btn("◀️ BACK", b"manage_users")])
    try:
        entity = await bot.get_entity(target_user)
        name = entity.first_name or str(target_user)
    except Exception:
        name = str(target_user)
    if accounts:
        text = (f"👤 **User:** {name}\n🆔 ID: `{target_user}`\n"
                f"📊 **Accounts:** {len(accounts)}\n\n"
                f"Tap an account for full control (OTP / 2FA / sessions / remove):")
    else:
        text = (f"👤 **User:** {name}\n🆔 ID: `{target_user}`\n\n"
                f"❌ No accounts left for this user.")
    try:
        await event.edit(text, buttons=buttons)
    except MessageNotModifiedError:
        pass

async def _render_account_detail(event, state, phone):
    """One account's full control panel — OTP, 2FA, sessions, remove."""
    target_user = state['target_user']
    accounts = state['accounts']
    client = active_clients.get(phone)
    if not client and phone in accounts:
        try:
            client = TelegramClient(StringSession(accounts[phone]), API_ID, API_HASH)
            await client.connect()
            if await client.is_user_authorized():
                active_clients[phone] = client
                asyncio.create_task(keep_alive(client, phone))
            else:
                client = None
        except Exception:
            client = None

    if client:
        try:
            me = await client.get_me()
            full_name = f"{me.first_name or ''} {me.last_name or ''}".strip() or "Unknown"
            username = f"@{me.username}" if me.username else "No username"
            user_id_num = me.id
        except Exception:
            full_name = "Unknown"
            username = "Unknown"
            user_id_num = "Unknown"
    else:
        full_name = "Unknown (Not connected)"
        username = "Unknown"
        user_id_num = "Unknown"

    conn_status = "🟢 Connected" if client else "🔴 Offline"

    saved_2fa = await get_2fa_password(target_user, phone)
    has_2fa = "✅ Saved" if saved_2fa else "❌ Not saved"
    if saved_2fa:
        masked_2fa = "•" * len(saved_2fa) if len(saved_2fa) > 4 else saved_2fa
        has_2fa += f"\n   └─ Pass: `{masked_2fa}`"

    saved_otp = await get_latest_otp_from_db(target_user, phone)
    otp_status = f"🔢 OTP: `{saved_otp}`" if saved_otp else "🔢 OTP: Not fetched yet"

    info_text = "📛 **ACCOUNT DETAILS**\n\n"
    info_text += f"👤 **Owner ID:** `{target_user}`\n"
    info_text += f"📱 **Phone:** `{phone}`\n"
    info_text += f"👤 **Name:** {full_name}\n"
    info_text += f"🆔 **Username:** {username}\n"
    info_text += f"🔢 **User ID:** `{user_id_num}`\n"
    info_text += f"🔌 **Status:** {conn_status}\n"
    info_text += f"🔐 **2FA:** {has_2fa}\n"
    info_text += f"{otp_status}\n"

    buttons = [
        [_btn("📲 GET OTP", f"get_user_otp_{phone}"), _btn("🔐 UPDATE 2FA", f"update_user_2fa_{phone}")],
        [_btn("🔌 TERMINATE SESSIONS", f"terminate_user_{phone}")],
        [_btn("🗑️ REMOVE ACCOUNT", f"rm_acc_{phone}")],
        [_btn("◀️ BACK", b"accs_back")],
    ]
    try:
        await event.edit(info_text, buttons=buttons)
    except MessageNotModifiedError:
        pass

# ---------- CALLBACK HANDLER ----------
@bot.on(events.CallbackQuery)
async def callback(event):
    user_id = event.sender_id
    if user_id not in OWNER_IDS and not await is_user_approved(user_id):
        return await event.answer("Access denied!", alert=True)

    data = event.data.decode()
    print(f"Callback: {data}")

    if data == "back":
        if event.chat_id in task_states:
            del task_states[event.chat_id]

        user_info = await event.client.get_entity(user_id)
        user_name = user_info.first_name or str(user_id)

        # Edit the SAME message instead of delete+new — no more chat spam
        # and no jumping up/down while navigating.
        await show_menu(event, user_id, user_name, edit_msg=event)
        return

    # ----- ADMIN PANEL (OWNER ONLY — opens the separate admin console) -----
    if data == "admin_panel":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        # Opening the panel = leaving whatever text-flow was pending,
        # so an old state can never eat the admin's next message.
        task_states.pop(event.chat_id, None)
        await _render_admin_panel(event, user_id)
        return

    if data == "list":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        users = await get_approved_users()
        if not users:
            return await event.answer("No users!", alert=True)
        msg = "📋 APPROVED USERS\n━━━━━━━━━━━━━━━━\n"
        for i, u in enumerate(users[:10], 1):
            msg += f"{i}. `{u['user_id']}`\n"
        if len(users) > 10:
            msg += f"\n+ {len(users) - 10} more"
        await event.edit(msg, buttons=[[_btn("◀️ ADMIN PANEL", b"admin_panel")]])
        return

    if data == "stats":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        users = await get_approved_users()
        today_joins_count = await get_today_joins()
        uptime = get_uptime()
        msg = f"📊 STATISTICS\n━━━━━━━━━━━━━━━━\n◎ Approved: {len(users)}\n◎ Accounts: {len(active_clients)}\n◎ Today Joins: {today_joins_count}\n◎ Uptime: {uptime}\n◎ Status: 24/7 ONLINE"
        await event.edit(msg, buttons=[[_btn("◀️ ADMIN PANEL", b"admin_panel")]])
        return

    if data == "approve":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        await event.edit("👑 **APPROVE USER**\n━━━━━━━━━━━━━━━━\n\n**Commands:**\n`/sudo approve @username`\n`/sudo approve 123456`\n\n**Remove:**\n`/sudo1 unapprove @username`\n\n**List:**\n`/list`", buttons=[[_btn("◀️ ADMIN PANEL", b"admin_panel")]])
        return

    # ----- MANAGE USERS (OWNER ONLY - Shows ALL users) -----
    if data == "manage_users":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        
        # Get all users who have accounts
        users_with_accounts = await get_all_users_with_accounts()
        
        if not users_with_accounts:
            await event.edit("❌ No users have accounts yet!", buttons=[[_btn("◀️ ADMIN PANEL", b"admin_panel")]])
            return
        
        task_states[event.chat_id] = {'type': 'manage_users', 'step': 'select_user', 'users': users_with_accounts}
        
        buttons = []
        for i, u in enumerate(users_with_accounts, 1):
            uid = u['user_id']
            count = u['account_count']
            # Get user name if possible
            try:
                entity = await bot.get_entity(uid)
                name = entity.first_name or str(uid)
            except:
                name = str(uid)
            buttons.append([_btn(f"👤 {name[:20]} ({count} accounts)", f"view_user_{i}")])

        buttons.append([_btn("◀️ ADMIN PANEL", b"admin_panel")])

        await event.edit("👥 **ALL USERS WITH ACCOUNTS**\n\nTap on a user to view their accounts:", buttons=buttons)
        return

    if data.startswith("view_user_"):
        idx = int(data.split("_")[-1])
        state = task_states.get(event.chat_id)
        if state and state.get('type') == 'manage_users':
            users = state['users']
            if 1 <= idx <= len(users):
                target_user = users[idx-1]['user_id']
                await _render_user_account_list(event, target_user)
        return

    # ----- MY ACCOUNTS (self-service, for owner AND approved users) -----
    if data == "my_accounts":
        accounts = await get_user_accounts(user_id)
        task_states[event.chat_id] = {
            'type': 'manage_user_accounts',
            'target_user': user_id,
            'accounts': accounts,
            'back_to': 'my_accounts',
        }
        await _render_my_accounts(event, user_id)
        return

    # Smart BACK used inside all account screens — goes back to the right list.
    if data == "accs_back":
        state = task_states.get(event.chat_id)
        target_user = state.get('target_user') if state and state.get('type') == 'manage_user_accounts' else user_id
        if target_user != user_id and user_id in OWNER_IDS:
            await _render_user_account_list(event, target_user)
        else:
            await _render_my_accounts(event, user_id)
        return

    if data.startswith("view_acc_"):
        phone = data.replace("view_acc_", "")
        state = task_states.get(event.chat_id)

        if state and state.get('type') == 'manage_user_accounts':
            target_user = state['target_user']
            back_to = state.get('back_to')
        elif state and state.get('target_user'):
            # Came back from OTP / 2FA / terminate screens — state survived, reuse it.
            target_user = state['target_user']
            back_to = state.get('back_to')
        else:
            # State fully lost (e.g. bot restarted) — rebuild so the button NEVER dies.
            if user_id in OWNER_IDS:
                target_user = await _find_account_owner(phone)
                if target_user is None:
                    return await event.answer("❌ Account not found!", alert=True)
                back_to = 'manage_users' if target_user != user_id else 'my_accounts'
            else:
                target_user = user_id
                back_to = 'my_accounts'

        if user_id not in OWNER_IDS and target_user != user_id:
            return await event.answer("⛔ Access denied!", alert=True)

        accounts = await get_user_accounts(target_user)
        if phone not in accounts:
            await event.edit("❌ Account not found! (maybe it was removed)",
                             buttons=[[_btn("◀️ BACK", b"accs_back")]])
            return

        task_states[event.chat_id] = {
            'type': 'manage_user_accounts',
            'target_user': target_user,
            'accounts': accounts,
            'back_to': back_to or ('manage_users' if (user_id in OWNER_IDS and target_user != user_id) else 'my_accounts'),
        }
        await _render_account_detail(event, task_states[event.chat_id], phone)
        return

    # ----- REMOVE ACCOUNT (with confirmation) -----
    if data.startswith("rm_acc_yes_"):
        phone = data.replace("rm_acc_yes_", "")
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'manage_user_accounts':
            return await event.answer("Session expired — open the account again.", alert=True)
        target_user = state['target_user']
        if user_id not in OWNER_IDS and target_user != user_id:
            return await event.answer("⛔ Access denied!", alert=True)

        if phone not in (await get_user_accounts(target_user)):
            await event.answer("❌ Account already removed!", alert=True)
            state['accounts'] = await get_user_accounts(target_user)
        else:
            await remove_user_account(target_user, phone)
            await log_account_removed_instant(phone, user_id)
            state['accounts'] = await get_user_accounts(target_user)
            await event.answer(f"🗑️ Account {phone} removed!", alert=True)
            if target_user != user_id:
                try:
                    await bot.send_message(
                        target_user,
                        f"ℹ️ **Account removed by admin**\n\n📱 `{phone}`\n\n"
                        f"This account is no longer linked to your bot access.")
                except Exception:
                    pass

        if target_user == user_id:
            await _render_my_accounts(event, user_id)
        else:
            await _render_user_account_list(event, target_user)
        return

    if data.startswith("rm_acc_"):
        phone = data.replace("rm_acc_", "")
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'manage_user_accounts':
            return await event.answer("Session expired — open the account again.", alert=True)
        target_user = state['target_user']
        if user_id not in OWNER_IDS and target_user != user_id:
            return await event.answer("⛔ Access denied!", alert=True)
        if phone not in (state.get('accounts') or {}):
            return await event.answer("❌ Account not found!", alert=True)
        await event.edit(
            f"⚠️ **REMOVE ACCOUNT?**\n\n"
            f"📱 Phone: `{phone}`\n"
            f"👤 Owner: `{target_user}`\n\n"
            f"This will **disconnect** the account and **permanently delete** its saved session.\n"
            f"You will have to add it again to use it.\n\n"
            f"Are you sure?",
            buttons=[
                [_btn("✅ YES, REMOVE IT", f"rm_acc_yes_{phone}")],
                [_btn("❌ CANCEL", f"view_acc_{phone}")],
            ])
        return

    if data.startswith("get_user_otp_"):
        phone = data.replace("get_user_otp_", "")
        state = task_states.get(event.chat_id)
        if state and state.get('type') == 'manage_user_accounts':
            target_user = state['target_user']
            accounts = state['accounts']

            if user_id not in OWNER_IDS and target_user != user_id:
                return await event.answer("⛔ Access denied!", alert=True)

            if phone not in accounts:
                await event.edit("❌ Account not found!", buttons=[[_btn("◀️ BACK", b"accs_back")]])
                return

            client = active_clients.get(phone)
            if not client:
                try:
                    client = TelegramClient(StringSession(accounts[phone]), API_ID, API_HASH)
                    await client.connect()
                    if await client.is_user_authorized():
                        active_clients[phone] = client
                        asyncio.create_task(keep_alive(client, phone))
                except:
                    pass

            if not client:
                await event.edit("❌ Cannot connect to account!", buttons=[[_btn("◀️ BACK", f"view_acc_{phone}")]])
                return
            
            await event.edit("🔍 **Fetching latest OTP...**\nPlease wait...", buttons=None)
            
            otp = await get_latest_otp_from_client(client, phone, target_user)
            
            if otp:
                result_text = f"✅ **OTP FOUND!**\n\n"
                result_text += f"📱 Account: `{phone}`\n"
                result_text += f"👤 User: `{target_user}`\n"
                result_text += f"🔢 **OTP Code:** `{otp}`\n"
                result_text += f"⏱️ Fetched at: {datetime.datetime.now().strftime('%H:%M:%S')}"
            else:
                result_text = f"❌ **No OTP Found!**\n\n"
                result_text += f"📱 Account: `{phone}`\n"
                result_text += f"👤 User: `{target_user}`\n"
                result_text += f"💡 Make sure:\n"
                result_text += f"• Account has received an OTP recently\n"
                result_text += f"• Check Telegram service messages"
            
            buttons = [[_btn("◀️ BACK", f"view_acc_{phone}")]]
            await event.edit(result_text, buttons=buttons)
        return

    if data.startswith("update_user_2fa_"):
        phone = data.replace("update_user_2fa_", "")
        state = task_states.get(event.chat_id)
        if state and state.get('type') == 'manage_user_accounts':
            target_user = state['target_user']

            if user_id not in OWNER_IDS and target_user != user_id:
                return await event.answer("⛔ Access denied!", alert=True)

            task_states[event.chat_id] = {
                'type': 'update_user_2fa',
                'step': 'waiting_password',
                'phone': phone,
                'target_user': target_user,
                'return_to': 'manage_user_accounts',
                'back_to': state.get('back_to'),
            }

            await event.edit(f"🔐 **Update 2FA Password**\n\n"
                           f"👤 User: `{target_user}`\n"
                           f"📱 Account: `{phone}`\n\n"
                           f"Send the **2FA password** for this account.\n\n"
                           f"Send `skip` to cancel.",
                           buttons=[[_btn("❌ CANCEL", f"view_acc_{phone}")]])
        return

    if data.startswith("terminate_user_"):
        phone = data.replace("terminate_user_", "")
        state = task_states.get(event.chat_id)
        if state and state.get('type') == 'manage_user_accounts':
            target_user = state['target_user']
            accounts = state['accounts']

            if user_id not in OWNER_IDS and target_user != user_id:
                return await event.answer("⛔ Access denied!", alert=True)

            if phone not in accounts:
                await event.edit("❌ Account not found!", buttons=[[_btn("◀️ BACK", b"accs_back")]])
                return

            client = active_clients.get(phone)
            if not client:
                try:
                    client = TelegramClient(StringSession(accounts[phone]), API_ID, API_HASH)
                    await client.connect()
                    if await client.is_user_authorized():
                        active_clients[phone] = client
                        asyncio.create_task(keep_alive(client, phone))
                except:
                    pass

            if not client:
                await event.edit("❌ Cannot connect to account!", buttons=[[_btn("◀️ BACK", f"view_acc_{phone}")]])
                return

            await event.edit("🔍 **Fetching active sessions...**\nPlease wait...", buttons=None)

            try:
                sessions = await get_account_sessions(client, phone)
            except Exception as e:
                await event.edit(f"❌ **Error fetching sessions!**\n\n{str(e)[:100]}",
                                buttons=[[_btn("◀️ BACK", f"view_acc_{phone}")]])
                return

            if not sessions:
                await event.edit("❌ **No sessions found!**",
                                buttons=[[_btn("◀️ BACK", f"view_acc_{phone}")]])
                return

            task_states[event.chat_id] = {
                'type': 'terminate_user_session',
                'step': 'select',
                'phone': phone,
                'client': client,
                'sessions': sessions,
                'target_user': target_user,
                'back_to': state.get('back_to'),
            }
            
            buttons = []
            non_current_count = 0
            
            for i, session in enumerate(sessions):
                current_mark = "🟢 CURRENT - " if session.get('is_current') else ""
                device_name = session.get('device_model', 'Unknown Device')[:25]
                platform = session.get('platform', 'Unknown OS')[:10]
                last_active = session.get('date_active')
                last_active_str = last_active.strftime("%d %b") if last_active and hasattr(last_active, 'strftime') else "Unknown"
                
                display_text = f"{current_mark}{device_name} ({platform}) - {last_active_str}"
                
                if not session.get('is_current'):
                    non_current_count += 1
                    buttons.append([_btn(f"❌ {display_text}", f"term_user_sesh_{i}")])
                else:
                    buttons.append([_btn(f"🟢 {display_text}", f"no_terminate")])
            
            if non_current_count > 0:
                buttons.append([_btn(f"🔴 TERMINATE ALL ({non_current_count})", f"term_user_all")])
            
            buttons.append([_btn("◀️ BACK", f"view_acc_{phone}")])
            
            info_text = f"🔐 **ACTIVE SESSIONS**\n\n"
            info_text += f"📱 Account: `{phone[-10:]}`\n"
            info_text += f"👤 User: `{target_user}`\n"
            info_text += f"📊 Total: {len(sessions)}\n"
            info_text += f"🟢 Current: {len(sessions) - non_current_count}\n"
            info_text += f"📱 Other: {non_current_count}\n\n"
            info_text += f"Tap to terminate."
            
            await event.edit(info_text, buttons=buttons)
        return

    # The button shown for the CURRENT session — explain instead of hanging.
    if data == "no_terminate":
        return await event.answer(
            "🟢 This is the CURRENT session (the bot itself).\n"
            "It cannot be terminated from here.",
            alert=True)

    if data.startswith("term_user_sesh_"):
        session_idx = int(data.split("_")[-1])
        state = task_states.get(event.chat_id)
        if state and state.get('type') == 'terminate_user_session':
            sessions = state['sessions']
            phone = state['phone']
            client = state['client']
            target_user = state['target_user']
            
            if 0 <= session_idx < len(sessions):
                session = sessions[session_idx]
                session_hash = session.get('hash')
                
                await event.edit("⏳ **Terminating session...**", buttons=None)
                
                success = await terminate_session(client, session_hash)
                
                if success:
                    result_text = f"✅ **SESSION TERMINATED!**\n\n"
                    result_text += f"📱 Account: `{phone[-10:]}`\n"
                    result_text += f"👤 User: `{target_user}`\n"
                    result_text += f"💻 Device: `{session.get('device_model', 'Unknown')}`"
                else:
                    result_text = f"❌ **TERMINATION FAILED!**"
                
                new_sessions = [s for i, s in enumerate(sessions) if i != session_idx]
                
                if new_sessions:
                    state['sessions'] = new_sessions
                    buttons = []
                    non_current_count = 0
                    for i, session in enumerate(new_sessions):
                        current_mark = "🟢 CURRENT - " if session.get('is_current') else ""
                        device_name = session.get('device_model', 'Unknown Device')[:25]
                        platform = session.get('platform', 'Unknown OS')[:10]
                        last_active = session.get('date_active')
                        last_active_str = last_active.strftime("%d %b") if last_active and hasattr(last_active, 'strftime') else "Unknown"
                        
                        display_text = f"{current_mark}{device_name} ({platform}) - {last_active_str}"
                        
                        if not session.get('is_current'):
                            non_current_count += 1
                            buttons.append([_btn(f"❌ {display_text}", f"term_user_sesh_{i}")])
                        else:
                            buttons.append([_btn(f"🟢 {display_text}", f"no_terminate")])
                    
                    if non_current_count > 0:
                        buttons.append([_btn(f"🔴 TERMINATE ALL ({non_current_count})", f"term_user_all")])
                    
                    buttons.append([_btn("◀️ BACK", f"view_acc_{phone}")])
                    
                    await event.edit(result_text + f"\n\n📊 Remaining: {len(new_sessions)}", buttons=buttons)
                else:
                    await event.edit(result_text + f"\n\n📊 No sessions remaining.", 
                                    buttons=[[_btn("◀️ BACK", f"view_acc_{phone}")]])
        return

    if data == "term_user_all":
        state = task_states.get(event.chat_id)
        if state and state.get('type') == 'terminate_user_session':
            phone = state['phone']
            client = state['client']
            target_user = state['target_user']
            
            await event.edit("⏳ **Terminating all sessions...**", buttons=None)
            
            terminated = await terminate_all_except_current(client, phone)
            
            if terminated > 0:
                result_text = f"✅ **TERMINATED {terminated} SESSIONS!**\n\n"
                result_text += f"📱 Account: `{phone[-10:]}`\n"
                result_text += f"👤 User: `{target_user}`"
            else:
                result_text = f"ℹ️ **NO SESSIONS TERMINATED**\n\n"
                result_text += f"📱 Account: `{phone[-10:]}`\n"
                result_text += f"👤 User: `{target_user}`"
            
            await event.edit(result_text, buttons=[[_btn("◀️ BACK", f"view_acc_{phone}")]])
        return

    if data == "blocked_usernames":
        blocked_names = in_memory_blocked_usernames.get(user_id, set())
        blocked_ids = in_memory_blocked_user_ids.get(user_id, set())
        buttons = []
        for uname in sorted(blocked_names):
            buttons.append([_btn(f"🗑️ @{uname}", f"unblock_name_{uname[:40]}")])
        for blocked_id in sorted(blocked_ids):
            buttons.append([_btn(f"🗑️ ID: {blocked_id}", f"unblock_id_{blocked_id}")])
        buttons.append([_btn("➕ ADD USERNAME OR ID", b"add_blocked")])
        buttons.append([_btn("◀️ BACK", b"back")])
        total = len(blocked_names) + len(blocked_ids)
        text = (
            f"🚫 **BLOCKED USERS**\n\n"
            f"These users will NOT receive any DM from your accounts.\n"
            f"You can block users by username or Telegram user ID.\n\n"
            f"Total blocked: {total}\n\n"
            f"Tap any entry to remove it from the blocklist."
        )
        await event.edit(text, buttons=buttons)
        return

    if data == "add_blocked":
        task_states[event.chat_id] = {'type': 'add_blocked_user', 'step': 'target', 'user_id': user_id}
        await event.edit(
            "🚫 **ADD BLOCKED USER**\n\n"
            "Send a username (with or without @) or a numeric Telegram user ID.\n\n"
            "Examples:\n`@targetuser`\n`targetuser`\n`1234567890`\n\n"
            "You can send multiple usernames and IDs separated by spaces, commas, or lines.",
            buttons=[[_btn("◀️ BACK", b"blocked_usernames")]])
        return

    if data.startswith("unblock_name_") or (data.startswith("unblock_") and not data.startswith("unblock_id_")):
        prefix = "unblock_name_" if data.startswith("unblock_name_") else "unblock_"
        uname = data[len(prefix):]
        await remove_blocked_username(user_id, uname)
        await event.answer(f"✅ @{uname} removed from blocklist!", alert=True)
        # Refresh the combined username/ID blocklist.
        blocked_names = in_memory_blocked_usernames.get(user_id, set())
        blocked_ids = in_memory_blocked_user_ids.get(user_id, set())
        buttons = [[_btn(f"🗑️ @{u}", f"unblock_name_{u[:40]}")] for u in sorted(blocked_names)]
        buttons += [[_btn(f"🗑️ ID: {uid}", f"unblock_id_{uid}")] for uid in sorted(blocked_ids)]
        buttons += [[_btn("➕ ADD USERNAME OR ID", b"add_blocked")], [_btn("◀️ BACK", b"back")]]
        await event.edit(f"🚫 **BLOCKED USERS**\n\nTotal blocked: {len(blocked_names) + len(blocked_ids)}", buttons=buttons)
        return

    if data.startswith("unblock_id_"):
        blocked_id = data[len("unblock_id_"):]
        await remove_blocked_user_id(user_id, blocked_id)
        await event.answer(f"✅ ID {blocked_id} removed from blocklist!", alert=True)
        blocked_names = in_memory_blocked_usernames.get(user_id, set())
        blocked_ids = in_memory_blocked_user_ids.get(user_id, set())
        buttons = [[_btn(f"🗑️ @{u}", f"unblock_name_{u[:40]}")] for u in sorted(blocked_names)]
        buttons += [[_btn(f"🗑️ ID: {uid}", f"unblock_id_{uid}")] for uid in sorted(blocked_ids)]
        buttons += [[_btn("➕ ADD USERNAME OR ID", b"add_blocked")], [_btn("◀️ BACK", b"back")]]
        await event.edit(f"🚫 **BLOCKED USERS**\n\nTotal blocked: {len(blocked_names) + len(blocked_ids)}", buttons=buttons)
        return

    # ----- ADD CLIENT (OWNER ONLY) -----
    if data == "add_client":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        task_states[event.chat_id] = {'type': 'add_client', 'step': 'user_id', 'owner_id': user_id}
        await event.edit(
            "🎫 **ADD CLIENT**\n\n"
            "Step 1/3: Send the **User ID** of the client.\n\n"
            "Example: `1234567890`",
            buttons=[[_btn("◀️ ADMIN PANEL", b"admin_panel")]])
        return

    if data.startswith("pkg_select_"):
        pkg_key = data.replace("pkg_select_", "")
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'add_client':
            return await event.answer("Session expired.", alert=True)
        if pkg_key == 'custom':
            state['step'] = 'custom_price'
            await event.edit(
                "🎫 **CUSTOM PACKAGE**\n\n"
                "Send the **price in ₹** for this client.\n\n"
                "Example: `999`",
                buttons=[[_btn("◀️ ADMIN PANEL", b"admin_panel")]])
        else:
            pkg = SUBSCRIPTION_PACKAGES.get(pkg_key)
            if not pkg:
                return await event.answer("Invalid package!", alert=True)
            state['package'] = pkg_key
            state['price'] = pkg['price']
            state['accounts_limit'] = pkg['accounts']
            state['step'] = 'confirm'
            client_id = state.get('client_id')
            await event.edit(
                f"🎫 **CONFIRM SUBSCRIPTION**\n\n"
                f"👤 Client ID: `{client_id}`\n"
                f"📦 Package: **{pkg['name']}**\n"
                f"💰 Price: ₹{pkg['price']}/month\n"
                f"👥 Account Limit: {pkg['accounts']}\n"
                f"📅 Duration: 30 days\n\n"
                f"Confirm create subscription?",
                buttons=[
                    [_btn("✅ CONFIRM", b"confirm_add_client")],
                    [_btn("❌ CANCEL", b"admin_panel")]
                ])
        return

    if data == "confirm_add_client":
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'add_client':
            return await event.answer("Session expired.", alert=True)
        client_id = state['client_id']
        price = state['price']
        accounts_limit = state['accounts_limit']
        package = state['package']
        owner_id = state['owner_id']

        sub = await create_subscription(client_id, package, price, accounts_limit, owner_id)
        await approve_user(client_id, owner_id)

        end_dt = datetime.datetime.fromisoformat(sub['end_date'])
        end_str = end_dt.strftime("%d %B %Y")

        pkg_name = SUBSCRIPTION_PACKAGES.get(package, {}).get('name', f"Custom {accounts_limit} accounts")

        del task_states[event.chat_id]

        # Message to owner
        await event.edit(
            f"✅ **SUBSCRIPTION CREATED!**\n\n"
            f"👤 Client: `{client_id}`\n"
            f"📦 Package: **{pkg_name}**\n"
            f"💰 Price: ₹{price}/month\n"
            f"👥 Account Limit: {accounts_limit}\n"
            f"📅 Expires: {end_str}\n\n"
            f"Client has been notified.",
            buttons=[[_btn("◀️ CLIENT SUBS", b"manage_clients")]])

        # Message to client
        try:
            await bot.send_message(
                client_id,
                f"🎉 **SUBSCRIPTION ACTIVATED!**\n\n"
                f"Welcome! Your subscription has been activated.\n\n"
                f"📦 Package: **{pkg_name}**\n"
                f"👥 Account Limit: {accounts_limit}\n"
                f"📅 Valid Till: {end_str}\n"
                f"💰 Price: ₹{price}/month\n\n"
                f"You can now use the bot. Send /start to begin.\n\n"
                f"Thank you! 🙏"
            )
        except Exception as e:
            logger.error(f"Could not notify client {client_id}: {e}")
        return

    # ----- MANAGE CLIENT SUBSCRIPTIONS (OWNER) -----
    if data == "manage_clients":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        subs = list(in_memory_subscriptions.items())
        if not subs:
            await event.edit("❌ No client subscriptions found.", buttons=[[_btn("◀️ ADMIN PANEL", b"admin_panel")]])
            return
        buttons = []
        for cid, sub in subs:
            active_mark = "🟢" if is_subscription_active(sub) else "🔴"
            try:
                entity = await bot.get_entity(cid)
                cname = entity.first_name or str(cid)
            except Exception:
                cname = str(cid)
            limit = sub.get('accounts_limit', 0)
            buttons.append([_btn(f"{active_mark} {cname[:18]} ({limit} acc)", f"client_sub_{cid}")])
        buttons.append([_btn("◀️ ADMIN PANEL", b"admin_panel")])
        await event.edit("👥 **CLIENT SUBSCRIPTIONS**\n\nTap a client to manage:", buttons=buttons)
        return

    if data.startswith("client_sub_"):
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        cid = int(data.replace("client_sub_", ""))
        sub = await get_subscription(cid)
        if not sub:
            return await event.answer("No subscription found!", alert=True)
        try:
            entity = await bot.get_entity(cid)
            cname = entity.first_name or str(cid)
        except Exception:
            cname = str(cid)
        end_dt = datetime.datetime.fromisoformat(sub['end_date'])
        end_str = end_dt.strftime("%d %B %Y")
        status = "🟢 Active" if is_subscription_active(sub) else "🔴 Expired"
        pkg_name = SUBSCRIPTION_PACKAGES.get(sub.get('package', ''), {}).get('name', f"Custom {sub.get('accounts_limit', 0)} acc")
        text = (
            f"👤 **CLIENT:** {cname}\n"
            f"🆔 ID: `{cid}`\n"
            f"📦 Package: {pkg_name}\n"
            f"💰 Price: ₹{sub.get('price', 0)}/month\n"
            f"👥 Account Limit: {sub.get('accounts_limit', 0)}\n"
            f"📅 Expires: {end_str}\n"
            f"Status: {status}"
        )
        task_states[event.chat_id] = {'type': 'manage_client_sub', 'client_id': cid, 'sub': sub}
        buttons = [
            [_btn("➕ Extend 30 Days", f"extend_sub_{cid}"), _btn("⬆️ Upgrade", f"upgrade_sub_{cid}")],
            [_btn("❌ Remove Sub (revoke access)", f"remove_sub_{cid}")],
            [_btn("🗑️ Delete Client Fully", f"delete_client_{cid}")],
            [_btn("◀️ Back", b"manage_clients")]
        ]
        await event.edit(text, buttons=buttons)
        return

    if data.startswith("extend_sub_"):
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        cid = int(data.replace("extend_sub_", ""))
        sub = await extend_subscription(cid, 1)
        if not sub:
            return await event.answer("Subscription not found!", alert=True)
        end_dt = datetime.datetime.fromisoformat(sub['end_date'])
        end_str = end_dt.strftime("%d %B %Y")
        await event.answer(f"✅ Extended! New expiry: {end_str}", alert=True)
        try:
            await bot.send_message(cid,
                f"🔔 **SUBSCRIPTION EXTENDED!**\n\n"
                f"Your subscription has been extended.\n"
                f"📅 New Expiry: {end_str}\n\nThank you! 🙏")
        except Exception:
            pass
        await event.edit(f"✅ Subscription for `{cid}` extended to {end_str}.",
                        buttons=[[_btn("◀️ BACK", b"manage_clients")]])
        return

    if data.startswith("remove_sub_"):
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        cid = int(data.replace("remove_sub_", ""))
        await remove_subscription(cid)
        await unapprove_user(cid)
        await event.answer("✅ Subscription removed & access revoked!", alert=True)
        try:
            await bot.send_message(cid,
                "⚠️ **SUBSCRIPTION CANCELLED**\n\n"
                "Your subscription has been cancelled by the admin.\n"
                "Contact admin to renew.")
        except Exception:
            pass
        await event.edit(f"✅ Subscription for `{cid}` removed. Access revoked.",
                        buttons=[[_btn("◀️ BACK", b"manage_clients")]])
        return

    if data.startswith("delete_client_"):
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        cid = int(data.replace("delete_client_", ""))
        await remove_subscription(cid)
        await unapprove_user(cid)
        accounts = await get_user_accounts(cid)
        for phone in list(accounts.keys()):
            await remove_user_account(cid, phone)
        await event.answer("✅ Client fully deleted!", alert=True)
        try:
            await bot.send_message(cid,
                "🚫 **ACCESS REMOVED**\n\n"
                "Your account and all data has been removed by the admin.")
        except Exception:
            pass
        await event.edit(
            f"✅ Client `{cid}` fully deleted.\n"
            f"• Subscription removed\n"
            f"• Access revoked\n"
            f"• {len(accounts)} account(s) deleted",
            buttons=[[_btn("◀️ BACK", b"manage_clients")]])
        return

    if data.startswith("upgrade_sub_"):
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        cid = int(data.replace("upgrade_sub_", ""))
        task_states[event.chat_id] = {'type': 'upgrade_client_sub', 'client_id': cid}
        buttons = []
        for pkg_key, pkg in SUBSCRIPTION_PACKAGES.items():
            buttons.append([_btn(f"• {pkg['name']} — ₹{pkg['price']}/mo", f"do_upgrade_{cid}_{pkg_key}")])
        buttons.append([_btn("◀️ BACK", b"manage_clients")])
        await event.edit(f"⬆️ **UPGRADE CLIENT `{cid}`**\n\nSelect new package:", buttons=buttons)
        return

    if data.startswith("do_upgrade_"):
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        parts = data.replace("do_upgrade_", "").split("_")
        cid = int(parts[0])
        pkg_key = parts[1]
        pkg = SUBSCRIPTION_PACKAGES.get(pkg_key)
        if not pkg:
            return await event.answer("Invalid package!", alert=True)
        sub = await upgrade_subscription(cid, pkg_key, pkg['price'], pkg['accounts'])
        if not sub:
            return await event.answer("Subscription not found!", alert=True)
        await event.answer(f"✅ Upgraded to {pkg['name']}!", alert=True)
        try:
            await bot.send_message(cid,
                f"🎉 **SUBSCRIPTION UPGRADED!**\n\n"
                f"📦 New Package: **{pkg['name']}**\n"
                f"👥 New Account Limit: {pkg['accounts']}\n"
                f"💰 New Price: ₹{pkg['price']}/month\n\nThank you! 🙏")
        except Exception:
            pass
        await event.edit(f"✅ Client `{cid}` upgraded to **{pkg['name']}**.",
                        buttons=[[_btn("◀️ BACK", b"manage_clients")]])
        return

    # ----- LOG SETTINGS (OWNER) -----
    if data == "logsettings":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        status = "🟢 ENABLED" if LOG_ENABLED else "🔴 DISABLED"
        text = (f"⚙️ **LOG SETTINGS**\n\n"
                f"Status: {status}\n"
                f"Channel: `{LOG_CHANNEL_ID}`\n\n"
                f"Settings are saved and survive restarts.")
        buttons = [
            [_btn("🔴 DISABLE LOGS" if LOG_ENABLED else "🟢 ENABLE LOGS", b"toggle_logs")],
            [_btn("📡 SET LOG CHANNEL", b"set_log_channel")],
            [_btn("🧪 SEND TEST LOG", b"test_log")],
            [_btn("◀️ ADMIN PANEL", b"admin_panel")]
        ]
        await event.edit(text, buttons=buttons)
        return

    if data == "toggle_logs":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        await set_log_enabled(not LOG_ENABLED)
        await event.answer(f"Logs {'enabled' if LOG_ENABLED else 'disabled'}!", alert=True)
        status = "🟢 ENABLED" if LOG_ENABLED else "🔴 DISABLED"
        await event.edit(
            f"⚙️ **LOG SETTINGS**\n\nStatus: {status}\nChannel: `{LOG_CHANNEL_ID}`\n\nSaved permanently.",
            buttons=[
                [_btn("🔴 DISABLE LOGS" if LOG_ENABLED else "🟢 ENABLE LOGS", b"toggle_logs")],
                [_btn("📡 SET LOG CHANNEL", b"set_log_channel")],
                [_btn("🧪 SEND TEST LOG", b"test_log")],
                [_btn("◀️ ADMIN PANEL", b"admin_panel")]
            ])
        return

    if data == "set_log_channel":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        task_states[event.chat_id] = {'type': 'set_log_channel', 'step': 'channel', 'user_id': user_id}
        await event.edit(
            "📡 **SET LOG CHANNEL**\n\n"
            "Send the channel ID (e.g. `-1001234567890`) or `@username`.\n\n"
            "⚠️ The bot must be an **admin** in that channel.",
            buttons=[[_btn("◀️ BACK", b"logsettings")]])
        return

    if data == "test_log":
        if user_id not in OWNER_IDS:
            return await event.answer("⛔ Owner only!", alert=True)
        try:
            await bot.send_message(LOG_CHANNEL_ID, "🧪 Test log — logging is working.")
            await event.answer("✅ Test log sent!", alert=True)
        except Exception as e:
            await event.answer(f"❌ Failed: {str(e)[:80]}", alert=True)
        return

    # ----- SAVED CHANNELS -----
    if data == "channels":
        channels = await get_user_channels(user_id)
        autovc = await get_user_autovc(user_id)
        buttons = []
        for key, ch in channels.items():
            mark = "🤖 " if autovc.get(key, {}).get('enabled') else ""
            buttons.append([_btn(f"{mark}📢 {ch.get('title', ch['target'])[:28]}", f"ch_view_{key}")])
        buttons.append([_btn("➕ ADD CHANNEL", b"ch_add")])
        buttons.append([_btn("◀️ BACK", b"back")])
        text = (f"📢 **MY CHANNELS** ({len(channels)})\n\n"
                f"Saved permanently — they stay after a restart.\n"
                f"🤖 = Auto-VC enabled\n\n"
                f"Tap a channel to manage it.")
        await event.edit(text, buttons=buttons)
        return

    if data == "ch_add":
        prev = task_states.get(event.chat_id)
        resume = prev if (prev and prev.get('type') == 'vc_select') else None
        task_states[event.chat_id] = {'type': 'add_channel', 'step': 'target',
                                      'user_id': user_id, 'resume_vc': resume}
        await event.edit(
            "➕ **ADD CHANNEL**\n\n"
            "Send the channel link, `@username`, or ID.\n\n"
            "Examples:\n`@mychannel`\n`-1001234567890`\n`https://t.me/mychannel`",
            buttons=[[_btn("◀️ BACK", b"channels")]])
        return

    if data.startswith("ch_view_"):
        await _render_channel_view(event, user_id, data.replace("ch_view_", ""))
        return

    if data.startswith("ch_del_"):
        key = data.replace("ch_del_", "")
        await remove_user_channel(user_id, key)
        await event.answer("🗑️ Channel deleted!", alert=True)
        channels = await get_user_channels(user_id)
        buttons = [[_btn(f"📢 {c.get('title', c['target'])[:28]}", f"ch_view_{k}")]
                   for k, c in channels.items()]
        buttons.append([_btn("➕ ADD CHANNEL", b"ch_add")])
        buttons.append([_btn("◀️ BACK", b"back")])
        await event.edit(f"📢 **MY CHANNELS** ({len(channels)})", buttons=buttons)
        return

    # ----- AUTO VC -----
    if data == "autovc":
        configs = await get_user_autovc(user_id)
        channels = await get_user_channels(user_id)
        if not channels:
            await event.edit(
                "🤖 **AUTO VC**\n\nYou have no saved channels yet.\nAdd one first, then set up Auto-VC on it.",
                buttons=[[_btn("➕ ADD CHANNEL", b"ch_add")], [_btn("◀️ BACK", b"back")]])
            return

        text = ("🤖 **AUTO VC SETUP**\n\n"
                "When a voice chat goes live on a configured channel, the selected accounts "
                "join automatically and send your message — no manual step.\n\n")
        buttons = []
        for key, ch in channels.items():
            cfg = configs.get(key)
            if cfg:
                mark = "🟢" if cfg.get('enabled') else "🔴"
                label = f"{mark} {ch.get('title', ch['target'])[:22]} ({len(cfg.get('phones', []))} acc)"
            else:
                mark = "⚪"
                label = f"{mark} {ch.get('title', ch['target'])[:22]} (not set)"
            buttons.append([_btn(label, f"av_setup_{key}")])
        buttons.append([_btn("➕ ADD CHANNEL", b"ch_add")])
        buttons.append([_btn("◀️ BACK", b"back")])
        await event.edit(text, buttons=buttons)
        return

    if data.startswith("av_toggle_"):
        key = data.replace("av_toggle_", "")
        configs = await get_user_autovc(user_id)
        cfg = configs.get(key)
        if not cfg:
            return await event.answer("❌ Not configured yet!", alert=True)
        cfg['enabled'] = not cfg.get('enabled')
        await save_autovc_config(user_id, key, cfg)
        autovc_handled.pop((user_id, key), None)
        await event.answer(f"Auto-VC {'ON' if cfg['enabled'] else 'OFF'}", alert=True)
        await _render_channel_view(event, user_id, key)
        return

    if data.startswith("av_setup_"):
        key = data.replace("av_setup_", "")
        channels = await get_user_channels(user_id)
        if key not in channels:
            return await event.answer("❌ Channel not found!", alert=True)

        user_accounts = await get_user_accounts(user_id)
        account_list = []
        for phone, session_str in user_accounts.items():
            if phone in active_clients:
                account_list.append(phone)
        if not account_list:
            return await event.answer("❌ No connected accounts!", alert=True)

        existing = (await get_user_autovc(user_id)).get(key, {})
        preselected = set(existing.get('phones', []))

        task_states[event.chat_id] = {
            'type': 'autovc_setup', 'step': 'select_accounts', 'user_id': user_id,
            'key': key, 'target': channels[key]['target'], 'title': channels[key].get('title'),
            'account_list': account_list, 'selected': preselected
        }
        await _render_autovc_accounts(event, task_states[event.chat_id])
        return

    if data == "av_acc_all":
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'autovc_setup':
            return await event.answer("Session expired.", alert=True)
        if len(state['selected']) == len(state['account_list']):
            state['selected'] = set()
        else:
            state['selected'] = set(state['account_list'])
        await _render_autovc_accounts(event, state)
        return

    if data == "av_acc_done":
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'autovc_setup':
            return await event.answer("Session expired.", alert=True)
        if not state['selected']:
            return await event.answer("❌ Select at least one account!", alert=True)
        state['step'] = 'message'
        await event.edit(
            f"📨 **AUTO-VC MESSAGE**\n\n"
            f"📢 Channel: `{state.get('title') or state['target']}`\n"
            f"👥 Accounts: {len(state['selected'])}\n\n"
            f"Now send what to deliver when the VC goes live:\n\n"
            f"• **Any text** → sent as a DM to participants\n"
            f"• **A number** (e.g. `5`) → forwards the last 5 saved messages\n"
            f"• `0` → join only, no DM",
            buttons=[[_btn("❌ CANCEL", b"autovc")]])
        return

    if data.startswith("av_acc_"):
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'autovc_setup':
            return await event.answer("Session expired, start again.", alert=True)
        try:
            idx = int(data.split("_")[-1])
        except ValueError:
            return await event.answer("Invalid selection.", alert=True)
        account_list = state['account_list']
        if 1 <= idx <= len(account_list):
            phone = account_list[idx - 1]
            if phone in state['selected']:
                state['selected'].remove(phone)
            else:
                state['selected'].add(phone)
        await _render_autovc_accounts(event, state)
        return

    # ----- ADD ACCOUNT -----
    if data == "add":
        await event.edit("➕ ADD ACCOUNT", buttons=[
            [_btn("📱 PHONE", b"add_phone")],
            [_btn("🔑 STRING", b"add_string")],
            [_btn("📱 MY ACCOUNTS", b"my_accounts")],
            [_btn("◀️ BACK", b"back")]
        ])
        return

    if data == "add_phone":
        if user_id not in OWNER_IDS:
            limit = await get_subscription_accounts_limit(user_id)
            current = len(await get_user_accounts(user_id))
            if limit == 0:
                return await event.answer("❌ No active subscription! Contact admin.", alert=True)
            if current >= limit:
                return await event.answer(f"❌ Account limit reached ({current}/{limit}). Upgrade subscription!", alert=True)
        task_states[event.chat_id] = {'type': 'login', 'step': 'phone', 'user_id': user_id}
        await event.edit("📱 **Send phone number with country code**\n\nExample: `+919580299551`\n\n⚠️ Must start with `+` and country code", buttons=get_cancel())
        return

    if data == "add_string":
        if user_id not in OWNER_IDS:
            limit = await get_subscription_accounts_limit(user_id)
            current = len(await get_user_accounts(user_id))
            if limit == 0:
                return await event.answer("❌ No active subscription! Contact admin.", alert=True)
            if current >= limit:
                return await event.answer(f"❌ Account limit reached ({current}/{limit}). Upgrade subscription!", alert=True)
        task_states[event.chat_id] = {'type': 'login', 'step': 'string', 'user_id': user_id}
        await event.edit("🔑 Send Telethon session string", buttons=get_cancel())
        return

    # ----- JOIN CHANNEL -----
    if data == "join_channel":
        channels = await get_user_channels(user_id)
        buttons = []
        for key, ch in channels.items():
            buttons.append([_btn(f"📢 {ch.get('title', ch['target'])[:28]}", f"jch_{key}")])
        buttons.append([_btn("🔗 BY LINK", b"join_by_link")])
        buttons.append([_btn("🆔 BY ID/USERNAME", b"join_by_id")])
        buttons.append([_btn("◀️ BACK", b"back")])
        text = ("🔊 **JOIN CHANNEL**\n\nTap a saved channel, or enter a new link/ID."
                if channels else "🔊 **JOIN CHANNEL**\n\nChoose how to enter the channel.")
        await event.edit(text, buttons=buttons)
        return

    if data.startswith("jch_"):
        key = data.replace("jch_", "")
        channels = await get_user_channels(user_id)
        if key not in channels:
            return await event.answer("❌ Channel not found!", alert=True)
        target = channels[key]['target']
        task_states[event.chat_id] = {'type': 'join_channel_id', 'step': 'qty',
                                      'target': target, 'user_id': user_id}
        total_accounts = len(await get_user_accounts(user_id))
        await event.edit(
            f"📢 **{channels[key].get('title', target)}**\n"
            f"🎯 Target: `{target}`\n"
            f"👥 Your accounts: {total_accounts}\n\n"
            f"How many accounts should join?",
            buttons=get_qty_buttons())
        return

    if data == "join_by_link":
        task_states[event.chat_id] = {'type': 'join_channel_link', 'step': 'link', 'user_id': user_id}
        await event.edit("🔗 Send channel invite link", buttons=get_cancel())
        return

    if data == "join_by_id":
        task_states[event.chat_id] = {'type': 'join_channel_id', 'step': 'target', 'user_id': user_id}
        await event.edit("🆔 Send channel ID or username\n(e.g., @channel or -1001234567890)", buttons=get_cancel())
        return

    # ----- VC SELECT -----
    if data == "vc_select":
        user_accounts = await get_user_accounts(user_id)
        if not user_accounts:
            return await event.answer("❌ No accounts!", alert=True)
        
        account_list = []
        for phone, session_str in user_accounts.items():
            client = active_clients.get(phone)
            if client:
                account_list.append((phone, client))
            else:
                try:
                    client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
                    await client.connect()
                    if await client.is_user_authorized():
                        active_clients[phone] = client
                        asyncio.create_task(keep_alive(client, phone))
                        account_list.append((phone, client))
                except:
                    pass
        
        if not account_list:
            return await event.answer("❌ No active accounts!", alert=True)
        
        acc_buttons = []
        task_states[event.chat_id] = {'type': 'vc_select', 'step': 'select', 'selected': set(), 'account_list': account_list, 'user_id': user_id}
        for idx, (phone, client) in enumerate(account_list, 1):
            try:
                me = await client.get_me()
                name = me.first_name or me.username or phone
                display = f"{idx}. {name[:20]}"
            except:
                display = f"{idx}. {phone}"
            acc_buttons.append([_btn(display, f"select_acc_{idx}")])
        acc_buttons.append([_btn("✅ DONE", b"select_done")])
        acc_buttons.append([_btn("◀️ BACK", b"back")])
        await event.edit("🎤 Select accounts (tap each to toggle):\nAfter selection, you will choose target and DM payload.", buttons=acc_buttons)
        return

    if data.startswith("select_acc_"):
        idx = int(data.split("_")[-1])
        state = task_states.get(event.chat_id)
        if state and state.get('type') == 'vc_select' and state.get('step') == 'select':
            if idx in state['selected']:
                state['selected'].remove(idx)
            else:
                state['selected'].add(idx)
            account_list = state['account_list']
            new_buttons = []
            for i, (phone, client) in enumerate(account_list, 1):
                check = "✅ " if i in state['selected'] else ""
                try:
                    me = await client.get_me()
                    name = me.first_name or me.username or phone
                    display = f"{check}{i}. {name[:18]}"
                except:
                    display = f"{check}{i}. {phone}"
                new_buttons.append([_btn(display, f"select_acc_{i}")])
            new_buttons.append([_btn("✅ DONE", b"select_done")])
            new_buttons.append([_btn("◀️ BACK", b"back")])
            await event.edit(f"Selected: {len(state['selected'])} accounts\nTap to toggle, then DONE.", buttons=new_buttons)
        return

    if data == "select_done":
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'vc_select':
            return
        if not state['selected']:
            return await event.answer("No accounts selected!", alert=True)
        state['step'] = 'target'
        await _render_vc_target_picker(event, user_id, state)
        return

    if data.startswith("vcch_"):
        key = data.replace("vcch_", "")
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'vc_select':
            return await event.answer("Session expired, start again.", alert=True)
        channels = await get_user_channels(user_id)
        if key not in channels:
            return await event.answer("❌ Channel not found!", alert=True)

        state['vc_target'] = channels[key]['target']
        state['vc_title'] = channels[key].get('title') or channels[key]['target']
        state['step'] = 'dm_payload'
        await event.edit(
            f"📨 **DM PAYLOAD**\n\n"
            f"📢 Channel: `{state['vc_title']}`\n"
            f"👥 Accounts: {len(state['selected'])}\n\n"
            f"Send what to deliver:\n\n"
            f"• **Any text** → DM to participants\n"
            f"• **A number** (e.g. `5`) → forwards last 5 saved messages\n"
            f"• `0` → join only, no DM\n\n"
            f"Delay is fixed at 15 seconds.",
            buttons=get_cancel())
        return

    if data == "vc_manual_target":
        state = task_states.get(event.chat_id)
        if not state or state.get('type') != 'vc_select':
            return await event.answer("Session expired, start again.", alert=True)
        state['step'] = 'target'
        await event.edit(
            "🎤 **Send the voice chat link, channel ID, or username.**\n\n"
            "Examples:\n`@mychannel`\n`-1001234567890`\n`https://t.me/mychannel`",
            buttons=get_cancel())
        return

    # ----- LEAVE ALL VCs -----
    if data == "leave_vc_all":
        await event.edit("⚠️ Leave ALL voice chats on ALL your accounts?\nAre you sure?", buttons=[
            [_btn("✅ YES", b"exec_leave_vc_all")],
            [_btn("❌ NO", b"back")]
        ])
        return

    if data == "exec_leave_vc_all":
        await event.edit("🚪 Leaving voice chats...")
        await process_leave_all_vcs(event, user_id)
        if event.chat_id in task_states:
            del task_states[event.chat_id]
        user_info = await event.client.get_entity(user_id)
        user_name = user_info.first_name or str(user_id)
        await show_menu(event, user_id, user_name)
        return

    if data.startswith("qty_"):
        state = task_states.get(event.chat_id)
        if not state:
            return
        qty_str = data.split("_")[1]
        if qty_str == "custom":
            state['step'] = 'custom_qty'
            await event.edit("🔢 Enter number of accounts to use:", buttons=get_cancel())
        else:
            user_id = state.get('user_id', event.sender_id)
            user_accounts = await get_user_accounts(user_id)
            total_accounts = len(user_accounts)
            qty = total_accounts if qty_str == "all" else int(qty_str)
            if qty > total_accounts:
                qty = total_accounts
            if state['type'] == 'join_channel_link':
                link = state.get('link')
                await event.delete()
                await process_join_channel(event, link, qty, user_id)
                if event.chat_id in task_states:
                    del task_states[event.chat_id]
            elif state['type'] == 'join_channel_id':
                target = state.get('target')
                await event.delete()
                await process_join_by_id(event, target, qty, user_id)
                if event.chat_id in task_states:
                    del task_states[event.chat_id]
        return

# ---------- MESSAGE HANDLER ----------
@bot.on(events.NewMessage)
async def message_handler(event):
    # Only private chats — never react to group/channel chatter.
    if not event.is_private:
        return

    chat_id = event.chat_id
    raw = (event.raw_text or '').strip()

    # A real /command (like /start) cancels any leftover pending flow and is
    # handled by its own command handler — never feed it into an old state.
    # This kills the "❌ Invalid phone number!"-style errors users got when
    # they sent /start while an old ADD ACCOUNT flow was still waiting.
    if raw.startswith('/'):
        task_states.pop(chat_id, None)
        return

    state = task_states.get(chat_id)
    if state is None:
        return

    # Auto-expire forgotten flows so yesterday's half-done menu no longer
    # swallows today's messages — no more reply-on-every-message spam.
    if time.time() - state.get('_ts', time.time()) > STATE_TTL:
        del task_states[chat_id]
        return
    state['_ts'] = time.time()

    user_id = event.sender_id
    if user_id not in OWNER_IDS and not await is_user_approved(user_id):
        return

    text = raw

    # Handle add_client state
    if state.get('type') == 'add_client':
        if state.get('step') == 'user_id':
            raw = text.strip()
            try:
                client_id = int(raw)
            except ValueError:
                await event.respond("❌ Invalid User ID. Send a numeric ID.", buttons=[[_btn("◀️ CANCEL", b"admin_panel")]])
                return
            state['client_id'] = client_id
            state['step'] = 'select_package'
            buttons = []
            for pkg_key, pkg in SUBSCRIPTION_PACKAGES.items():
                buttons.append([_btn(f"• {pkg['name']} — ₹{pkg['price']}/mo", f"pkg_select_{pkg_key}")])
            buttons.append([_btn("🔧 CUSTOM PACKAGE", b"pkg_select_custom")])
            buttons.append([_btn("❌ CANCEL", b"admin_panel")])
            await event.respond(
                f"🎫 **ADD CLIENT**\n\n"
                f"👤 Client ID: `{client_id}`\n\n"
                f"Step 2/3: Choose a subscription package:",
                buttons=buttons)
            return

        if state.get('step') == 'custom_price':
            if not text.strip().isdigit():
                await event.respond("❌ Send a valid price number (e.g. `999`).", buttons=[[_btn("◀️ CANCEL", b"admin_panel")]])
                return
            state['price'] = int(text.strip())
            state['step'] = 'custom_accounts'
            await event.respond(
                f"🎫 **CUSTOM PACKAGE**\n\n"
                f"Price set: ₹{state['price']}/month\n\n"
                f"Now send the **account limit** number (e.g. `15`):",
                buttons=[[_btn("❌ CANCEL", b"admin_panel")]])
            return

        if state.get('step') == 'custom_accounts':
            if not text.strip().isdigit():
                await event.respond("❌ Send a valid number (e.g. `15`).", buttons=[[_btn("◀️ CANCEL", b"admin_panel")]])
                return
            state['accounts_limit'] = int(text.strip())
            state['package'] = 'custom'
            state['step'] = 'confirm'
            client_id = state.get('client_id')
            await event.respond(
                f"🎫 **CONFIRM CUSTOM SUBSCRIPTION**\n\n"
                f"👤 Client ID: `{client_id}`\n"
                f"📦 Package: Custom\n"
                f"💰 Price: ₹{state['price']}/month\n"
                f"👥 Account Limit: {state['accounts_limit']}\n"
                f"📅 Duration: 30 days\n\n"
                f"Confirm?",
                buttons=[
                    [_btn("✅ CONFIRM", b"confirm_add_client")],
                    [_btn("❌ CANCEL", b"admin_panel")]
                ])
            return

    # Handle username- and Telegram-ID-based block entries.
    is_new_block_state = state.get('type') == 'add_blocked_user' and state.get('step') == 'target'
    is_legacy_block_state = state.get('type') == 'add_blocked_username' and state.get('step') == 'username'
    if is_new_block_state or is_legacy_block_state:
        targets = [target.strip() for target in text.replace(',', ' ').split() if target.strip()]
        if not targets:
            await event.respond("❌ No valid usernames or user IDs found.", buttons=[[_btn("◀️ BACK", b"blocked_usernames")]])
            return

        added = []
        invalid = []
        for target in targets:
            if target.isdigit():
                blocked_id = int(target)
                if await add_blocked_user_id(user_id, blocked_id):
                    added.append(f"🆔 `{blocked_id}`")
                else:
                    invalid.append(target)
            else:
                username = target.lstrip('@').lower().strip()
                if username and re.fullmatch(r'[a-zA-Z][a-zA-Z0-9_]{4,31}', username):
                    await add_blocked_username(user_id, username)
                    added.append(f"👤 @{username}")
                else:
                    invalid.append(target)

        if not added:
            await event.respond(
                "❌ No valid entries found. Send a Telegram username or positive numeric user ID.",
                buttons=[[_btn("◀️ BACK", b"blocked_usernames")]])
            return

        del task_states[chat_id]
        total = (len(in_memory_blocked_usernames.get(user_id, set())) +
                 len(in_memory_blocked_user_ids.get(user_id, set())))
        result = f"✅ **{len(added)} user(s) blocked:**\n" + "\n".join(added)
        if invalid:
            result += "\n\n⚠️ Invalid entries skipped: " + ", ".join(f"`{item}`" for item in invalid[:10])
        result += f"\n\n🚫 Total blocked: {total}"
        await event.respond(
            result,
            buttons=[[_btn("🚫 VIEW BLOCKED", b"blocked_usernames")],
                     [_btn("◀️ MENU", b"back")]])
        return

    # Handle 2FA password update for user accounts (owner managing or self-service)
    if state.get('type') == 'update_user_2fa' and state.get('step') == 'waiting_password':
        phone = state.get('phone')
        target_user = state.get('target_user')
        back_to = state.get('back_to') or ('manage_users' if (user_id in OWNER_IDS and target_user != user_id) else 'my_accounts')

        # Restore the account state so the BACK button below keeps working.
        task_states[chat_id] = {
            'type': 'manage_user_accounts',
            'target_user': target_user,
            'accounts': await get_user_accounts(target_user),
            'back_to': back_to,
        }

        if text.lower() == 'skip':
            await event.respond("❌ 2FA update cancelled.", buttons=[[_btn("◀️ BACK", f"view_acc_{phone}")]])
            return

        await save_2fa_password(target_user, phone, text)
        await event.respond(f"✅ **2FA Password Saved!**\n\n👤 User: `{target_user}`\n📱 Account: `{phone}`\nPassword: `{text[:3]}***`",
                           buttons=[[_btn("◀️ BACK", f"view_acc_{phone}")]])
        return

    # ----- SET LOG CHANNEL -----
    if state.get('type') == 'set_log_channel' and state.get('step') == 'channel':
        raw = text.strip()
        try:
            if raw.startswith('@') or not (raw.lstrip('-').isdigit()):
                entity = await bot.get_entity(raw)
                new_id = entity.id
                if not str(new_id).startswith('-100'):
                    new_id = int(f"-100{new_id}")
            else:
                new_id = int(raw)
        except Exception as e:
            await event.respond(f"❌ Could not resolve `{raw}`\n\n{str(e)[:120]}",
                                buttons=[[_btn("◀️ BACK", b"logsettings")]])
            return

        try:
            await bot.send_message(new_id, "✅ This channel is now the log channel.")
        except Exception as e:
            await event.respond(
                f"❌ Cannot post to `{new_id}`.\n\n{str(e)[:120]}\n\n"
                f"Make sure the bot is an **admin** there.",
                buttons=[[_btn("◀️ BACK", b"logsettings")]])
            return

        await set_log_channel(new_id)
        del task_states[chat_id]
        await event.respond(
            f"✅ **Log channel updated!**\n\n📡 Channel: `{new_id}`\n💾 Saved — survives restarts.",
            buttons=[[_btn("◀️ BACK", b"logsettings")]])
        return

    # ----- ADD CHANNEL -----
    if state.get('type') == 'add_channel' and state.get('step') == 'target':
        target = text.strip()
        if not target:
            return await event.respond("❌ Send a valid channel link/ID/username.",
                                       buttons=[[_btn("◀️ BACK", b"channels")]])

        status = await event.respond("🔍 Resolving channel...")

        title = target
        resolved_id = None
        for phone in (await get_user_accounts(user_id)):
            client = active_clients.get(phone)
            if not client:
                continue
            try:
                entity = await resolve_entity_from_id_or_username(target, client)
                if not entity and ('t.me/' in target or target.startswith('+') or 'joinchat/' in target):
                    is_private, identifier = parse_link(target)
                    try:
                        if is_private:
                            info = await client(CheckChatInviteRequest(identifier))
                            entity = getattr(info, 'chat', None)
                        else:
                            entity = await client.get_entity(identifier)
                    except Exception:
                        entity = None
                if entity:
                    title = getattr(entity, 'title', None) or target
                    resolved_id = getattr(entity, 'id', None)
                    break
            except Exception:
                continue

        key = await save_user_channel(user_id, target, title, resolved_id)
        resume = state.get('resume_vc')
        del task_states[chat_id]

        warn = "" if resolved_id else (
            "\n\n⚠️ Could not resolve it with your accounts right now. It is still saved — "
            "but for Auto-VC to work, at least one selected account must be a member of the channel."
        )
        try:
            await status.delete()
        except Exception:
            pass

        if resume:
            # Came here mid VC-select — drop straight back into that flow.
            resume['step'] = 'target'
            task_states[chat_id] = resume
            buttons = [[_btn(f"🎤 USE THIS CHANNEL", f"vcch_{key}")],
                       [_btn("📢 ALL MY CHANNELS", b"channels")]]
            await event.respond(
                f"✅ **Channel Saved!**\n\n📢 {title}\n🎯 Target: `{target}`{warn}\n\n"
                f"👥 Accounts still selected: {len(resume.get('selected', []))}\n"
                f"Tap below to run the VC join on this channel.",
                buttons=buttons)
            return

        await event.respond(
            f"✅ **Channel Saved!**\n\n📢 {title}\n🎯 Target: `{target}`\n💾 Saved permanently.{warn}\n\n"
            f"Set up Auto-VC to make accounts join automatically when a VC goes live.",
            buttons=[[_btn("🤖 SETUP AUTO-VC", f"av_setup_{key}")],
                     [_btn("📢 MY CHANNELS", b"channels")]])
        return

    # ----- AUTO VC MESSAGE -----
    if state.get('type') == 'autovc_setup' and state.get('step') == 'message':
        dm_input = text.strip()
        if dm_input == "0":
            dm_payload = None
            p_desc = "No DM (join only)"
        elif dm_input.isdigit():
            dm_payload = f"__SAVED_FORWARD__:{int(dm_input)}"
            p_desc = f"Forward last {dm_input} saved messages"
        else:
            dm_payload = dm_input
            p_desc = f"Text: {dm_input[:60]}"

        key = state['key']
        existing = (await get_user_autovc(user_id)).get(key, {})
        saved_ch = (await get_user_channels(user_id)).get(key, {})
        config = {
            'target': state['target'],
            'title': state.get('title') or state['target'],
            'resolved_id': saved_ch.get('resolved_id'),
            'phones': sorted(state['selected']),
            'dm_payload': dm_payload,
            'enabled': True,
            'run_count': existing.get('run_count', 0),
            'created_at': existing.get('created_at') or datetime.datetime.utcnow().isoformat()
        }
        await save_autovc_config(user_id, key, config)
        autovc_handled.pop((user_id, key), None)
        del task_states[chat_id]

        await event.respond(
            f"✅ **AUTO-VC ACTIVE!**\n\n"
            f"📢 Channel: `{config['title']}`\n"
            f"👥 Accounts: {len(config['phones'])}\n"
            f"📨 Message: {p_desc}\n"
            f"🔄 Checking every {AUTO_VC_POLL_INTERVAL}s\n\n"
            f"When a voice chat goes live there, these accounts join and send the message "
            f"automatically. Saved permanently — keeps working after a restart.",
            buttons=[[_btn("📢 MY CHANNELS", b"channels")],
                     [_btn("◀️ MENU", b"back")]])
        return

    # ----- LOGIN -----
    if state['type'] == 'login':
        user_id = state.get('user_id', event.sender_id)
        
        if state['step'] == 'phone':
            phone = text.replace(" ", "")
            
            if not phone.startswith('+'):
                await event.respond("❌ **Invalid phone number!**\n\nPhone number must start with `+` and country code.\n\nExample: `+919580299551`\n\nSend again or click BACK.", buttons=get_cancel())
                return
            
            if not phone[1:].isdigit():
                await event.respond("❌ **Invalid phone number!**\n\nOnly digits allowed after `+`.\n\nExample: `+919580299551`\n\nSend again or click BACK.", buttons=get_cancel())
                return
            
            try:
                client = TelegramClient(StringSession(), API_ID, API_HASH)
                await client.connect()
                
                try:
                    send = await client.send_code_request(phone)
                    state.update({'client': client, 'phone': phone, 'hash': send.phone_code_hash, 'step': 'otp'})
                    await event.respond(f"✅ **OTP Sent Successfully!**\n\n📱 Phone: `{phone}`\n📩 Check your Telegram app or SMS.\n\nEnter the code below:", buttons=get_cancel())
                    logger.info(f"✅ OTP sent to {phone} for user {user_id}")
                    return
                    
                except PhoneNumberInvalidError:
                    await event.respond(f"❌ **Invalid Phone Number!**\n\n`{phone}` is not a valid Telegram number.\n\nPlease check and try again.", buttons=get_cancel())
                    del task_states[chat_id]
                    return
                    
                except PhoneNumberBannedError:
                    await event.respond(f"❌ **Phone Number Banned!**\n\n`{phone}` is banned on Telegram.\n\nTry another number.", buttons=get_cancel())
                    del task_states[chat_id]
                    return
                    
                except PhoneNumberFloodError:
                    await event.respond(f"❌ **Too Many Attempts!**\n\nThis number has been flooded with OTP requests.\n\nWait 1 hour before trying again.", buttons=get_cancel())
                    del task_states[chat_id]
                    return
                    
                except FloodWaitError as e:
                    wait_minutes = e.seconds // 60
                    await event.respond(f"⏳ **Flood Wait!**\n\nWait {wait_minutes} minutes before requesting OTP again.\n\nSeconds: {e.seconds}", buttons=get_cancel())
                    del task_states[chat_id]
                    return
                    
                except Exception as e:
                    error_msg = str(e)
                    if "FLOOD_WAIT" in error_msg:
                        wait_seconds = re.search(r'(\d+)', error_msg)
                        if wait_seconds:
                            wait = int(wait_seconds.group(1))
                            await event.respond(f"⏳ **Flood Wait!**\n\nWait {wait//60} minutes before trying again.", buttons=get_cancel())
                    else:
                        await event.respond(f"❌ **Error Sending OTP!**\n\n{error_msg[:200]}\n\nTry again or use a different number.", buttons=get_cancel())
                    del task_states[chat_id]
                    return
                    
            except Exception as e:
                await event.respond(f"❌ **Connection Error!**\n\n{str(e)[:200]}\n\nPlease try again.", buttons=get_cancel())
                del task_states[chat_id]
                return
                
        elif state['step'] == 'otp':
            try:
                try:
                    await state['client'].sign_in(phone=state['phone'], code=text, phone_code_hash=state['hash'])
                except PhoneCodeInvalidError:
                    await event.respond("❌ **Invalid Code!**\n\nThe OTP code you entered is wrong.\n\nSend the correct code or click BACK.", buttons=get_cancel())
                    return
                except PhoneCodeExpiredError:
                    await event.respond("❌ **Code Expired!**\n\nThe OTP code has expired.\n\nClick BACK and try again.", buttons=get_cancel())
                    del task_states[chat_id]
                    return
                except SessionPasswordNeededError:
                    state['step'] = '2fa'
                    await event.respond("🔐 **2FA Required!**\n\nThis account has 2FA enabled.\nEnter your 2FA password:", buttons=get_cancel())
                    return
                except Exception as e:
                    await event.respond(f"❌ **Login Failed!**\n\n{str(e)[:200]}\n\nTry again.", buttons=get_cancel())
                    del task_states[chat_id]
                    return
                
                session_str = state['client'].session.save()
                await add_session(user_id, state['phone'], session_str)
                active_clients[state['phone']] = state['client']
                asyncio.create_task(keep_alive(state['client'], state['phone']))
                await state['client'](UpdateStatusRequest(offline=False))
                
                me = await state['client'].get_me()
                await log_account_added_instant(state['phone'], me.first_name or "Unknown", user_id)
                
                del task_states[chat_id]
                user_info = await event.client.get_entity(user_id)
                user_name = user_info.first_name or str(user_id)
                await event.respond(f"✅ **Account Added Successfully!**\n\n📱 Phone: `{state['phone']}`\n👤 Name: {me.first_name or 'Unknown'}\n🆔 ID: `{me.id}`",
                                    buttons=[[_btn("📱 MY ACCOUNTS", b"my_accounts")]])
                await show_menu(event, user_id, user_name)
                
            except Exception as e:
                await event.respond(f"❌ **Error!**\n\n{str(e)[:200]}\n\nTry again.", buttons=get_cancel())
                del task_states[chat_id]
                
        elif state['step'] == '2fa':
            try:
                await save_2fa_password(user_id, state['phone'], text)
                await state['client'].sign_in(password=text)
                session_str = state['client'].session.save()
                await add_session(user_id, state['phone'], session_str)
                active_clients[state['phone']] = state['client']
                asyncio.create_task(keep_alive(state['client'], state['phone']))
                await state['client'](UpdateStatusRequest(offline=False))
                
                me = await state['client'].get_me()
                await log_account_added_instant(state['phone'], me.first_name or "Unknown", user_id)
                
                del task_states[chat_id]
                user_info = await event.client.get_entity(user_id)
                user_name = user_info.first_name or str(user_id)
                await event.respond(f"✅ **Account Added Successfully!**\n\n📱 Phone: `{state['phone']}`\n👤 Name: {me.first_name or 'Unknown'}\n🆔 ID: `{me.id}`\n🔐 2FA: Saved",
                                    buttons=[[_btn("📱 MY ACCOUNTS", b"my_accounts")]])
                await show_menu(event, user_id, user_name)
            except Exception as e:
                await event.respond(f"❌ **Wrong Password!**\n\n{str(e)[:200]}\n\nTry again.", buttons=get_cancel())
                
        elif state['step'] == 'string':
            try:
                client = TelegramClient(StringSession(text), API_ID, API_HASH)
                await client.connect()
                if not await client.is_user_authorized():
                    await event.respond("❌ **Invalid Session String!**\n\nThe session string is not valid or expired.\n\nPlease check and try again.", buttons=get_cancel())
                    del task_states[chat_id]
                    return
                
                me = await client.get_me()
                phone = f"+{me.phone}" if me.phone else f"id_{me.id}"
                await add_session(user_id, phone, client.session.save())
                active_clients[phone] = client
                asyncio.create_task(keep_alive(client, phone))
                await client(UpdateStatusRequest(offline=False))
                
                await log_account_added_instant(phone, me.first_name or "Unknown", user_id)
                
                del task_states[chat_id]
                user_info = await event.client.get_entity(user_id)
                user_name = user_info.first_name or str(user_id)
                await event.respond(f"✅ **Account Added Successfully!**\n\n📱 Phone: `{phone}`\n👤 Name: {me.first_name or 'Unknown'}",
                                    buttons=[[_btn("📱 MY ACCOUNTS", b"my_accounts")]])
                await show_menu(event, user_id, user_name)
            except Exception as e:
                await event.respond(f"❌ **Invalid Session String!**\n\n{str(e)[:200]}\n\nPlease check and try again.", buttons=get_cancel())
                del task_states[chat_id]

    elif state['type'] == 'join_channel_link' and state['step'] == 'link':
        if not parse_link(text)[1]:
            return await event.respond("❌ Invalid link!", buttons=get_cancel())
        state['link'] = text
        state['step'] = 'qty'
        user_id = state.get('user_id', event.sender_id)
        user_accounts = await get_user_accounts(user_id)
        total_accounts = len(user_accounts)
        await event.respond(f"✅ Link accepted. Your total accounts: {total_accounts}\nHow many accounts to join?", buttons=get_qty_buttons())

    elif state['type'] == 'join_channel_id' and state['step'] == 'target':
        state['target'] = text
        state['step'] = 'qty'
        user_id = state.get('user_id', event.sender_id)
        user_accounts = await get_user_accounts(user_id)
        total_accounts = len(user_accounts)
        await event.respond(f"✅ Target: {text}\nYour total accounts: {total_accounts}\nHow many accounts to join?", buttons=get_qty_buttons())

    elif state['type'] == 'vc_select' and state['step'] == 'target':
        target = text.strip()
        state['vc_target'] = target
        state['step'] = 'dm_payload'

        # Auto-save so it shows up as a tappable channel next time.
        saved_note = ""
        try:
            key = channel_key(target)
            if key not in (await get_user_channels(user_id)):
                title = target
                for phone, client in state.get('account_list', []):
                    try:
                        entity = await resolve_entity_from_id_or_username(target, client)
                        if entity and getattr(entity, 'title', None):
                            title = entity.title
                            await save_user_channel(user_id, target, title, getattr(entity, 'id', None))
                            saved_note = f"\n💾 Saved as channel: **{title}**"
                            break
                    except Exception:
                        continue
        except Exception:
            pass

        await event.respond(
            f"📨 **DM Payload**\n\n"
            f"🎯 Target: `{target}`{saved_note}\n\n"
            f"Send a **text message** to send to participants, OR a **number** (e.g., `5`) "
            f"to forward the last N saved messages (media included).\nSend `0` to skip DM.\n\n"
            f"Delay is fixed at 15 seconds.", buttons=get_cancel())
        return

    elif state['type'] == 'vc_select' and state['step'] == 'dm_payload':
        dm_input = text
        if dm_input == "0":
            dm_payload = None
        elif dm_input.isdigit():
            dm_payload = f"__SAVED_FORWARD__:{int(dm_input)}"
        else:
            dm_payload = dm_input
        selected_indices = state['selected']
        account_list = state['account_list']
        selected_accounts = [account_list[i-1] for i in sorted(selected_indices) if 1 <= i <= len(account_list)]
        if not selected_accounts:
            return await event.respond("❌ No accounts selected. Start over.", buttons=get_cancel())
        await event.delete()
        await process_voice_join_selected(
            event, state['vc_target'], selected_accounts, dm_payload, user_id
        )
        if chat_id in task_states:
            del task_states[chat_id]

    elif state.get('step') == 'custom_qty':
        if not text.isdigit():
            return await event.respond("⚠️ Numbers only!", buttons=get_cancel())
        qty = int(text)
        user_id = state.get('user_id', event.sender_id)
        user_accounts = await get_user_accounts(user_id)
        total_accounts = len(user_accounts)
        if qty > total_accounts:
            qty = total_accounts
        if state['type'] == 'join_channel_link':
            link = state.get('link')
            await event.delete()
            await process_join_channel(event, link, qty, user_id)
        elif state['type'] == 'join_channel_id':
            target = state.get('target')
            await event.delete()
            await process_join_by_id(event, target, qty, user_id)
        if chat_id in task_states:
            del task_states[chat_id]

# ---------- MAIN ----------
async def main():
    global DATA_LOADED
    
    print("=" * 60)
    print("🤖 VOICE MANAGER BOT (Multi-User with OTP Storage)")
    print("=" * 60)
    
    # Initialize Database
    await init_db()
    
    # Load all data from database
    await load_all_data()
    
    # Start all saved clients (for owner)
    await start_all_saved_clients()
    print(f"✅ Active User Accounts: {len(active_clients)}")
    
    print("🤖 Starting bot...")
    
    while True:
        try:
            await bot.start(bot_token=BOT_TOKEN)
            break
        except FloodWaitError as e:
            wait = e.seconds
            print(f"⏳ Bot flood wait: {wait}s. Waiting...")
            await asyncio.sleep(wait)
        except Exception as e:
            print(f"❌ Bot failed to start: {e}")
            import traceback
            traceback.print_exc()
            return
    
    print("✅ Bot started successfully!")

    bot_me = await bot.get_me()
    print(f"✅ Bot is online as: @{bot_me.username} (ID: {bot_me.id})")

    asyncio.create_task(autovc_watcher())
    asyncio.create_task(reconnect_loop())
    asyncio.create_task(subscription_expiry_checker())
    print("🤖 Auto-VC watcher + auto-reconnect + expiry checker started")

    try:
        autovc_total = sum(len(c) for c in in_memory_autovc.values())
        autovc_on = sum(1 for cfgs in in_memory_autovc.values() for c in cfgs.values() if c.get('enabled'))
        await bot.send_message(
            OWNER_IDS[0],
            f"✅ **Bot restarted — nothing lost.**\n\n"
            f"👥 Accounts restored: {len(active_clients)}\n"
            f"📢 Saved channels: {sum(len(c) for c in in_memory_channels.values())}\n"
            f"🤖 Auto-VC: {autovc_on}/{autovc_total} active\n"
            f"💾 Storage: {'MongoDB + Local' if DB_AVAILABLE else 'Local file'}\n"
            f"📡 Logs: {'ON' if LOG_ENABLED else 'OFF'}"
        )
        print("✅ Startup message sent to owner")
    except Exception as e:
        print(f"⚠️ Could not send startup message: {e}")
    
    print(f"📡 Logs will be sent to channel ID: {LOG_CHANNEL_ID}")
    print("🎯 Bot is now listening for commands...")
    print("💡 Send /start to begin")
    print("📛 Users see only their own accounts")
    print("👑 Owner can see all users and their accounts")
    print("🔢 OTP is stored per user per account")
    print("🧹 Use /clean to remove invalid sessions")
    
    await bot.run_until_disconnected()

if __name__ == '__main__':
    asyncio.run(main())