#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import pandas as pd
import json
import time
import requests
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
import logging
from flask import Flask, request, jsonify
import os
import threading
from concurrent.futures import ThreadPoolExecutor
import redis

# ============================================================================ #
# CONFIGURATION
# ============================================================================ #

CONFIG = {
    'TELEGRAM_BOT_TOKEN': os.environ.get('TELEGRAM_BOT_TOKEN', ''),
    'TELEGRAM_CHAT_ID': os.environ.get('TELEGRAM_CHAT_ID', ''),
    
    'SYMBOLS': {
        'AAVE/USDT':   {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'ADA/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'APT/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'ARB/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'ASTER/USDT':  {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'AVAX/USDT':   {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'AXS/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'BB/USDT':     {'exchange': 'okx', 'scalp': False, 'pulse': False, 'okx_market_data': False},
        'BCH/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'BNB/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'BONK/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'BTC/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'CHZ/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'COMP/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'CRV/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'CVX/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'CYS/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False, 'okx_market_data': False},
        'DASH/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'DOGE/USDT':   {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'DOT/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'DUSK/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': False, 'okx_market_data': False},
        'DYDX/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'EGLD/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'EIGEN/USDT':  {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'ENA/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'ETC/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'ETH/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'FARTCOIN/USDT': {'exchange': 'okx', 'scalp': False, 'pulse': True, 'okx_inst_id': 'FARTCOIN-USDT-SWAP'},
        'FET/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'FIL/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'GRASS/USDT':  {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'HBAR/USDT':   {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'HYPE/USDT':   {'exchange': 'okx', 'scalp': True, 'pulse': True, 'okx_inst_id': 'HYPE-USDT-SWAP'},
        'ICP/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'IMX/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'INJ/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'JASMY/USDT':  {'exchange': 'okx', 'scalp': False, 'pulse': False, 'okx_market_data': False},
        'JTO/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'LDO/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'LINEA/USDT':  {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'LINK/USDT':   {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'LQTY/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'MON/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'NEIRO/USDT':  {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'NEO/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'ONT/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'PENGU/USDT':  {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'PEPE/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'PIXEL/USDT':  {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'QNT/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False, 'okx_market_data': False},
        'RAY/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'LTC/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'NEAR/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'ONDO/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'RENDER/USDT': {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'ROSE/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': False, 'okx_market_data': False},
        'SAND/USDT':   {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'SEI/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'SKY/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'SOL/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'SONIC/USDT':  {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'STX/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'SUI/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'TAO/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True, 'okx_inst_id': 'TAO-USDT-SWAP'},
        'TIA/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'UNI/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'USELESS/USDT': {'exchange': 'okx', 'scalp': False, 'pulse': True, 'okx_inst_id': 'USELESS-USDT-SWAP'},
        'VET/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False, 'okx_market_data': False},
        'VIRTUAL/USDT': {'exchange': 'okx', 'scalp': False, 'pulse': False},
        'XAI/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False, 'okx_market_data': False},
        'XLM/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
        'XMR/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': False, 'okx_market_data': False},
        'XPL/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True, 'okx_inst_id': 'XPL-USDT-SWAP'},
        'XRP/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'ZEC/USDT':    {'exchange': 'okx', 'scalp': True, 'pulse': True},
        'ZEN/USDT':    {'exchange': 'okx', 'scalp': False, 'pulse': True},
    },

    'MIN_TIME_BETWEEN_SAME_ALERT': 1800,
    'SCALP_BOT_TOKEN': os.environ.get('SCALP_BOT_TOKEN', ''),
    'PRIORITY_SCALP_BOT_TOKEN': os.environ.get('PRIORITY_SCALP_BOT_TOKEN', ''),
    'PRIORITY_SCALP_CHAT_ID': os.environ.get('PRIORITY_SCALP_CHAT_ID', '-1003706862644'),
    'NTFY_TOPIC': os.environ.get('NTFY_TOPIC', 'maxence-trading-3f8a72'),
    'TAPBIT_BOT_URL': os.environ.get('TAPBIT_BOT_URL', ''),  # ex: https://tapbit-bot.up.railway.app
    'ENABLE_JOURNAL_BOT': False,
    'JOURNAL_BOT_URL': '',
    'WEBHOOK_PORT': int(os.environ.get("PORT", 5000)),
    'WEBHOOK_HOST': '0.0.0.0',
    'ENABLE_PULSE_V7': os.environ.get('ENABLE_PULSE_V7', os.environ.get('ENABLE_PULSE_V6', '1')) == '1',
    'ENABLE_DAILY': True,
    'ENABLE_SWING': True,
    'ENABLE_REVERSAL': False,
    'ENABLE_RCI_CONTEXT': False,
    'ENABLE_SCALP_RELAY': True,
}

# ============================================================================ #
# ETAT GLOBAL
# ============================================================================ #

LAST_SIGNALS = {}
LAST_SIGNAL_EVENTS = {}
MOMENTUM_STATE = {}
WATCHDOG_EXCLUDED_SYMBOLS = {'CVX/USDT'}
DAILY_B_SYMBOLS = {
    'BTC/USDT', 'ETH/USDT', 'XRP/USDT', 'LTC/USDT', 'ADA/USDT',
    'DOGE/USDT', 'LINK/USDT', 'BNB/USDT', 'SOL/USDT', 'AVAX/USDT',
}
SCALP_SYMBOLS = {
    'BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'XRP/USDT', 'LINK/USDT', 'ZEC/USDT',
}
LAST_ZALT12H_REPORT = {'long': [], 'short': []}

STATE_LOCK = threading.RLock()  # RLock réentrant — évite deadlock should_send dans SCALP

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)
VERBOSE_CHECKS = os.environ.get('VERBOSE_CHECKS', '0') == '1'

app = Flask(__name__)

def get_tracked_symbols():
    return set(CONFIG['SYMBOLS'])

def is_trade_symbol(symbol):
    cfg = CONFIG['SYMBOLS'].get(symbol, {})
    return bool(cfg.get('scalp') or cfg.get('pulse'))


def is_daily_b_symbol(symbol):
    return symbol in DAILY_B_SYMBOLS


def get_scalpbot_symbols():
    """Actifs traites par le scalpbot, canal principal ou ScalpSecondaire."""
    return {symbol for symbol in CONFIG['SYMBOLS'] if is_trade_symbol(symbol)}

def is_pulse_symbol(symbol):
    return symbol in CONFIG['SYMBOLS'] and CONFIG['SYMBOLS'][symbol].get('pulse', False)


def is_pulse_enabled():
    return bool(CONFIG.get('ENABLE_PULSE_V7', True))

def get_symbol_config(symbol):
    return CONFIG['SYMBOLS'].get(symbol) or {}

@app.route('/')
def home():
    total_symbols = len(CONFIG['SYMBOLS'])
    okx_count = sum(1 for ex in CONFIG['SYMBOLS'].values() if ex.get('exchange') == 'okx')
    return f"""
    <h1>Trading Bot Multi-Strategy</h1>
    <p>Status: Running</p>
    <p>Trade assets: {total_symbols} | OKX trade: {okx_count}</p>
    <p>Strategies: DAILY / PULSE / SCALP</p>
    """

# ============================================================================ #
# REDIS
# ============================================================================ #

REDIS_CLIENT = None

def init_redis():
    global REDIS_CLIENT
    redis_url = os.environ.get('REDIS_URL')
    if not redis_url:
        logger.warning("⚠️ REDIS_URL non défini — état en mémoire uniquement")
        return
    try:
        REDIS_CLIENT = redis.from_url(redis_url, decode_responses=True)
        REDIS_CLIENT.ping()
        logger.info("✅ Redis connecté")
    except Exception as e:
        logger.error(f"❌ Redis erreur: {e}")
        REDIS_CLIENT = None


    # ========================================================================
    # Redis : etat DAILY + PULSE.
    # Relay scalp (webhook TV) = ST Context 30m.
    # ZALT 30m est relaye separement (calcul interne OKX, voir relay_zalt_30m_to_scalp).
    # ========================================================================
def persist_runtime_state():
    if not REDIS_CLIENT:
        return
    with STATE_LOCK:
        payload = {
            'momentum_state':     MOMENTUM_STATE,
            'last_signals':       LAST_SIGNALS,
            'last_signal_events': LAST_SIGNAL_EVENTS,
            'scalp_positions':    dict(SCALP_POSITIONS),
            'last_webhook_ts':     dict(LAST_WEBHOOK_TS),
            'last_webhook_signal_ts': dict(LAST_WEBHOOK_SIGNAL_TS),
            'last_zalt12h_report': LAST_ZALT12H_REPORT,
        }
        try:
            REDIS_CLIENT.set('bot_state', json.dumps(payload))
        except Exception as e:
            logger.error(f"❌ Redis save error: {e}")


def audit_log(data, status="reçu"):
    entry = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "symbol": data.get("symbol"),
        "tf": data.get("tf"),
        "type": data.get("type"),
        "status": status
    }
    if not REDIS_CLIENT:
        try:
            import os as _os
            _os.makedirs("logs", exist_ok=True)
            with open("logs/alerts.jsonl", "a", encoding="utf-8") as f:
                import json as _json
                f.write(_json.dumps(entry, ensure_ascii=False) + "\n")
        except Exception:
            pass
        return
    entry = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "sym": data.get('symbol'),
        "type": data.get('type'),
        "strategy": data.get('strategy'),
        "tf": data.get('tf'),
        "val": data.get('value'),
        "price": data.get('price'),
        "status": status
    }
    try:
        REDIS_CLIENT.lpush('audit_trail', json.dumps(entry))
        REDIS_CLIENT.ltrim('audit_trail', 0, 999)
    except Exception as e:
        logger.error(f"❌ Erreur audit Redis: {e}")


def load_runtime_state():
    global MOMENTUM_STATE, LAST_SIGNALS, LAST_SIGNAL_EVENTS
    global LAST_ZALT12H_REPORT
    if not REDIS_CLIENT:
        logger.info("ℹ️ Redis non disponible — démarrage à froid")
        return
    try:
        raw = REDIS_CLIENT.get('bot_state')
        if not raw:
            logger.info("ℹ️ Aucun état persistant trouvé dans Redis — démarrage à froid")
            return

        payload = json.loads(raw)
        MOMENTUM_STATE      = payload.get('momentum_state', {})
        LAST_SIGNALS        = payload.get('last_signals', {})
        LAST_SIGNAL_EVENTS  = payload.get('last_signal_events', {})
        LAST_WEBHOOK_TS.update(payload.get('last_webhook_ts', {}))
        LAST_WEBHOOK_SIGNAL_TS.update(payload.get('last_webhook_signal_ts', {}))
        SCALP_POSITIONS.update(payload.get('scalp_positions', {}))
        for key in list(SCALP_POSITIONS):
            if key.endswith('_PULSE_JACKPOT'):
                new_key = key[:-len('_PULSE_JACKPOT')] + '_PULSE'
                SCALP_POSITIONS.setdefault(new_key, SCALP_POSITIONS[key])
                SCALP_POSITIONS.pop(key, None)
            elif key.endswith('_DAILY'):
                symbol = key[:-len('_DAILY')]
                if is_daily_b_symbol(symbol):
                    new_key = f'{symbol}_DAILY_B'
                    SCALP_POSITIONS.setdefault(new_key, SCALP_POSITIONS[key])
                SCALP_POSITIONS.pop(key, None)
            elif key.endswith('_PULSE_CONFLUENCE'):
                new_key = key[:-len('_PULSE_CONFLUENCE')] + '_PULSE'
                SCALP_POSITIONS.setdefault(new_key, SCALP_POSITIONS[key])
                SCALP_POSITIONS.pop(key, None)
            elif key.endswith('_SWING_B') and SCALP_POSITIONS[key].get('signal_type') not in {
                'swing_zalt1d_rci12h_rci2h_ctx30m_ctx5m',
                'swing_bias12h_zalt12h_rci4h_ctx30m_ctx5m',
                'swing_bias12h_zalt12h_rci4h_ctx30m_rci5m',
            }:
                new_key = key[:-len('_SWING_B')] + '_SWING'
                SCALP_POSITIONS.setdefault(new_key, SCALP_POSITIONS[key])
                SCALP_POSITIONS.pop(key, None)
        for symbol, state in MOMENTUM_STATE.items():
            if 'daily_a_prep_dir' not in state:
                state['daily_a_prep_dir'] = None
                state['daily_a_prep_ts'] = None
            if 'daily_b_prep_dir' not in state:
                old_prep_dir = state.pop('daily_prep_dir', None)
                old_prep_ts = state.pop('daily_prep_ts', None)
                state['daily_b_prep_dir'] = old_prep_dir if is_daily_b_symbol(symbol) else None
                state['daily_b_prep_ts'] = old_prep_ts if is_daily_b_symbol(symbol) else None
            if 'swing_prep_dir' not in state:
                state['swing_prep_dir'] = state.pop('swing_b_prep_dir', None)
                state['swing_prep_ts'] = state.pop('swing_b_prep_ts', None)
            if 'rci_context_prep_dir' not in state:
                state['rci_context_prep_dir'] = None
                state['rci_context_prep_ts'] = None
            if 'zalt_12h_tv_ts' not in state:
                state['zalt_12h_tv_ts'] = None
                state['zalt_12h_source'] = None
            if 'zalt_2d_tv_ts' not in state:
                state['zalt_2d_tv_ts'] = None
                state['zalt_2d_source'] = None
        saved_zalt_report = payload.get(
            'last_zalt12h_report', payload.get('last_zalt12h_rci4h_report', {})
        )
        LAST_ZALT12H_REPORT = {
            'long': sorted(saved_zalt_report.get('long', [])),
            'short': sorted(saved_zalt_report.get('short', [])),
        }
        # Nettoyer les assets hors watchlist chargés depuis Redis
        stale = [s for s in list(MOMENTUM_STATE.keys()) if s not in get_tracked_symbols()]
        for s in stale:
            del MOMENTUM_STATE[s]
        if stale:
            logger.info(f'[REDIS] Supprimé {len(stale)} assets obsolètes: {stale}')

        logger.info(
            f"✅ État restauré depuis Redis | "
            f"momentum={len(MOMENTUM_STATE)}"
        )
    except Exception as e:
        logger.error(f"❌ Redis load error: {e}")

# ============================================================================ #
# INITIALISATION EXCHANGES
# ============================================================================ #


# ============================================================================ #
# FONCTIONS TELEGRAM
# ============================================================================ #


def format_price(price: float) -> str:
    """Formate un prix en évitant les zéros pour les très petits assets."""
    if price == 0:
        return "N/A"
    if price < 0.0001:
        return f"{price:.8f}"
    if price < 0.01:
        return f"{price:.6f}"
    if price < 1:
        return f"{price:.4f}"
    return f"{price:.2f}"

def get_market_context_info() -> str:
    """Retourne la dernière zone ST Context connue pour BTC et ETH."""
    def ctx_str(symbol):
        ctx_2h = MOMENTUM_STATE.get(symbol, {}).get('st_context_2h')
        ctx_12h = MOMENTUM_STATE.get(symbol, {}).get('st_context_12h')
        parts = []
        if ctx_2h: parts.append(f"2H:{ctx_2h.upper()}")
        if ctx_12h: parts.append(f"12H:{ctx_12h.upper()}")
        return ', '.join(parts) if parts else 'N/A'
    btc = ctx_str('BTC/USDT')
    eth = ctx_str('ETH/USDT')
    return f"\n📊 BTC: {btc} | ETH: {eth}"

def strip_html(text: str) -> str:
    """Return plain text for notification channels that do not support HTML."""
    import re
    return re.sub(r'<[^>]+>', '', str(text or '')).strip()


def notification_title_from_message(msg: str, fallback: str = "Trading Bot") -> str:
    lines = [strip_html(line).strip() for line in str(msg or '').splitlines() if strip_html(line).strip()]
    if not lines:
        return fallback
    title = lines[0].replace('[', '').replace(']', '').replace('*', '').strip()
    return title[:80] or fallback


def notification_body_for_ntfy(msg: str, max_chars: int = 700) -> str:
    body = strip_html(msg)
    if len(body) <= max_chars:
        return body
    return body[:max_chars - 3].rstrip() + "..."


def ntfy_header_value(value: str, fallback: str = "Trading Bot", max_chars: int = 120) -> str:
    clean = strip_html(value).replace('\n', ' ').strip()
    clean = clean.encode('latin-1', errors='ignore').decode('latin-1').strip()
    return (clean[:max_chars] or fallback)


def notification_tags_from_text(text: str):
    plain = strip_html(text).lower()
    if 'take profit' in plain or 'tp' in plain:
        return ['tada']
    if 'stop loss' in plain or 'sl' in plain:
        return ['warning']
    if 'short' in plain or 'sell' in plain:
        return ['chart_with_downwards_trend']
    if 'long' in plain or 'buy' in plain:
        return ['chart_with_upwards_trend']
    return ['chart_with_upwards_trend']


class NotificationChannel:
    name = 'base'

    def send(self, title: str, message: str, priority=5, tags=None, **kwargs) -> bool:
        raise NotImplementedError


class TelegramChannel(NotificationChannel):
    name = 'telegram'

    def __init__(self, token_getter, chat_getter, label='Telegram'):
        self.token_getter = token_getter
        self.chat_getter = chat_getter
        self.label = label

    def send(self, title: str, message: str, priority=5, tags=None, reply_markup=None, **kwargs) -> bool:
        token = self.token_getter()
        chat = self.chat_getter()
        if not token or not chat:
            logger.warning(f"Telegram non configure ({self.label})")
            return False

        url = f"https://api.telegram.org/bot{token}/sendMessage"
        payload = {'chat_id': chat, 'text': message, 'parse_mode': 'HTML'}
        if reply_markup:
            payload['reply_markup'] = reply_markup

        try:
            resp = requests.post(url, json=payload, timeout=10)
            if resp.status_code == 200:
                logger.info(f"Message {self.label} envoye")
                return True
            if resp.status_code == 429:
                retry_after = resp.json().get('parameters', {}).get('retry_after', 30)
                logger.warning(f"Telegram rate limit ({self.label}) - retry after {retry_after}s")
                time.sleep(retry_after)
                resp = requests.post(url, json=payload, timeout=10)
                if resp.status_code == 200:
                    logger.info(f"Message {self.label} envoye apres retry")
                    return True
            if resp.status_code == 400 and "can't parse entities" in resp.text.lower():
                plain = strip_html(message) or strip_html(title) or "Trading alert"
                fallback_payload = {'chat_id': chat, 'text': plain}
                if reply_markup:
                    fallback_payload['reply_markup'] = reply_markup
                logger.warning(f"Telegram HTML invalide ({self.label}) - fallback texte brut")
                fallback_resp = requests.post(url, json=fallback_payload, timeout=10)
                if fallback_resp.status_code == 200:
                    logger.info(f"Message {self.label} envoye en texte brut")
                    return True
                logger.error(
                    f"Telegram fallback erreur HTTP {fallback_resp.status_code} "
                    f"({self.label}): {fallback_resp.text[:200]}"
                )
                return False
            logger.error(f"Telegram erreur HTTP {resp.status_code} ({self.label}): {resp.text[:200]}")
            return False
        except Exception as e:
            logger.error(f"Erreur Telegram ({self.label}): {e}")
            return False


class NtfyChannel(NotificationChannel):
    name = 'ntfy'

    def __init__(self, topic_getter):
        self.topic_getter = topic_getter

    def send(self, title: str, message: str, priority=5, tags=None, **kwargs) -> bool:
        topic = str(self.topic_getter() or '').strip()
        if not topic:
            return False
        url = topic if topic.startswith(('http://', 'https://')) else f"https://ntfy.sh/{topic}"
        headers = {
            'Title': ntfy_header_value(title, 'Trading Bot'),
            'Priority': str(priority),
        }
        if tags:
            headers['Tags'] = ntfy_header_value(','.join(tags) if isinstance(tags, (list, tuple)) else str(tags), '', max_chars=80)
        try:
            resp = requests.post(
                url,
                data=notification_body_for_ntfy(message).encode('utf-8'),
                headers=headers,
                timeout=10,
            )
            if 200 <= resp.status_code < 300:
                logger.info("ntfy envoye")
                return True
            logger.warning(f"ntfy erreur: {resp.status_code} {resp.text[:200]}")
            return False
        except Exception as e:
            logger.error(f"ntfy error: {e}")
            return False


class NotificationManager:
    def __init__(self):
        self.channels = {}

    def register(self, name: str, channel: NotificationChannel):
        self.channels[name] = channel

    def send(self, title: str, message: str, priority=5, tags=None, channels=None, **kwargs):
        results = {}
        for name in (channels or list(self.channels.keys())):
            channel = self.channels.get(name)
            if not channel:
                continue
            results[name] = channel.send(title, message, priority=priority, tags=tags, **kwargs)
        return results


NOTIFICATIONS = NotificationManager()
NOTIFICATIONS.register(
    'telegram_alerts',
    TelegramChannel(
        lambda: CONFIG.get('TELEGRAM_BOT_TOKEN', ''),
        lambda: CONFIG.get('TELEGRAM_CHAT_ID', ''),
        label='Telegram',
    ),
)
NOTIFICATIONS.register(
    'telegram_scalp',
    TelegramChannel(
        lambda: CONFIG.get('SCALP_BOT_TOKEN', '') or CONFIG.get('TELEGRAM_BOT_TOKEN', ''),
        lambda: CONFIG.get('TELEGRAM_CHAT_ID', ''),
        label='Scalp Bot',
    ),
)
NOTIFICATIONS.register(
    'telegram_scalp2h',
    TelegramChannel(
        lambda: CONFIG.get('PRIORITY_SCALP_BOT_TOKEN', ''),
        lambda: CONFIG.get('PRIORITY_SCALP_CHAT_ID', ''),
        label='Scalp2H',
    ),
)
NOTIFICATIONS.register('ntfy', NtfyChannel(lambda: CONFIG.get('NTFY_TOPIC', '')))


def send_notification(title: str, message: str, priority=5, tags=None,
                      telegram=True, ntfy=True, telegram_channel='telegram_alerts',
                      reply_markup=None):
    channels = []
    if telegram:
        channels.append(telegram_channel)
    if ntfy and ('[SWING -' in str(message) or '[SWING B -' in str(message) or '[PREP SWING' in str(message) or '[QUALITE SWING]' in str(message)):
        channels.append('ntfy')
    if tags is None:
        tags = notification_tags_from_text(f"{title}\n{message}")
    return NOTIFICATIONS.send(title, message, priority=priority, tags=tags,
                              channels=channels, reply_markup=reply_markup)


def send_telegram_with_buttons(msg, token=None, chat_id=None,
                               journal_symbol=None, journal_strategy=None,
                               journal_direction=None, journal_price=None,
                               telegram_channel='telegram_alerts', ntfy=False):
    """Envoie un message Telegram avec bouton Journal (optionnel)."""
    rows = []
    if (
        CONFIG.get('ENABLE_JOURNAL_BOT', False)
        and journal_symbol and journal_strategy and journal_direction
        and journal_price is not None and CONFIG.get('JOURNAL_BOT_URL')
    ):
        sym_safe = str(journal_symbol).replace('|', '')
        jdata = f"journal_log:{sym_safe}|{journal_strategy}|{journal_direction}|{journal_price}"
        if len(jdata.encode()) <= 64:
            rows.append([{"text": "Logger ce trade", "callback_data": jdata}])
        else:
            logger.warning(f"[JOURNAL] callback_data trop long ({len(jdata.encode())} octets), bouton ignore")

    keyboard = {"inline_keyboard": rows}
    title = notification_title_from_message(msg)

    if token or chat_id:
        temp = TelegramChannel(lambda: token or '', lambda: chat_id or '', label='Telegram custom')
        telegram_ok = temp.send(title, msg, reply_markup=keyboard)
        return telegram_ok

    result = send_notification(
        title,
        msg,
        priority=5,
        telegram=True,
        ntfy=ntfy,
        telegram_channel=telegram_channel,
        reply_markup=keyboard,
    )
    return bool(result.get(telegram_channel))


def normalize_base_url(url):
    """Normalise une URL en ajoutant https:// si absent."""
    url = str(url or '').strip().rstrip('/')
    if url and not url.startswith(('https://', 'http://')):
        url = f'https://{url}'
    return url


def send_info(msg):
    """Envoie un message sur le canal info (bot secondaire)."""
    tok  = os.environ.get('INFO_BOT_TOKEN', '')
    chat = os.environ.get('INFO_CHAT_ID', '')
    if not tok or not chat:
        logger.debug("⚠️ INFO_BOT_TOKEN/INFO_CHAT_ID non configurés — message info ignoré")
        return
    try:
        url  = f"https://api.telegram.org/bot{tok}/sendMessage"
        payload = {'chat_id': chat, 'text': msg, 'parse_mode': 'HTML'}
        resp = requests.post(url, json=payload, timeout=10)
        if resp.status_code == 200:
            logger.info("✅ Message info envoyé")
        elif resp.status_code == 400 and "can't parse entities" in resp.text.lower():
            plain = strip_html(msg) or "Trading bot info"
            fallback_resp = requests.post(url, json={'chat_id': chat, 'text': plain}, timeout=10)
            if fallback_resp.status_code == 200:
                logger.info("✅ Message info envoyé en texte brut")
            else:
                logger.error(f"❌ Info bot fallback erreur {fallback_resp.status_code}: {fallback_resp.text[:100]}")
        else:
            logger.error(f"❌ Info bot erreur {resp.status_code}: {resp.text[:100]}")
    except Exception as e:
        logger.error(f"❌ Erreur info bot: {e}")


def update_zalt12h_report():
    """Listes LONG/SHORT selon le dernier etat ZALT 12H frais."""
    global LAST_ZALT12H_REPORT
    long_symbols = []
    short_symbols = []

    with STATE_LOCK:
        for symbol in sorted(get_tracked_symbols()):
            if not is_trade_symbol(symbol):
                continue
            state = MOMENTUM_STATE.get(symbol, {})
            short_symbol = symbol.replace('/USDT', '')
            if _zalt_condition(state, '12h', 'buy')[2]:
                long_symbols.append(short_symbol)
            elif _zalt_condition(state, '12h', 'sell')[2]:
                short_symbols.append(short_symbol)

        report = {'long': long_symbols, 'short': short_symbols}
        if report == LAST_ZALT12H_REPORT:
            return False
        LAST_ZALT12H_REPORT = report

    long_text = '  '.join(long_symbols) if long_symbols else 'Aucun'
    short_text = '  '.join(short_symbols) if short_symbols else 'Aucun'
    send_info(
        "<b>[ETAT ZALT 12H]</b>\n"
        "--------------------\n"
        f"🟢 <b>LONG ({len(long_symbols)})</b> : {long_text}\n"
        f"🔴 <b>SHORT ({len(short_symbols)})</b> : {short_text}\n\n"
        "Liste mise a jour uniquement lorsqu'un actif change d'etat."
    )
    logger.info(f"[ZALT12H REPORT] LONG={long_symbols} SHORT={short_symbols}")
    persist_runtime_state()
    return True


def send_start_notification():
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    redis_status = "Redis connecte" if REDIS_CLIENT else "Redis non disponible"
    msg = (
        "<b>[BOT STARTED]</b>\n"
        "--------------------\n"
        f"Total Assets: {len(CONFIG['SYMBOLS'])}\n"
        f"{redis_status}\n\n"
        "<b>STRATEGIES ACTIVES</b>\n\n"
        "DAILY A PREP: Bias 2D + CTX 4H (38 actifs)\n"
        "DAILY B PREP: ZALT 2D (80/1.5) + CTX 4H (10 actifs)\n"
        "ZALT 2D: TradingView prioritaire; OKX reprend apres 72H sans webhook\n"
        "DAILY A: gestion manuelle apres PREP\n"
        "DAILY B ENTREE: CTX 30m; RCI 1D / 12H = bonus qualite\n"
        "ZALT 12H: TradingView prioritaire; OKX reprend apres 18H sans webhook\n"
        "SWING A: ZALT 12H + CTX 1H + RCI 1H extreme + LT 1H non aligne + RCI 12H bon cote\n"
        "SWING B: Bias 12H + ZALT 12H + RCI 4H extreme + CTX 30m + RCI 12H bon cote\n"
        "SWING ENTREE: nouvel extreme RCI 5m apres CTX 5m aligne\n"
        "PULSE PREP: Bias 1D + RCI 1D bon cote + CTX 4H alignes\n"
        "PULSE ENTREE: nouvelle zone CTX 30m puis nouvel extreme RCI 30m; CTX 5m oppose bloque\n"
        "REVERSAL: en pause\n"
        "RAPPORTS INFO: ST Context 1H actif; Bias + RCI alignes en 12H et 1D\n"
        "RAPPORT INFO: listes ZALT 12H LONG / SHORT\n"
        "RCI CONTEXT: strategie en pause\n"
        f"SCALP: gere par le scalpbot actif ({sum(1 for cfg in CONFIG['SYMBOLS'].values() if cfg.get('scalp'))} assets)\n"
        "--------------------\n"
        f"{now}"
    )
    send_info(msg)


def tv_signal_key(symbol, alert_type, tf):
    return f"{symbol}|{alert_type}|{tf}"


def track_tv_signal(symbol, alert_type, tf):
    if not symbol or not alert_type or not tf:
        return
    LAST_WEBHOOK_SIGNAL_TS[tv_signal_key(symbol, alert_type, tf)] = time.time()


def tv_required_signals():
    return [
        {
            'label': 'ZALT 2D (source prioritaire Daily B)',
            'alert_type': 'zalt',
            'tf': '2d',
            'max_age': 72 * 3600,
            'warmup': 73 * 3600,
            'scope': 'daily_b',
        },
        {
            'label': 'ZALT 12H (source prioritaire Swing)',
            'alert_type': 'zalt',
            'tf': '12h',
            'max_age': 18 * 3600,
            'warmup': 19 * 3600,
            'scope': 'trade',
        },
        {
            'label': 'ST Context 4H (Daily)',
            'alert_type': 'st_context',
            'tf': '4h',
            'max_age': 12 * 3600,
            'warmup': 13 * 3600,
            'scope': 'trade',
        },
        {
            'label': 'ST Context 30m (Pulse / Swing)',
            'alert_type': 'st_context',
            'tf': '30m',
            'max_age': 90 * 60,
            'warmup': 2 * 3600,
            'scope': 'pulse',
        },
        {
            'label': 'ST Context 5m (Pulse / Swing)',
            'alert_type': 'st_context',
            'tf': '5m',
            'max_age': 60 * 60,
            'warmup': 60 * 60,
            'scope': 'trade',
        },
        {
            'label': 'ST Context 1H (Pulse / Swing / RCI Context)',
            'alert_type': 'st_context',
            'tf': '1h',
            'max_age': 3 * 3600,
            'warmup': 4 * 3600,
            'scope': 'trade',
        },
        {
            'label': 'ST Context 12H (bonus Pulse)',
            'alert_type': 'st_context',
            'tf': '12h',
            'max_age': 24 * 3600,
            'warmup': 25 * 3600,
            'scope': 'pulse',
        },
        {
            'label': 'ST Context 30m (Scalp)',
            'alert_type': 'st_context',
            'tf': '30m',
            'max_age': 90 * 60,
            'warmup': 120 * 60,
            'scope': 'scalp',
        },
    ]


def tv_watchdog_symbols(req):
    scope = req.get('scope', 'all')
    if scope == 'all':
        symbols = get_tracked_symbols()
    elif scope == 'trade':
        symbols = {s for s in CONFIG['SYMBOLS'] if is_trade_symbol(s)}
    elif scope == 'pulse':
        symbols = {s for s, cfg in CONFIG['SYMBOLS'].items() if cfg.get('pulse')}
    elif scope == 'daily_b':
        symbols = set(DAILY_B_SYMBOLS)
    else:
        symbols = {s for s, cfg in CONFIG['SYMBOLS'].items() if cfg.get('scalp')}
    return sorted(symbols - WATCHDOG_EXCLUDED_SYMBOLS)


def tv_signal_watchdog():
    """Surveille les webhooks TradingView critiques asset par asset."""
    bot_start_time = time.time()
    time.sleep(30 * 60)
    logger.info("[TV SIGNAL WATCHDOG] Demarre")
    while True:
        time.sleep(15 * 60)
        now = time.time()
        uptime = now - bot_start_time
        issues = []
        with STATE_LOCK:
            signal_ts = dict(LAST_WEBHOOK_SIGNAL_TS)

        for req in tv_required_signals():
            if uptime < req['warmup']:
                continue
            missing = []
            stale = []
            for symbol in tv_watchdog_symbols(req):
                ts = signal_ts.get(tv_signal_key(symbol, req['alert_type'], req['tf']))
                max_age = req.get('symbol_max_age', {}).get(symbol, req['max_age'])
                warmup = req.get('symbol_warmup', {}).get(symbol, req['warmup'])
                if ts is None:
                    if uptime >= warmup:
                        missing.append(symbol.replace('/USDT', ''))
                elif now - float(ts) > max_age:
                    stale.append((symbol.replace('/USDT', ''), (now - float(ts)) / 3600))
            if missing or stale:
                details = []
                if missing:
                    details.append("jamais recu: " + ", ".join(missing[:10]) + ("..." if len(missing) > 10 else ""))
                if stale:
                    stale_txt = ", ".join(f"{sym} {age:.1f}H" for sym, age in stale[:10])
                    details.append("perime: " + stale_txt + ("..." if len(stale) > 10 else ""))
                issues.append(f"- {req['label']}: " + " | ".join(details))

        if issues and should_send('GLOBAL', 'tv_signal_watchdog', cooldown=3600):
            send_info(
                "<b>[ALERTE] Signaux TradingView critiques manquants</b>\n"
                "--------------------\n"
                + "\n".join(issues[:8])
                + "\n\nVerifier les alertes TradingView concernees."
            )
            logger.warning(f"[TV SIGNAL WATCHDOG] Issues: {issues}")



# ============================================================================ #
# UTILITAIRES
# ============================================================================ #

def require_admin_secret():
    """Vérifie le header X-Admin-Secret pour les endpoints d'administration."""
    expected = os.environ.get('ADMIN_SECRET', '')
    if not expected:
        logger.error("ADMIN_SECRET non défini — endpoint admin refusé")
        return False  # fail closed
    return request.headers.get('X-Admin-Secret') == expected

def format_tv_symbol(s):
    if ':' in s:
        s = s.split(':')[-1]
    if s.endswith(('.P', '.F')):
        s = s[:-2]
    for q in ['USDT', 'USDC', 'BUSD']:
        if s.endswith(q) and '/' not in s:
            return f"{s.replace(q, '')}/{q}"
    return s


def parse_st_context_value(val, trend_level=1.96):
    """
    Convertit la valeur brute du ST Context (plot_1 = Short time context) en 'buy', 'sell' ou None.
    Accepte les strings 'buy'/'sell' (rétrocompatibilité) et les valeurs numériques
    envoyées par TradingView via {{plot_1}}.
      plot_1 > +trend_level  → zone baissière →'sell'
      plot_1 < -trend_level  → zone haussière →'buy'
      entre les deux         → neutre         → None
    """
    if str(val).lower() in ['buy', 'sell', 'neutral']:
        return None if str(val).lower() == 'neutral' else str(val).lower()
    try:
        ct_value = float(val)
        if ct_value > trend_level:    return 'sell'
        elif ct_value < -trend_level: return 'buy'
        else:                         return None
    except (ValueError, TypeError):
        logger.warning(f"[WARN] ST Context valeur invalide: '{val}'")
        return None


def parse_bias_value(val):
    """Normalise les Bias TradingView vers buy/sell/None."""
    normalized = str(val or '').strip().lower()
    if normalized in ('bull', 'bullish', 'buy', 'long'):
        return 'buy'
    if normalized in ('bear', 'bearish', 'sell', 'short'):
        return 'sell'
    if normalized in ('neutral', 'none', 'null', 'na', 'n/a', ''):
        return None
    logger.warning(f"[WARN] Bias valeur invalide: '{val}'")
    return None

def is_signal_fresh(last_ts, max_age_seconds):
    """Retourne True si un signal horodaté est encore frais."""
    try:
        if last_ts is None:
            return False
        return (datetime.now(timezone.utc).timestamp() - float(last_ts)) <= max_age_seconds
    except (TypeError, ValueError):
        return False

def parse_supertrend_value(val):
    """Convertit la valeur brute du SuperTrend AI en 'buy' ou 'sell'.
    Accepte 'buy'/'sell' (ancien format) et '1'/'0' (nouveau format via {{plot_2}}).
    """
    s = str(val).strip().lower()
    if s == 'buy'  or s == '1': return 'buy'
    if s == 'sell' or s == '0': return 'sell'
    try:
        return 'buy' if float(s) >= 0.5 else 'sell'
    except (ValueError, TypeError):
        logger.warning(f"[WARN] SuperTrend valeur invalide: '{val}'")
        return None

def parse_directional_trend_value(val, allow_sideways=False):
    """Convertit une valeur directionnelle brute (ex. ZALT) en 'bull', 'bear' ou 'sideways'."""
    s = str(val).strip().lower()
    if s in ('bull', 'buy', 'long', 'up', 'positive', 'green', '1', '2'):
        return 'bull'
    if s in ('bear', 'sell', 'short', 'down', 'negative', 'red', '-1', '-2'):
        return 'bear'
    if allow_sideways and s in ('sideways', 'sideway', 'neutral', 'range', 'chop', 'flat', '0', '0.0'):
        return 'sideways'
    try:
        numeric = float(s)
        if numeric > 0:
            return 'bull'
        if numeric < 0:
            return 'bear'
        if allow_sideways:
            return 'sideways'
    except (ValueError, TypeError):
        pass
    logger.warning(f"[WARN] Trend direction valeur invalide: '{val}'")
    return None



def parse_zalt_value(val):
    parsed = parse_directional_trend_value(val, allow_sideways=True)
    if parsed == 'bull':
        return 'buy'
    if parsed == 'bear':
        return 'sell'
    return None

def parse_ema200_value(val):
    normalized = str(val).strip().lower()
    if normalized in {'', 'none', 'null', 'na', 'n/a', 'nan'}:
        return None
    try:
        return float(normalized)
    except (ValueError, TypeError):
        return None

def normalize_tf(tf_raw):
    tf = str(tf_raw or '').strip().lower()
    tf_aliases = {
        '1': '1m', '1min': '1m', '1minute': '1m',
        '3': '3m', '3min': '3m', '3minute': '3m',
        '5': '5m', '5min': '5m', '5minute': '5m',
        '10': '10m', '10min': '10m', '10minute': '10m',
        '15': '15m', '15min': '15m', '60': '1h', '1hr': '1h', '1hour': '1h',
        '30': '30m', '30min': '30m', '30minute': '30m',
        '45': '45m',
        '120': '2h', '2hr': '2h', '2hour': '2h',
        '180': '3h', '3hr': '3h', '3hour': '3h',
        '240': '4h', '4hr': '4h', '4hour': '4h',
        '360': '6h', '6hr': '6h', '6hour': '6h',
        '720': '12h', '12hr': '12h', '12hour': '12h',
        'd': '1d', '1day': '1d',
        '2day': '2d', '3day': '3d',
    }
    return tf_aliases.get(tf, tf)

def normalize_alert_type(alert_type_raw):
    normalized = str(alert_type_raw or '').strip().lower().replace(' ', '').replace('-', '_')
    type_aliases = {
        'ema_200': 'ema200', 'ema': 'ema200',
        'super_trend': 'supertrend', 'st': 'supertrend',
        'stcontext': 'st_context',
        'stcontextlt': 'st_context_lt',
        'zerolagtrendsignal': 'zalt',
        'zerolagtrendsignals': 'zalt',
        'zero_lag_trend_signal': 'zalt',
        'zero_lag_trend_signals': 'zalt',
        'zls': 'zalt',
        'zalt': 'zalt',
    }
    return type_aliases.get(normalized, normalized)

def get_ema200_raw_value(data, val_raw):
    if val_raw not in (None, ''):
        return val_raw
    for key in ('ema200', 'ema_200', 'ema'):
        if key in data and data.get(key) not in (None, ''):
            return data.get(key)
    return val_raw

def build_event_id(data, symbol, strat, tf, alert_type, val):
    candle_ts = data.get('candle_ts') or data.get('bar_time') or data.get('time') or data.get('timestamp')
    if candle_ts is None:
        return None
    return f"{symbol}|{strat}|{tf}|{alert_type}|{val}|{candle_ts}"

def should_send(symbol, key, event_id=None, cooldown=None):
    now = time.time()
    k = f"{symbol}:{key}"
    effective_cooldown = cooldown if cooldown is not None else CONFIG['MIN_TIME_BETWEEN_SAME_ALERT']
    with STATE_LOCK:
        if event_id:
            previous_event = LAST_SIGNAL_EVENTS.get(k)
            if previous_event == event_id:
                return False
        if k not in LAST_SIGNALS or (now - LAST_SIGNALS[k] > effective_cooldown):
            LAST_SIGNALS[k] = now
            if event_id:
                LAST_SIGNAL_EVENTS[k] = event_id
            return True
    return False

WEBHOOK_EXECUTOR = ThreadPoolExecutor(max_workers=4)

# Timestamps derniers webhooks TradingView par tf (pour heartbeat)
LAST_WEBHOOK_TS: dict = {}  # tf -> timestamp
LAST_WEBHOOK_SIGNAL_TS: dict = {}  # "symbol|type|tf" -> timestamp

# Positions SCALP
SCALP_POSITIONS: dict = {}      # pos_key -> position dict

def init_symbol_states(symbol):
    if symbol not in MOMENTUM_STATE:
        MOMENTUM_STATE[symbol] = {
            'st_context_15m': None, 'st_context_30m': None,
            'st_context_15m_ts': None, 'st_context_30m_ts': None,
            'st_4h': None, 'st_4h_ts': None,
            # Nouveaux états pour CONTEXT v2 et SCALP
            'st_context_1m': None, 'st_context_1m_ts': None,
            'st_context_5m': None, 'st_context_5m_ts': None,
            'st_context_1h': None, 'st_context_1h_ts': None,  # Etat historique
            'st_context_lt_1h': None, 'st_context_lt_1h_ts': None,
            'st_context_2h': None, 'st_context_2h_ts': None,
            'st_context_4h': None, 'st_context_4h_ts': None,  # Daily / Pulse confluence forte
            'st_context_2d': None, 'st_context_2d_ts': None,  # Etat historique
            'st_context_1d': None, 'st_context_1d_ts': None,  # Etat historique
            'st_context_12h': None, 'st_context_12h_ts': None,  # Etat historique / contexte marche
            'bias_2h': None, 'bias_2h_ts': None,    # Scalp entree secondaire, calcule interne OKX
            'bias_12h': None, 'bias_12h_ts': None,  # Swing, calcule interne OKX
            'rci_30m_10': None, 'rci_30m_30': None, 'rci_30m_50': None,  # Scalp entree secondaire
            'rci_30m_dir': None, 'rci_30m_chop': None, 'rci_30m_ts': None,
            'rci_30m_10_prev': None, 'rci_30m_extreme_entry_dir': None, 'rci_30m_extreme_entry_ts': None,
            'rci_5m_10': None, 'rci_5m_ts': None, 'rci_5m_candle_ts': None,
            'rci_5m_extreme_entry_dir': None, 'rci_5m_extreme_entry_ts': None,
            'rci_1h_10': None, 'rci_1h_30': None, 'rci_1h_50': None,
            'rci_1h_dir': None, 'rci_1h_chop': None, 'rci_1h_ts': None,
            'rci_2h_10': None, 'rci_2h_30': None, 'rci_2h_50': None,  # Info confluence 2H
            'rci_2h_dir': None, 'rci_2h_chop': None, 'rci_2h_ts': None,
            'rci_4h_10': None, 'rci_4h_30': None, 'rci_4h_50': None,  # Swing + qualite/veto Scalp B
            'rci_4h_dir': None, 'rci_4h_chop': None, 'rci_4h_ts': None,
            'rci_12h_10': None, 'rci_12h_30': None, 'rci_12h_50': None,  # Qualite Pulse / Swing
            'rci_12h_dir': None, 'rci_12h_chop': None, 'rci_12h_ts': None,
            'rci_1d_10': None, 'rci_1d_30': None, 'rci_1d_50': None,  # Qualite Daily
            'rci_1d_dir': None, 'rci_1d_chop': None, 'rci_1d_ts': None,
            'bias_1d': None, 'bias_1d_ts': None,    # Pulse, calcule interne OKX
            'bias_1h': None, 'bias_1h_ts': None,    # Etat historique
            'bias_4h': None, 'bias_4h_ts': None,    # Etat interne historique
            'bias_2d': None, 'bias_2d_ts': None,    # Daily (interne OKX, agregation 1D par paires)
            'zalt_30m': None, 'zalt_30m_ts': None, 'last_zalt_30m_signal_ts': None,
            'zalt_5m': None, 'zalt_5m_ts': None, 'last_zalt_5m_signal_ts': None,
            'zalt_2h': None, 'zalt_2h_ts': None,
            'zalt_10m': None, 'zalt_10m_ts': None, 'last_zalt_10m_signal_ts': None,  # Relais scalpbot
            'zalt_12h': None, 'zalt_12h_ts': None, 'last_zalt_12h_signal_ts': None,
            'zalt_12h_tv_ts': None, 'zalt_12h_source': None,
            'zalt_2d': None, 'zalt_2d_ts': None,
            'zalt_2d_tv_ts': None, 'zalt_2d_source': None,
            'daily_a_prep_dir': None, 'daily_a_prep_ts': None,
            'daily_b_prep_dir': None, 'daily_b_prep_ts': None,
            'swing_prep_dir': None, 'swing_prep_ts': None,
            'swing_b_prep_dir': None, 'swing_b_prep_ts': None,
            'swing_b_quality_dir': None,
            'pulse_prep_dir': None, 'pulse_prep_ts': None,
            'rci_context_prep_dir': None, 'rci_context_prep_ts': None,
        }


def check_swing(symbol, price=0.0):
    """Reevalue la confluence de SWING."""
    return evaluate_swing(symbol, price=price, source='swing_state_refresh')


# ============================================================================ #
# WEBHOOK HANDLER
# ============================================================================ #



@app.route('/webhook', methods=['POST'])
def webhook():
    data = request.get_json(silent=True)
    if not data:
        logger.warning("⚠️ Webhook sans données")
        return jsonify({'status': 'no_data'}), 400
    # Répondre immédiatement — traitement asynchrone pour éviter timeout TV
    WEBHOOK_EXECUTOR.submit(run_webhook_job, data)
    return jsonify({'status': 'ok'}), 200


def run_webhook_job(data):
    """Wrapper avec contexte Flask pour l'exécuteur."""
    try:
        with app.app_context():
            process_webhook(data)
    except Exception:
        logger.exception("[WEBHOOK] Erreur non geree dans le job async")


def process_webhook(data):
    """Traitement asynchrone du webhook — appelé dans un thread séparé."""
    try:

        symbol      = format_tv_symbol(data.get('symbol', ''))
        strat       = data.get('strategy', '').lower()
        tf          = normalize_tf(data.get('tf', ''))
        alert_type  = normalize_alert_type(data.get('type', ''))
        val_raw     = data.get('value', '')
        val         = str(val_raw).strip().lower()
        try:
            price = float(data.get('price', 0) or 0)
        except (TypeError, ValueError):
            price = 0.0

        logger.info(f"📥 Webhook: {symbol} | strat={strat} | tf={tf} | type={alert_type} | val={val} | price={price}")
        # Tracker le dernier webhook reçu par tf
        LAST_WEBHOOK_TS[tf] = time.time()
        audit_log(data, status="reçu")
        event_id = build_event_id(data, symbol, strat, tf, alert_type, val)

        if symbol not in get_tracked_symbols():
            logger.info(f"⚠️ {symbol} non dans la watchlist")
            audit_log(data, status="ignoré_watchlist")
            return jsonify({'status': 'ignored', 'reason': 'not_in_watchlist'}), 200

        exchange_name = get_symbol_config(symbol).get('exchange', 'okx')
        init_symbol_states(symbol)
        track_tv_signal(symbol, alert_type, tf)

        # Mise à jour globale des contextes (indépendante de la stratégie du webhook)
        m = MOMENTUM_STATE[symbol]
        now_ts = datetime.now(timezone.utc).timestamp()
        if alert_type == 'st_context':
            parsed_ctx = parse_st_context_value(val)
            if tf == '1m':
                m['st_context_1m'] = parsed_ctx
                m['st_context_1m_ts'] = now_ts
            elif tf == '5m':
                if parsed_ctx in ('buy', 'sell') and parsed_ctx != m.get('st_context_5m'):
                    m['st_context_5m_zone_start_ts'] = now_ts
                m['st_context_5m'] = parsed_ctx
                m['st_context_5m_ts'] = now_ts
            elif tf == '15m':
                m['st_context_15m'] = parsed_ctx
                m['st_context_15m_ts'] = now_ts
            elif tf == '30m':
                if parsed_ctx != m.get('st_context_30m'):
                    m['swing_ctx30m_zone_start_ts'] = now_ts
                    m['swing_rci30m_confirm_dir'] = None
                    m['pulse_ctx30m_zone_start_ts'] = now_ts
                m['st_context_30m'] = parsed_ctx
                m['st_context_30m_ts'] = now_ts
            elif tf == '1h':
                m['st_context_1h'] = parsed_ctx
                m['st_context_1h_ts'] = now_ts
            elif tf == '2h':
                m['st_context_2h'] = parsed_ctx
                m['st_context_2h_ts'] = now_ts
            elif tf == '4h':
                if parsed_ctx != m.get('st_context_4h'):
                    m['pulse_ctx4h_zone_start_ts'] = now_ts
                m['st_context_4h'] = parsed_ctx
                m['st_context_4h_ts'] = now_ts
            elif tf == '1d':
                m['st_context_1d'] = parsed_ctx
                m['st_context_1d_ts'] = now_ts
            elif tf == '2d':
                m['st_context_2d'] = parsed_ctx
                m['st_context_2d_ts'] = now_ts
            elif tf == '12h':
                m['st_context_12h'] = parsed_ctx
                m['st_context_12h_ts'] = now_ts

        if alert_type == 'st_context_lt' and tf == '1h':
            m['st_context_lt_1h'] = parse_st_context_value(val)
            m['st_context_lt_1h_ts'] = now_ts

        if alert_type == 'bias' and tf in ('30m', '2h', '4h', '12h', '1d', '2d'):
            parsed_bias = parse_bias_value(val)
            m[f'bias_{tf}'] = parsed_bias
            m[f'bias_{tf}_ts'] = now_ts
            if tf in ('30m', '2h', '4h', '1d'):
                relay_bias_to_scalp(symbol, parsed_bias, tf)
            logger.info(f"[BIAS TV] {symbol} {tf}={parsed_bias or 'neutral'}")

            if tf == '1d' and is_pulse_enabled() and is_pulse_symbol(symbol):
                evaluate_pulse_v3(
                    symbol, trigger_dir=None, price=price, exchange_name=exchange_name,
                    event_id=event_id, source=f"bias_{tf}",
                )
            if tf == '4h' and CONFIG.get('ENABLE_SWING', False) and is_trade_symbol(symbol):
                evaluate_swing(
                    symbol, trigger_dir=None, price=price, exchange_name=exchange_name,
                    event_id=event_id, source=f'bias_{tf}',
                )
            if tf == '2d':
                evaluate_daily(
                    symbol, price=price, exchange_name=exchange_name,
                    event_id=event_id, source='bias_2d',
                )
        if alert_type == 'rci' and tf == '2h':
            try:
                rci10 = float(data.get('rci10'))
            except (TypeError, ValueError):
                logger.warning(f"[RCI TV] {symbol} 2h invalide: rci10={data.get('rci10')!r}")
            else:
                rci30 = data.get('rci30')
                rci50 = data.get('rci50')
                rci_dir = 'buy' if rci10 <= -75 else 'sell' if rci10 >= 75 else None
                m['rci_2h_10'] = rci10
                m['rci_2h_30'] = rci30
                m['rci_2h_50'] = rci50
                m['rci_2h_dir'] = rci_dir
                m['rci_2h_chop'] = rci_dir is None
                m['rci_2h_ts'] = now_ts
                relay_rci_to_scalp(
                    symbol, '2h', {10: rci10, 30: rci30, 50: rci50},
                    rci_dir, rci_dir is None, False, price=price,
                )



        if alert_type == 'zalt':
            parsed_zalt = parse_zalt_value(val)
            zalt_signal = str(data.get('signal') or data.get('event') or '').strip().lower()
            if parsed_zalt in ('buy', 'sell'):
                if tf in ('5m', '10m', '30m', '12h', '1d', '2d'):
                    m[f'zalt_{tf}'] = parsed_zalt
                    m[f'zalt_{tf}_ts'] = now_ts
                    if tf == '12h':
                        m['zalt_12h_tv_ts'] = now_ts
                        m['zalt_12h_source'] = 'tradingview'
                    elif tf == '2d':
                        m['zalt_2d_tv_ts'] = now_ts
                        m['zalt_2d_source'] = 'tradingview'
                    if zalt_signal in ('trend_flip', 'flip'):
                        m[f'last_zalt_{tf}_signal_ts'] = now_ts
                    logger.info(f"[ZALT {tf.upper()}] {symbol} = {parsed_zalt} signal={zalt_signal or 'state'}")
                    if tf == '2d':
                        evaluate_daily(
                            symbol, price=price, exchange_name=exchange_name,
                            event_id=event_id, source='tv_zalt_2d',
                        )
                    elif tf in ('12h', '1d') and CONFIG.get('ENABLE_SWING', False):
                        evaluate_swing(
                            symbol, price=price, exchange_name=exchange_name,
                            event_id=event_id, source=f"tv_zalt_{tf}",
                        )
                else:
                    logger.info(f"[ZALT] {symbol} tf={tf} ignore: timeframe non utilise")
            else:
                logger.warning(f"[WARN] ZALT valeur invalide pour {symbol}: '{val}'")

        ema200_value = None
        if alert_type == 'ema200' and tf == '1h':
            ema200_raw = get_ema200_raw_value(data, val_raw)
            ema200_value = parse_ema200_value(ema200_raw)
            if ema200_value is None:
                normalized_ema_raw = str(ema200_raw).strip().lower()
                if normalized_ema_raw in {'', 'none', 'null', 'na', 'n/a', 'nan'}:
                    if should_send(symbol, "ema200_missing"):
                        logger.info(f"[INFO] EMA200 absente pour {symbol}: '{normalized_ema_raw}'")
                else:
                    logger.warning(f"[WARN] EMA200 valeur invalide pour {symbol}: '{ema200_raw}'")

        # ========================================================================
        # ========================================================================
        # MISE À JOUR DES ÉTATS (ST AI, relai Tapbit, guards)
        # ========================================================================
        if strat in ['momentum', 'context', 'scalp', 'pulse', 'daily', 'trend2d', 'all']:
            m = MOMENTUM_STATE[symbol]

            if alert_type == 'supertrend' and tf == '4h':
                m['st_4h'] = parse_supertrend_value(val)
                m['st_4h_ts'] = now_ts
                # Relai vers bot Tapbit
                tapbit_url = CONFIG.get('TAPBIT_BOT_URL', '')
                if tapbit_url and symbol in CONFIG['SYMBOLS']:
                    def _relay_4h(sym=symbol, v=val_raw, p=price):
                        try:
                            requests.post(f"{tapbit_url}/webhook", json={
                                'symbol': sym, 'type': 'supertrend', 'tf': '4h',
                                'value': v, 'price': p, 'strategy': 'trend'
                            }, timeout=5)
                        except Exception as e:
                            logger.debug(f"[TAPBIT] Relai 4H échoué {sym}: {e}")
                    threading.Thread(target=_relay_4h, daemon=True).start()

        # ========================================================================
        # STRATEGIES ACTIVES
        # DAILY A : PREP Bias 2D + CTX 4H, puis gestion manuelle.
        # DAILY B : PREP ZALT 2D + CTX 4H, puis entree CTX 30m.
        # RCI 1D / 12H : bonus qualite non bloquants.
        # SWING A/B : RCI 12H bon cote; entree sur nouvel extreme RCI 5m apres CTX 5m.
        # PULSE : RCI 1D bon cote + Bias 1D + CTX 4H, puis nouvelle zone CTX 30m
        # et nouvel extreme RCI 30m; CTX 5m oppose bloque.
        # REVERSAL : PREP CTX 1D + CTX 4H + RCI 4H/1D; entree sur nouveau CTX 1H.
        # RCI CONTEXT : PREP RCI 1D + CTX 4H + RCI 1H; entree sur nouveau CTX 1H.
        # ========================================================================
        if CONFIG.get('ENABLE_DAILY', True) and is_trade_symbol(symbol) and (
            alert_type == 'st_context' and tf in ('30m', '4h')
        ):
            evaluate_daily(
                symbol,
                trigger_dir=None,
                price=price,
                exchange_name=exchange_name,
                event_id=event_id,
                source=f"{alert_type}_{tf}",
            )

        if CONFIG.get('ENABLE_SWING', False) and is_trade_symbol(symbol) and (
            (alert_type == 'st_context' and tf in ('5m', '30m', '1h', '4h'))
            or (alert_type == 'st_context_lt' and tf == '1h')
        ):
            evaluate_swing(
                symbol,
                trigger_dir=None,
                price=price,
                exchange_name=exchange_name,
                event_id=event_id,
                source=f"{alert_type}_{tf}",
            )

        if CONFIG.get('ENABLE_REVERSAL', True) and is_trade_symbol(symbol) and (
            alert_type == 'st_context' and tf in ('1h', '4h', '1d')
        ):
            evaluate_reversal(
                symbol,
                price=price,
                exchange_name=exchange_name,
                event_id=event_id,
                source=f"st_context_{tf}",
            )

        if CONFIG.get('ENABLE_RCI_CONTEXT', False) and is_trade_symbol(symbol) and (
            alert_type == 'st_context' and tf in ('1h', '4h')
        ):
            evaluate_rci_context(
                symbol,
                price=price,
                exchange_name=exchange_name,
                event_id=event_id,
                source=f"st_context_{tf}",
            )

        # PULSE : reevalue PREP/qualite sur les contextes; entree sur RCI 30m.
        if is_pulse_enabled() and is_pulse_symbol(symbol) and (
            alert_type == 'st_context' and tf in ('5m', '4h', '12h')
        ):
            evaluate_pulse_v3(
                symbol,
                trigger_dir=None,
                price=price,
                exchange_name=exchange_name,
                event_id=event_id,
                source=f"{alert_type}_{tf}",
            )


        persist_runtime_state()
        # ━━ Relay vers le Scalping Bot ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
        should_relay_scalp = (
            CONFIG.get('ENABLE_SCALP_RELAY', False)
            and alert_type == 'st_context'
            and (
                tf == '30m'
                or (symbol in SCALP_SYMBOLS and tf in ('5m', '15m'))
                or (symbol in SCALP_SYMBOLS and tf == '3m')
                or (symbol == 'BTC/USDT' and tf in ('5m', '2h'))
            )
        )
        if scalp_url and should_relay_scalp:
            scalp_symbols = get_scalpbot_symbols()
            if symbol in scalp_symbols:
                try:
                    # Payload normalisé — symbole et tf déjà normalisés par le bot principal
                    relay_payload = {
                        'symbol':   symbol,
                        'strategy': 'scalp',
                        'tf':       tf,
                        'type':     alert_type,
                        'value':    val,
                        'price':    price,
                        'event_id': event_id,
                    }
                    sig = str(data.get('signal') or data.get('event') or '').strip().lower()
                    if sig:
                        relay_payload['signal'] = sig
                    try:
                        resp = requests.post(
                            f"{scalp_url}/webhook",
                            json=relay_payload,
                            timeout=6
                        )
                    except requests.exceptions.Timeout:
                        # Un seul retry court : le scalpbot peut avoir un cold start
                        # ou un pic de charge ponctuel, un deuxieme essai suffit souvent.
                        logger.warning(f"[RELAY] {symbol} {tf} timeout, retry...")
                        resp = requests.post(
                            f"{scalp_url}/webhook",
                            json=relay_payload,
                            timeout=6
                        )
                    if 200 <= resp.status_code < 300:
                        try:
                            relay_result = resp.json()
                        except ValueError:
                            relay_result = {}
                        if relay_result.get('status') == 'ignored':
                            logger.warning(f"[RELAY] {symbol} {tf} ignoré par scalpbot: {relay_result.get('reason', 'raison inconnue')}")
                        else:
                            logger.info(f"[RELAY] {symbol} {tf} → scalpbot OK")
                    else:
                        logger.warning(f"[RELAY] scalpbot HTTP {resp.status_code}: {resp.text[:200]}")
                except Exception as e:
                    logger.warning(f"[RELAY] Erreur: {e}")


    except Exception:
        logger.exception("[WEBHOOK] Erreur traitement")

@app.route('/telegram_callback', methods=['POST'])
def telegram_callback():
    tg_secret = os.environ.get('TELEGRAM_WEBHOOK_SECRET', '')
    if tg_secret:
        provided = request.headers.get('X-Telegram-Bot-Api-Secret-Token', '')
        if provided != tg_secret:
            return jsonify({'ok': False}), 403
    """Reçoit les callbacks des boutons inline Telegram."""
    data = request.get_json(silent=True)
    if not data:
        return jsonify({'ok': True}), 200
    try:
        callback      = data.get('callback_query', {})
        callback_id   = callback.get('id')
        callback_data = callback.get('data', '')
        chat_id       = callback.get('message', {}).get('chat', {}).get('id')
        msg_id        = callback.get('message', {}).get('message_id')
        tok = CONFIG.get('TELEGRAM_BOT_TOKEN', '')
        if tok and callback_id:
            requests.post(f"https://api.telegram.org/bot{tok}/answerCallbackQuery",
                         json={"callback_query_id": callback_id}, timeout=5)

        if callback_data.startswith('journal_log:'):
            # Relai vers le Journal Bot
            if not CONFIG.get('ENABLE_JOURNAL_BOT', False):
                logger.info("[JOURNAL] Integration desactivee")
                return jsonify({'ok': True})
            payload_str = callback_data[len('journal_log:'):]
            parts = payload_str.split('|')
            if len(parts) == 4:
                j_symbol, j_strategy, j_direction, j_price_str = parts
                journal_url = CONFIG.get('JOURNAL_BOT_URL', '').rstrip('/')
                user_id_str = str(callback.get('from', {}).get('id', ''))
                if journal_url:
                    def _relay_journal(url, sym, strat, direc, price_s, uid, cid):
                        try:
                            resp = requests.post(
                                f"{url}/log_entry",
                                json={
                                    'symbol':    sym,
                                    'strategy':  strat,
                                    'direction': direc,
                                    'price':     price_s,
                                    'user_id':   uid,
                                    'chat_id':   cid,
                                },
                                timeout=8
                            )
                            logger.info(f"[JOURNAL] Relai log_entry →{resp.status_code}")
                        except Exception as e:
                            logger.error(f"[JOURNAL] Relai erreur: {e}")
                    threading.Thread(
                        target=_relay_journal,
                        args=(journal_url, j_symbol, j_strategy, j_direction,
                              j_price_str, user_id_str, str(chat_id)),
                        daemon=True
                    ).start()
                    # Mettre à jour le bouton pour confirmer le clic
                    if tok and chat_id and msg_id:
                        try:
                            # Reconstruire le keyboard sans le bouton Journal (remplacé)
                            requests.post(
                                f"https://api.telegram.org/bot{tok}/editMessageReplyMarkup",
                                json={"chat_id": chat_id, "message_id": msg_id,
                                      "reply_markup": {"inline_keyboard": [[
                                          {"text": "📓 ✅ Envoyé au journal", "callback_data": "noop"}
                                      ]]}},
                                timeout=5
                            )
                        except Exception:
                            pass
                else:
                    logger.warning("[JOURNAL] JOURNAL_BOT_URL non configuré — callback ignoré")
            else:
                logger.warning(f"[JOURNAL] callback_data mal formé: {payload_str}")

    except Exception as e:
        logger.error(f"[CALLBACK] Erreur: {e}")
    return jsonify({'ok': True}), 200


@app.route('/refresh', methods=['POST'])
def refresh_indicators():
    if not require_admin_secret():
        return jsonify({'error': 'unauthorized'}), 401
    """Relance immédiatement le calcul des indicateurs OKX (ZALT HTF).
    Body optionnel: {"symbol": "BTC/USDT"} pour un seul asset.
    Sans body: relance pour tous les assets.
    """
    data = request.get_json(silent=True) or {}
    symbol_filter = data.get('symbol')

    if symbol_filter:
        symbol = format_tv_symbol(symbol_filter)
        if symbol not in get_tracked_symbols():
            return jsonify({'error': f'{symbol} non dans la watchlist'}), 404
        symbols = [symbol]
    else:
        symbols = list(CONFIG['SYMBOLS'].keys())

    def _run():
        logger.info(f"[REFRESH] Calcul forcé pour {len(symbols)} assets...")
        for sym in symbols:
            try:
                update_indicators_for_symbol(sym)
            except Exception as e:
                logger.error(f"[REFRESH] {sym}: {e}")
        persist_runtime_state()
        logger.info("[REFRESH] Terminé")

    threading.Thread(target=_run, daemon=True).start()
    return jsonify({'status': 'ok', 'message': f'Refresh lancé pour {len(symbols)} assets'}), 200


@app.route('/sync_scalp', methods=['POST'])
def sync_scalp():
    """Rechauffe le scalpbot avec les etats de la strategie SCALP."""
    if not require_admin_secret():
        return jsonify({'error': 'unauthorized'}), 401
    if not CONFIG.get('ENABLE_SCALP_RELAY', False):
        return jsonify({'status': 'disabled', 'reason': 'scalp relay paused'}), 200
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not scalp_url:
        return jsonify({'error': 'SCALP_BOT_URL non defini'}), 400

    scalp_symbols = get_scalpbot_symbols()
    sent, errors = [], []

    with STATE_LOCK:
        state_copy = dict(MOMENTUM_STATE)

    def ctx_to_sync_value(ctx):
        if ctx == 'buy':
            return '-2.0'
        if ctx == 'sell':
            return '2.0'
        return '0'

    for symbol in sorted(scalp_symbols):
        m = state_copy.get(symbol, {})
        symbol_sent = []

        for sync_tf, sync_field, sync_label in (
            ('1h', 'bias_1h', 'bias1h'),
            ('2h', 'bias_2h', 'bias2h'),
            ('4h', 'bias_4h', 'bias4h'),
            ('1d', 'bias_1d', 'bias1d'),
        ):
            value = m.get(sync_field)
            try:
                payload = {
                    'symbol': symbol,
                    'tf': sync_tf,
                    'type': 'bias',
                    'value': value if value in ('buy', 'sell') else 'neutral',
                }
                resp = requests.post(f"{scalp_url}/webhook", json=payload, timeout=5)
                if resp.status_code == 200:
                    symbol_sent.append(sync_label)
                else:
                    errors.append(f"{symbol}: {sync_label.upper()} HTTP {resp.status_code}")
            except Exception as e:
                errors.append(f"{symbol}: {sync_label.upper()} {e}")

        for rci_tf in ('5m', '30m', '1h', '2h', '4h'):
            if rci_tf == '5m' and symbol not in SCALP_SYMBOLS:
                continue
            if rci_tf == '1h' and symbol not in SCALP_SYMBOLS:
                continue
            rci_dir = m.get(f'rci_{rci_tf}_dir')
            rci10 = m.get(f'rci_{rci_tf}_10')
            if rci10 is None:
                continue
            try:
                payload = {
                    'symbol': symbol,
                    'tf': rci_tf,
                    'type': 'rci',
                    'sync': True,
                    'value': rci_dir if rci_dir in ('buy', 'sell') else 'chop',
                    'chop': rci_dir not in ('buy', 'sell'),
                    'rci10': rci10,
                    'rci30': m.get(f'rci_{rci_tf}_30'),
                    'rci50': m.get(f'rci_{rci_tf}_50'),
                }
                resp = requests.post(f"{scalp_url}/webhook", json=payload, timeout=5)
                if resp.status_code == 200:
                    symbol_sent.append(f'rci{rci_tf}')
                else:
                    errors.append(f"{symbol}: RCI{rci_tf.upper()} HTTP {resp.status_code}")
            except Exception as e:
                errors.append(f"{symbol}: RCI{rci_tf.upper()} {e}")

        if symbol in scalp_symbols:
            zalt12h = m.get('zalt_12h')
            try:
                payload = {
                    'symbol': symbol,
                    'strategy': 'scalp',
                    'tf': '12h',
                    'type': 'zalt',
                    'value': zalt12h if zalt12h in ('buy', 'sell') else 'neutral',
                    'price': 0,
                    'event_id': f"sync_scalp_zalt12h_{symbol}_{int(time.time())}",
                }
                resp = requests.post(f"{scalp_url}/webhook", json=payload, timeout=5)
                if resp.status_code == 200:
                    symbol_sent.append('zalt12h')
                else:
                    errors.append(f"{symbol}: ZALT12H HTTP {resp.status_code}")
            except Exception as e:
                errors.append(f"{symbol}: ZALT12H {e}")

        if symbol in SCALP_SYMBOLS:
            zalt2h = m.get('zalt_2h')
            if zalt2h in ('buy', 'sell'):
                try:
                    payload = {
                        'symbol': symbol, 'strategy': 'scalp', 'tf': '2h', 'type': 'zalt',
                        'value': zalt2h, 'sync': True, 'price': 0,
                        'event_id': f"sync_scalp_zalt2h_{symbol}_{int(time.time())}",
                    }
                    resp = requests.post(f"{scalp_url}/webhook", json=payload, timeout=5)
                    if resp.status_code == 200:
                        symbol_sent.append('zalt2h')
                    else:
                        errors.append(f"{symbol}: ZALT2H HTTP {resp.status_code}")
                except Exception as e:
                    errors.append(f"{symbol}: ZALT2H {e}")
            zalt5m = m.get('zalt_5m')
            try:
                payload = {
                    'symbol': symbol, 'strategy': 'scalp', 'tf': '5m', 'type': 'zalt',
                    'value': zalt5m if zalt5m in ('buy', 'sell') else 'neutral',
                    'sync': True, 'price': 0,
                    'event_id': f"sync_scalp_zalt5m_{symbol}_{int(time.time())}",
                }
                resp = requests.post(f"{scalp_url}/webhook", json=payload, timeout=5)
                if resp.status_code == 200:
                    symbol_sent.append('zalt5m')
                else:
                    errors.append(f"{symbol}: ZALT5M HTTP {resp.status_code}")
            except Exception as e:
                errors.append(f"{symbol}: ZALT5M {e}")

        ctx30 = m.get('st_context_30m')
        try:
            payload = {
                'symbol':   symbol,
                'strategy': 'scalp',
                'tf':       '30m',
                'type':     'st_context',
                'value':    ctx_to_sync_value(ctx30),
                'price':    0,
                'event_id': f"sync_scalp_ctx30_{symbol}_{int(time.time())}",
            }
            resp = requests.post(f"{scalp_url}/webhook", json=payload, timeout=5)
            if resp.status_code == 200:
                symbol_sent.append('ctx30m')
            else:
                errors.append(f"{symbol}: CTX30M HTTP {resp.status_code}")
        except Exception as e:
            errors.append(f"{symbol}: CTX30M {e}")

        if symbol in SCALP_SYMBOLS:
            for ctx_tf in ('5m', '15m'):
                ctx_value = m.get(f'st_context_{ctx_tf}')
                try:
                    payload = {
                        'symbol': symbol,
                        'strategy': 'scalp_btc',
                        'tf': ctx_tf,
                        'type': 'st_context',
                        'sync': True,
                        'value': ctx_to_sync_value(ctx_value),
                        'price': 0,
                        'event_id': f"sync_scalp_btc_ctx{ctx_tf}_{symbol}_{int(time.time())}",
                    }
                    resp = requests.post(f"{scalp_url}/webhook", json=payload, timeout=5)
                    if resp.status_code == 200:
                        symbol_sent.append(f'ctx{ctx_tf}')
                    else:
                        errors.append(f"{symbol}: CTX{ctx_tf.upper()} HTTP {resp.status_code}")
                except Exception as e:
                    errors.append(f"{symbol}: CTX{ctx_tf.upper()} {e}")

        if symbol_sent:
            sent.append(f"{symbol}:{','.join(symbol_sent)}")

    logger.info(f"[SYNC_SCALP] Envoye: {len(sent)} assets, erreurs: {len(errors)}")
    return jsonify({'sent': sent, 'errors': errors}), 200


@app.route('/reset_state', methods=['POST'])
def reset_state_all():
    if not require_admin_secret():
        return jsonify({'error': 'unauthorized'}), 401
    """Remet tout le state à zéro."""
    with STATE_LOCK:
        MOMENTUM_STATE.clear()
        LAST_SIGNALS.clear()
        LAST_SIGNAL_EVENTS.clear()
        LAST_WEBHOOK_SIGNAL_TS.clear()
        SCALP_POSITIONS.clear()
    persist_runtime_state()
    logger.info("🔄 State complet remis à zéro")
    return jsonify({'status': 'reset', 'message': 'État complet remis à zéro'}), 200

@app.route('/reset_state/<path:symbol>', methods=['POST'])
def reset_state_symbol(symbol):
    if not require_admin_secret():
        return jsonify({'error': 'unauthorized'}), 401
    """Remet à zéro l'état d'un seul asset. Ex: /reset_state/CVX/USDT"""
    symbol = symbol.upper().replace('-', '/')
    if symbol not in get_tracked_symbols():
        return jsonify({'status': 'error', 'message': f'{symbol} non trouvé dans la watchlist'}), 404
    with STATE_LOCK:
        MOMENTUM_STATE.pop(symbol, None)

        for strat in ['PULSE', 'DAILY_A', 'DAILY_B', 'SWING', 'TREND2D']:
            SCALP_POSITIONS.pop(f'{symbol}_{strat}', None)

        keys_to_remove = [k for k in LAST_SIGNALS if k.startswith(f"{symbol}:")]
        for k in keys_to_remove:
            LAST_SIGNALS.pop(k, None)
            LAST_SIGNAL_EVENTS.pop(k, None)
        signal_keys_to_remove = [k for k in LAST_WEBHOOK_SIGNAL_TS if k.startswith(f"{symbol}|")]
        for k in signal_keys_to_remove:
            LAST_WEBHOOK_SIGNAL_TS.pop(k, None)
    persist_runtime_state()
    logger.info(f"🔄 State remis à zéro pour {symbol}")
    return jsonify({'status': 'reset', 'symbol': symbol, 'message': f'État de {symbol} remis à zéro'}), 200


def fetch_ohlcv_okx(symbol, timeframe, limit=250):
    """Fetch OHLCV depuis l API publique OKX (sans cle API)."""
    try:
        cfg = get_symbol_config(symbol)
        inst_id = cfg.get('okx_inst_id') or symbol.replace('/', '-')
        tf_map = {'3m': '3m', '5m': '5m', '10m': '10m', '15m': '15m', '30m': '30m', '1h': '1H', '2h': '2H', '3h': '3H', '4h': '4H', '6h': '6H', '12h': '12H', '1d': '1D'}
        bar = tf_map.get(timeframe, timeframe.upper())
        url = f'https://www.okx.com/api/v5/market/candles?instId={inst_id}&bar={bar}&limit={min(limit, 300)}'
        resp = requests.get(url, timeout=10)
        data = resp.json()
        if data.get('code') != '0' or not data.get('data'):
            logger.error(f"[OKX] API error {symbol} {timeframe}: {data.get('msg', 'no data')}")
            return None
        rows = [[int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])]
                for r in reversed(data['data'])]
        df = pd.DataFrame(rows, columns=['ts','open','high','low','close','volume'])
        return df
    except Exception as e:
        logger.error(f"[OKX] fetch_ohlcv {symbol} {timeframe}: {e}")
        return None


def fetch_ohlcv_okx_history(symbol, timeframe, limit=600):
    """Recupere plusieurs pages OKX, puis renvoie les bougies dans l'ordre chronologique."""
    try:
        cfg = get_symbol_config(symbol)
        inst_id = cfg.get('okx_inst_id') or symbol.replace('/', '-')
        tf_map = {'1d': '1D'}
        bar = tf_map.get(timeframe, timeframe.upper())
        rows_by_ts = {}
        after = None
        while len(rows_by_ts) < limit:
            page_limit = min(300, limit - len(rows_by_ts))
            url = f'https://www.okx.com/api/v5/market/candles?instId={inst_id}&bar={bar}&limit={page_limit}'
            if after is not None:
                url += f'&after={after}'
            resp = requests.get(url, timeout=10)
            data = resp.json()
            page = data.get('data') or []
            if data.get('code') != '0' or not page:
                logger.error(f"[OKX] API history error {symbol} {timeframe}: {data.get('msg', 'no data')}")
                break
            for row in page:
                ts = int(row[0])
                rows_by_ts[ts] = [ts, float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5])]
            oldest_ts = min(int(row[0]) for row in page)
            if after == oldest_ts or len(page) < page_limit:
                break
            after = oldest_ts
        if not rows_by_ts:
            return None
        rows = [rows_by_ts[ts] for ts in sorted(rows_by_ts)][-limit:]
        return pd.DataFrame(rows, columns=['ts', 'open', 'high', 'low', 'close', 'volume'])
    except Exception as e:
        logger.error(f"[OKX] fetch_ohlcv_history {symbol} {timeframe}: {e}")
        return None


def aggregate_ohlcv_2d(df):
    """Agrege des bougies 1D confirmees en bougies 2D ancrees sur l'epoch UTC."""
    if df is None or df.empty:
        return None
    d = df.sort_values('ts').drop_duplicates('ts').copy()
    d['bucket'] = d['ts'].astype('int64') // (2 * 24 * 60 * 60 * 1000)
    grouped = d.groupby('bucket', sort=True).agg(
        ts=('ts', 'first'),
        open=('open', 'first'),
        high=('high', 'max'),
        low=('low', 'min'),
        close=('close', 'last'),
        volume=('volume', 'sum'),
        candle_count=('ts', 'size'),
    ).reset_index(drop=True)
    grouped = grouped[grouped['candle_count'] == 2].drop(columns='candle_count')
    return grouped.reset_index(drop=True) if not grouped.empty else None


def keep_confirmed_candles(df, timeframe_minutes):
    """Retourne uniquement les bougies dont la cloture est deja passee."""
    if df is None or df.empty:
        return None
    duration_ms = int(timeframe_minutes * 60 * 1000)
    now_ms = int(time.time() * 1000)
    confirmed = df[df['ts'].astype('int64') + duration_ms <= now_ms].copy()
    if confirmed.empty:
        return None
    return confirmed.reset_index(drop=True)


ZALT_HTF_SETTINGS = {
    '5m': {'length': 21, 'mult': 1.0},
    '2h': {'length': 55, 'mult': 1.2},
    '30m': {'length': 34, 'mult': 1.2},
    '12h': {'length': 50, 'mult': 1.15},
    '2d': {'length': 80, 'mult': 1.5},
}


def _rma(series, length):
    return series.ewm(alpha=1 / length, adjust=False).mean()


def calc_zalt_from_ohlcv(df, length=50, mult=1.2):
    if df is None or len(df) < length * 3 + 5:
        return None
    d = df.copy().reset_index(drop=True)
    close = d['close']
    high = d['high']
    low = d['low']
    lag = int((length - 1) // 2)
    src = close + (close - close.shift(lag))
    zlema = src.ewm(span=length, adjust=False).mean()
    prev_close = close.shift(1)
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low - prev_close).abs(),
    ], axis=1).max(axis=1)
    atr = _rma(tr, length)
    vol = atr.rolling(length * 3).max() * mult
    upper = zlema + vol
    lower = zlema - vol

    trend = 0
    trends = []
    for i in range(len(d)):
        c = close.iloc[i]
        if pd.isna(zlema.iloc[i]) or pd.isna(vol.iloc[i]):
            trends.append(trend)
            continue
        prev_c = close.iloc[i - 1] if i else c
        prev_up = upper.iloc[i - 1] if i else upper.iloc[i]
        prev_lo = lower.iloc[i - 1] if i else lower.iloc[i]
        if i and prev_c <= prev_up and c > upper.iloc[i]:
            trend = 1
        elif i and prev_c >= prev_lo and c < lower.iloc[i]:
            trend = -1
        trends.append(trend)

    last = trends[-1]
    prev = trends[-2] if len(trends) > 1 else 0
    if last == 1:
        direction = 'buy'
    elif last == -1:
        direction = 'sell'
    else:
        return None
    flip = (prev <= 0 and last > 0) or (prev >= 0 and last < 0)
    return {'trend': direction, 'flip': flip, 'close': float(close.iloc[-1])}


def calc_rci(closes, length):
    """Equivalent Pine ta.rci(source, length) : correlation de rang de Spearman entre
    le prix et le temps sur une fenetre glissante de `length` barres, mise a l'echelle
    [-100, 100]. Positif = tendance haussiere recente (le plus recent est le plus haut),
    negatif = tendance baissiere. Gere les ex-aequo comme Pine (rang moyen)."""
    if closes is None or len(closes) < length:
        return None
    window = closes.iloc[-length:].reset_index(drop=True)
    price_rank = window.rank(method='average')
    time_rank = pd.Series(range(1, length + 1), dtype=float)
    d2_sum = ((time_rank.values - price_rank.values) ** 2).sum()
    n = length
    rci = (1 - 6 * d2_sum / (n * (n ** 2 - 1))) * 100
    return float(rci)


def calc_rci_multi(df, lengths=(10, 30, 50)):
    """Calcule RCI aux lengths donnes sur un meme DataFrame OHLCV (colonne 'close').
    Retourne {length: valeur_ou_None}."""
    if df is None:
        return {length: None for length in lengths}
    d = df.copy().reset_index(drop=True)
    close = d['close']
    return {length: calc_rci(close, length) for length in lengths}


def classify_rci_zone(rci30, rci50):
    """Classifie une zone RCI30/RCI50 : meme signe = zone claire (buy si positif, sell
    si negatif). Signes opposes ou l'un des deux absent = pas de zone claire (chop).
    Utilise par l'entree scalp secondaire (RCI 30m en zone)."""
    if rci30 is None or rci50 is None:
        return None, True
    is_chop = (rci30 > 0) != (rci50 > 0)
    direction = None if is_chop else ('buy' if rci50 > 0 else 'sell')
    return direction, is_chop


def relay_zalt_30m_to_scalp(symbol, direction, price, is_flip):
    """Relaie vers le scalpbot le ZALT 30m calcule en interne (OKX) — armement Scalp
    porte unique. signal=trend_flip seulement si c'est un vrai flip, sinon simple
    refresh d'etat. Sans ce relais l'armement est mort (deja arrive)."""
    if not CONFIG.get('ENABLE_SCALP_RELAY', False):
        return
    scalp_symbols = get_scalpbot_symbols()
    if symbol not in scalp_symbols:
        return
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not scalp_url:
        return
    relay_payload = {
        'symbol':   symbol,
        'strategy': 'scalp',
        'tf':       '30m',
        'type':     'zalt',
        'value':    direction,
        'price':    price,
        'event_id': f"okx_zalt_30m_{symbol}_{int(time.time())}",
    }
    if is_flip:
        relay_payload['signal'] = 'trend_flip'
    try:
        try:
            resp = requests.post(f"{scalp_url}/webhook", json=relay_payload, timeout=6)
        except requests.exceptions.Timeout:
            logger.warning(f"[RELAY OKX ZALT 30m] {symbol} timeout, retry...")
            resp = requests.post(f"{scalp_url}/webhook", json=relay_payload, timeout=6)
        if 200 <= resp.status_code < 300:
            logger.info(f"[RELAY OKX ZALT 30m] {symbol}={direction} flip={is_flip} → scalpbot OK")
        else:
            logger.warning(f"[RELAY OKX ZALT 30m] scalpbot HTTP {resp.status_code}: {resp.text[:200]}")
    except Exception as e:
        logger.warning(f"[RELAY OKX ZALT 30m] Erreur: {e}")


def relay_zalt_5m_to_scalp(symbol, direction, price, is_flip):
    """Relaie le ZALT 5m 21/1.0 aux cinq actifs de la strategie Scalp."""
    if not CONFIG.get('ENABLE_SCALP_RELAY', False) or symbol not in SCALP_SYMBOLS:
        return
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not scalp_url:
        return
    payload = {
        'symbol': symbol, 'strategy': 'scalp', 'tf': '5m', 'type': 'zalt',
        'value': direction, 'price': price,
        'event_id': f"okx_zalt_5m_{symbol}_{int(time.time())}",
    }
    if is_flip:
        payload['signal'] = 'trend_flip'
    try:
        resp = requests.post(f"{scalp_url}/webhook", json=payload, timeout=6)
        if 200 <= resp.status_code < 300:
            logger.info(f"[RELAY OKX ZALT 5m] {symbol}={direction} flip={is_flip} -> scalpbot OK")
        else:
            logger.warning(f"[RELAY OKX ZALT 5m] scalpbot HTTP {resp.status_code}: {resp.text[:200]}")
    except Exception as e:
        logger.warning(f"[RELAY OKX ZALT 5m] Erreur: {e}")


def update_okx_zalt_5m(symbol):
    """ZALT 5m interne 21/1.0, declencheur de la strategie Scalp."""
    if symbol not in SCALP_SYMBOLS:
        return
    cfg = ZALT_HTF_SETTINGS['5m']
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '5m', limit=200), 5)
    payload = calc_zalt_from_ohlcv(df, length=cfg['length'], mult=cfg['mult'])
    now_ts = time.time()
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        if not payload:
            direction, is_flip, price = None, False, 0.0
        else:
            old = m.get('zalt_5m')
            direction = payload['trend']
            m['zalt_5m'] = direction
            m['zalt_5m_ts'] = now_ts
            is_flip = bool(payload['flip'] and old != direction)
            if is_flip:
                m['last_zalt_5m_signal_ts'] = now_ts
            price = payload['close']
        persist_runtime_state()
    if direction in ('buy', 'sell'):
        relay_zalt_5m_to_scalp(symbol, direction, price, is_flip)


def update_okx_zalt_2h_for_scalp(symbol):
    """Calcule et relaie le biais ZALT 2H de la strategie SCALP."""
    if symbol not in SCALP_SYMBOLS:
        return
    cfg = ZALT_HTF_SETTINGS['2h']
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '2h', limit=250), 120)
    result = calc_zalt_from_ohlcv(df, length=cfg['length'], mult=cfg['mult'])
    if not result:
        return
    direction = result['trend']
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        m['zalt_2h'] = direction
        m['zalt_2h_ts'] = time.time()
        persist_runtime_state()
    if not CONFIG.get('ENABLE_SCALP_RELAY', False):
        return
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not scalp_url:
        return
    payload = {
        'symbol': symbol, 'strategy': 'scalp', 'tf': '2h', 'type': 'zalt',
        'value': direction, 'price': result['close'],
        'event_id': f"okx_zalt_2h_{symbol}_{int(time.time())}",
    }
    try:
        resp = requests.post(f"{scalp_url}/webhook", json=payload, timeout=6)
        if not 200 <= resp.status_code < 300:
            logger.warning(f"[RELAY OKX ZALT 2h] {symbol}: HTTP {resp.status_code}")
    except Exception as e:
        logger.warning(f"[RELAY OKX ZALT 2h] {symbol}: {e}")


def relay_zalt_12h_to_scalp(symbol, direction, price, is_flip):
    """Relaie l'etat ZALT 12H aux 38 actifs traites par le scalpbot."""
    if not CONFIG.get('ENABLE_SCALP_RELAY', False):
        return
    if symbol not in get_scalpbot_symbols():
        return
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not scalp_url:
        return
    relay_payload = {
        'symbol': symbol,
        'strategy': 'scalp',
        'tf': '12h',
        'type': 'zalt',
        'value': direction,
        'price': price,
        'event_id': f"okx_zalt_12h_{symbol}_{int(time.time())}",
    }
    if is_flip:
        relay_payload['signal'] = 'trend_flip'
    try:
        try:
            resp = requests.post(f"{scalp_url}/webhook", json=relay_payload, timeout=6)
        except requests.exceptions.Timeout:
            logger.warning(f"[RELAY OKX ZALT 12H] {symbol} timeout, retry...")
            resp = requests.post(f"{scalp_url}/webhook", json=relay_payload, timeout=6)
        if 200 <= resp.status_code < 300:
            logger.info(f"[RELAY OKX ZALT 12H] {symbol}={direction} flip={is_flip} -> scalpbot OK")
        else:
            logger.warning(f"[RELAY OKX ZALT 12H] scalpbot HTTP {resp.status_code}: {resp.text[:200]}")
    except Exception as e:
        logger.warning(f"[RELAY OKX ZALT 12H] Erreur: {e}")


def update_okx_zalt_htf(symbol):
    """ZALT 30m interne 34/1.2, utilise par le scalpbot."""
    if not is_trade_symbol(symbol):
        return
    cfg = ZALT_HTF_SETTINGS['30m']
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '30m', limit=300), 30)
    payload = calc_zalt_from_ohlcv(df, length=cfg['length'], mult=cfg['mult'])

    now_ts = time.time()
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        if not payload:
            logger.info(f"[ZALT OKX] {symbol} 30m=None")
            direction, is_flip, price = None, False, 0.0
        else:
            old = m.get('zalt_30m')
            m['zalt_30m'] = payload['trend']
            m['zalt_30m_ts'] = now_ts
            is_flip = bool(payload['flip'] and old in ('buy', 'sell', None) and old != payload['trend'])
            if is_flip:
                m['last_zalt_30m_signal_ts'] = now_ts
                logger.info(f"[ZALT OKX] {symbol} 30m={payload['trend']} FLIP")
            else:
                logger.info(f"[ZALT OKX] {symbol} 30m={payload['trend']}")
            direction, price = payload['trend'], payload['close']
        persist_runtime_state()

    if direction in ('buy', 'sell'):
        relay_zalt_30m_to_scalp(symbol, direction, price, is_flip)


def update_okx_zalt_12h(symbol):
    """Fallback ZALT 12H OKX; TradingView reste prioritaire pendant 18 heures."""
    if not is_trade_symbol(symbol):
        return
    with STATE_LOCK:
        init_symbol_states(symbol)
        tv_ts = MOMENTUM_STATE[symbol].get('zalt_12h_tv_ts')
    if is_signal_fresh(tv_ts, 18 * 3600):
        logger.info(f"[ZALT OKX] {symbol} 12h ignore: webhook TradingView prioritaire")
        return
    cfg = ZALT_HTF_SETTINGS['12h']
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '12h', limit=300), 720)
    payload = calc_zalt_from_ohlcv(df, length=cfg['length'], mult=cfg['mult'])

    is_flip = False
    price = 0.0
    now_ts = time.time()
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        if not payload:
            logger.info(f"[ZALT OKX] {symbol} 12h=None")
        else:
            old = m.get('zalt_12h')
            m['zalt_12h'] = payload['trend']
            m['zalt_12h_ts'] = now_ts
            m['zalt_12h_source'] = 'okx_fallback'
            is_flip = bool(payload['flip'] and old in ('buy', 'sell', None) and old != payload['trend'])
            price = payload['close']
            if is_flip:
                m['last_zalt_12h_signal_ts'] = now_ts
                logger.info(f"[ZALT OKX] {symbol} 12h={payload['trend']} FLIP")
            else:
                logger.info(f"[ZALT OKX] {symbol} 12h={payload['trend']}")
        persist_runtime_state()

    if payload and payload.get('trend') in ('buy', 'sell'):
        relay_zalt_12h_to_scalp(symbol, payload['trend'], price, is_flip)
    check_swing(symbol, price=price)


def update_okx_zalt_2d(symbol):
    """Fallback ZALT 2D OKX quand TradingView est silencieux depuis plus de 72 h."""
    if not is_trade_symbol(symbol) or not is_daily_b_symbol(symbol):
        return
    with STATE_LOCK:
        init_symbol_states(symbol)
        tv_ts = MOMENTUM_STATE[symbol].get('zalt_2d_tv_ts')
        last_update = MOMENTUM_STATE[symbol].get('zalt_2d_ts')
    if is_signal_fresh(tv_ts, 72 * 3600):
        logger.info(f"[ZALT OKX] {symbol} 2d ignore: webhook TradingView prioritaire")
        return
    if is_signal_fresh(last_update, 6 * 3600):
        return
    cfg = ZALT_HTF_SETTINGS['2d']
    daily = keep_confirmed_candles(fetch_ohlcv_okx_history(symbol, '1d', limit=600), 24 * 60)
    df = aggregate_ohlcv_2d(daily)
    payload = calc_zalt_from_ohlcv(df, length=cfg['length'], mult=cfg['mult'])
    now_ts = time.time()
    price = 0.0
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        if not payload:
            logger.info(f"[ZALT OKX] {symbol} 2d=None")
        else:
            m['zalt_2d'] = payload['trend']
            m['zalt_2d_ts'] = now_ts
            m['zalt_2d_source'] = 'okx_fallback'
            price = payload['close']
            logger.info(f"[ZALT OKX] {symbol} 2d={payload['trend']} (80/1.5)")
        persist_runtime_state()
    evaluate_daily(
        symbol, price=price,
        exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
        event_id=f"okx_zalt2d_{symbol}_{int(now_ts)}",
        source='okx_zalt_2d',
    )


def calc_bias_okx(df, ema_len=17, sma_len=40):
    """Biais interne calcule sur les closes confirmees.
    EMA17/SMA40 par defaut; les appels 1H, 4H et 12H utilisent EMA21/SMA55.
    Biais binaire: buy si EMA > SMA, sell si EMA < SMA."""
    try:
        close = df['close']
        ema_val = close.ewm(span=ema_len, adjust=False).mean().iloc[-1]
        sma_val = close.rolling(window=sma_len).mean().iloc[-1]
        if ema_val > sma_val:
            return 'buy'
        if ema_val < sma_val:
            return 'sell'
        return None
    except Exception:
        return None


def relay_rci_to_scalp(symbol, tf, rci_values, direction, is_chop, is_extended, price=None):
    """Relaie vers le scalpbot le RCI calcule en interne (OKX) — armement/entree Scalp.
    value=buy/sell/chop selon la classification, champ 'extended' separe (bool) pour ne
    pas perdre l'info de direction meme quand extended=True. Pas de champ 'signal' :
    ce n'est jamais un trigger."""
    if not CONFIG.get('ENABLE_SCALP_RELAY', False):
        return
    scalp_symbols = get_scalpbot_symbols()
    if symbol not in scalp_symbols:
        return
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not scalp_url:
        return
    relay_payload = {
        'symbol': symbol,
        'tf': tf,
        'type': 'rci',
        'value': direction if direction in ('buy', 'sell') else 'chop',
        'chop': bool(is_chop),
        'extended': bool(is_extended),
        'rci10': rci_values.get(10),
        'rci30': rci_values.get(30),
        'rci50': rci_values.get(50),
    }
    if price is not None:
        relay_payload['price'] = price
    try:
        try:
            resp = requests.post(f"{scalp_url}/webhook", json=relay_payload, timeout=6)
        except requests.exceptions.Timeout:
            logger.warning(f"[RELAY OKX RCI {tf}] {symbol} timeout, retry...")
            resp = requests.post(f"{scalp_url}/webhook", json=relay_payload, timeout=6)
        if 200 <= resp.status_code < 300:
            logger.info(f"[RELAY OKX RCI {tf}] {symbol}={relay_payload['value']} chop={is_chop} extended={is_extended} → scalpbot OK")
        else:
            logger.warning(f"[RELAY OKX RCI {tf}] scalpbot HTTP {resp.status_code}: {resp.text[:200]}")
    except Exception as e:
        logger.warning(f"[RELAY OKX RCI {tf}] Erreur: {e}")



def update_okx_rci_5m(symbol):
    """Franchissement du RCI court 5m sur une nouvelle bougie cloturee."""
    if not CONFIG.get('ENABLE_SWING', False) or not is_trade_symbol(symbol):
        return
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '5m', limit=100), 5)
    if df is None or len(df) < 11:
        return
    candle_ts = int(df['ts'].iloc[-1])
    value = calc_rci_multi(df, lengths=(10,))[10]
    if value is None:
        return
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        if m.get('rci_5m_candle_ts') == candle_ts:
            return
        previous_candle_ts = m.get('rci_5m_candle_ts')
        if previous_candle_ts and candle_ts - int(previous_candle_ts) > 5 * 60 * 1000:
            logger.warning(f'[RCI OKX 5M] {symbol}: bougies manquees entre deux calculs')
        previous = m.get('rci_5m_10')
        m['rci_5m_10'] = value
        m['rci_5m_ts'] = time.time()
        m['rci_5m_candle_ts'] = candle_ts
        edge = ('buy' if previous is not None and previous > -75 and value <= -75
                else 'sell' if previous is not None and previous < 75 and value >= 75 else None)
        m['rci_5m_extreme_entry_dir'] = edge
        m['rci_5m_extreme_entry_ts'] = (candle_ts + 5 * 60 * 1000) / 1000 if edge else None
        persist_runtime_state()
    if edge:
        logger.info(f'[RCI OKX 5M] {symbol}: nouvel extreme {edge} rci10={value:.1f}')
        evaluate_swing(symbol, price=float(df['close'].iloc[-1]),
                       event_id=f'okx_rci5m_{symbol}_{candle_ts}', source='okx_rci_5m')


def rci_5m_scheduler():
    logger.info('[RCI OKX 5M] Scheduler demarre')
    while True:
        now = datetime.now(timezone.utc)
        minutes_to_next = 5 - now.minute % 5
        next_bar = (now + timedelta(minutes=minutes_to_next)).replace(second=10, microsecond=0)
        time.sleep(max(1, (next_bar - now).total_seconds()))
        for symbol in sorted(symbol for symbol in CONFIG['SYMBOLS'] if is_trade_symbol(symbol)):
            try:
                update_okx_rci_5m(symbol)
            except Exception as exc:
                logger.error(f'[RCI OKX 5M] {symbol}: {exc}')
            time.sleep(0.2)


def update_okx_rci_30m(symbol):
    """RCI 10/30/50 sur bougies 30m confirmees pour SWING et le scalpbot."""
    if not is_trade_symbol(symbol):
        return
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '30m', limit=100), 30)
    rci_values = calc_rci_multi(df, lengths=(10, 30, 50))
    direction, is_chop = classify_rci_zone(rci_values.get(30), rci_values.get(50))
    price = float(df['close'].iloc[-1]) if df is not None and not df.empty else None
    now_ts = time.time()
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        prev_rci10 = m.get('rci_30m_10')
        current_rci10 = rci_values.get(10)
        extreme_entry_dir = None
        try:
            if prev_rci10 is not None and current_rci10 is not None:
                prev_rci10_f = float(prev_rci10)
                current_rci10_f = float(current_rci10)
                if prev_rci10_f > -75 and current_rci10_f <= -75:
                    extreme_entry_dir = 'buy'
                elif prev_rci10_f < 75 and current_rci10_f >= 75:
                    extreme_entry_dir = 'sell'
        except (TypeError, ValueError):
            extreme_entry_dir = None
        m['rci_30m_10_prev'] = prev_rci10
        m['rci_30m_10'] = rci_values.get(10)
        m['rci_30m_30'] = rci_values.get(30)
        m['rci_30m_50'] = rci_values.get(50)
        m['rci_30m_dir'] = direction
        m['rci_30m_chop'] = is_chop
        m['rci_30m_ts'] = now_ts
        if extreme_entry_dir:
            m['rci_30m_extreme_entry_dir'] = extreme_entry_dir
            m['rci_30m_extreme_entry_ts'] = (int(df['ts'].iloc[-1]) + 30 * 60 * 1000) / 1000
            if (m.get('st_context_30m') == extreme_entry_dir
                    and m.get('swing_ctx30m_zone_start_ts')
                    and now_ts > m['swing_ctx30m_zone_start_ts']):
                m['swing_rci30m_confirm_dir'] = extreme_entry_dir
        persist_runtime_state()
    logger.info(f"[RCI OKX 30m] {symbol} 10={rci_values.get(10)} 30={rci_values.get(30)} 50={rci_values.get(50)} zone={direction or 'chop'}")
    relay_rci_to_scalp(symbol, '30m', rci_values, direction, is_chop, False, price=price)
    if CONFIG.get('ENABLE_SWING', False) and is_trade_symbol(symbol):
        evaluate_swing(
            symbol, price=price or 0.0,
            exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
            event_id=f"okx_rci30m_{symbol}_{int(now_ts)}",
            source='okx_rci_30m',
        )
    if is_pulse_enabled() and is_pulse_symbol(symbol) and extreme_entry_dir:
        evaluate_pulse_v3(
            symbol, price=price or 0.0,
            exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
            event_id=f"okx_pulse_rci30m_{symbol}_{int(now_ts)}",
            source='okx_rci_30m',
        )


def update_okx_rci_2h(symbol):
    """RCI 10/30/50 sur bougies 2H confirmees pour le rapport info et SCALP."""
    if not is_trade_symbol(symbol):
        return
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '2h', limit=100), 120)
    rci_values = calc_rci_multi(df, lengths=(10, 30, 50))
    direction, is_chop = classify_rci_zone(rci_values.get(30), rci_values.get(50))
    price = float(df['close'].iloc[-1]) if df is not None and not df.empty else None
    now_ts = time.time()
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        m['rci_2h_10'] = rci_values.get(10)
        m['rci_2h_30'] = rci_values.get(30)
        m['rci_2h_50'] = rci_values.get(50)
        m['rci_2h_dir'] = direction
        m['rci_2h_chop'] = is_chop
        m['rci_2h_ts'] = now_ts
        persist_runtime_state()
    logger.info(f"[RCI OKX 2h] {symbol} 10={rci_values.get(10)} 30={rci_values.get(30)} 50={rci_values.get(50)} zone={direction or 'chop'}")
    relay_rci_to_scalp(symbol, '2h', rci_values, direction, is_chop, False, price=price)
    if CONFIG.get('ENABLE_SWING', False):
        evaluate_swing(
            symbol, price=price or 0.0,
            exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
            event_id=f"okx_swing_rci2h_{symbol}_{int(now_ts)}",
            source='okx_rci_2h',
        )


def update_okx_rci_quality(symbol, tf, timeframe_minutes):
    """Calcule le RCI 10/30/50 HTF utilise par les filtres de qualite/veto."""
    if not is_trade_symbol(symbol):
        return
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, tf, limit=100), timeframe_minutes)
    rci_values = calc_rci_multi(df, lengths=(10, 30, 50))
    direction, is_chop = classify_rci_zone(rci_values.get(30), rci_values.get(50))
    now_ts = time.time()
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        m[f'rci_{tf}_10'] = rci_values.get(10)
        m[f'rci_{tf}_30'] = rci_values.get(30)
        m[f'rci_{tf}_50'] = rci_values.get(50)
        m[f'rci_{tf}_dir'] = direction
        m[f'rci_{tf}_chop'] = is_chop
        m[f'rci_{tf}_ts'] = now_ts
        persist_runtime_state()
    logger.info(
        f"[RCI OKX {tf.upper()}] {symbol} 10={rci_values.get(10)} "
        f"30={rci_values.get(30)} 50={rci_values.get(50)} zone={direction or 'chop'}"
    )
    if tf == '1h':
        price = float(df['close'].iloc[-1]) if df is not None and not df.empty else 0.0
        if symbol in SCALP_SYMBOLS:
            relay_rci_to_scalp(symbol, tf, rci_values, direction, is_chop, False, price=price)
        evaluate_daily(
            symbol, price=price,
            exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
            event_id=f"okx_rci1h_{symbol}_{int(now_ts)}",
            source='okx_rci_1h',
        )
        if CONFIG.get('ENABLE_SWING', False) and is_trade_symbol(symbol):
            evaluate_swing(
                symbol, price=price,
                exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
                event_id=f"okx_swing_rci1h_{symbol}_{int(now_ts)}",
                source='okx_rci_1h',
            )
        if CONFIG.get('ENABLE_RCI_CONTEXT', False):
            evaluate_rci_context(
                symbol, price=price,
                exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
                event_id=f"okx_rci_context_1h_{symbol}_{int(now_ts)}",
                source='okx_rci_1h',
            )
    elif tf == '4h':
        price = float(df['close'].iloc[-1]) if df is not None and not df.empty else None
        relay_rci_to_scalp(symbol, tf, rci_values, direction, is_chop, False, price=price)
        if CONFIG.get('ENABLE_SWING', False) and is_trade_symbol(symbol):
            evaluate_swing(
                symbol, price=price or 0.0,
                exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
                event_id=f"okx_rci4h_{symbol}_{int(now_ts)}",
                source='okx_rci_4h',
            )
        if CONFIG.get('ENABLE_REVERSAL', True):
            evaluate_reversal(
                symbol, price=price or 0.0,
                exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
                event_id=f"okx_reversal_rci4h_{symbol}_{int(now_ts)}",
                source='okx_rci_4h',
            )
    elif tf == '12h':
        price = float(df['close'].iloc[-1]) if df is not None and not df.empty else 0.0
        evaluate_daily(
            symbol, price=price,
            exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
            event_id=f"okx_daily_rci12h_{symbol}_{int(now_ts)}",
            source='okx_rci_12h',
        )
        if is_pulse_enabled() and is_pulse_symbol(symbol):
            evaluate_pulse_v3(
                symbol, price=price,
                exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
                event_id=f"okx_rci12h_{symbol}_{int(now_ts)}",
                source='okx_rci_12h',
            )
        if CONFIG.get('ENABLE_SWING', False) and is_trade_symbol(symbol):
            evaluate_swing(
                symbol, price=price,
                exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
                event_id=f"okx_swing_rci12h_{symbol}_{int(now_ts)}",
                source='okx_rci_12h',
            )
    elif tf == '1d':
        price = float(df['close'].iloc[-1]) if df is not None and not df.empty else 0.0
        evaluate_daily(
            symbol, price=price,
            exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
            event_id=f"okx_rci1d_{symbol}_{int(now_ts)}",
            source='okx_rci_1d',
        )
        if CONFIG.get('ENABLE_REVERSAL', True):
            evaluate_reversal(
                symbol, price=price,
                exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
                event_id=f"okx_reversal_rci1d_{symbol}_{int(now_ts)}",
                source='okx_rci_1d',
            )
        if is_pulse_enabled() and is_pulse_symbol(symbol):
            evaluate_pulse_v3(
                symbol, price=price,
                exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
                event_id=f"okx_pulse_rci1d_{symbol}_{int(now_ts)}",
                source='okx_rci_1d',
            )
        if CONFIG.get('ENABLE_RCI_CONTEXT', False):
            evaluate_rci_context(
                symbol, price=price,
                exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
                event_id=f"okx_rci_context_1d_{symbol}_{int(now_ts)}",
                source='okx_rci_1d',
            )


def relay_bias_to_scalp(symbol, value, tf, price=None):
    """Relaie un Bias interne vers le scalpbot."""
    if not CONFIG.get('ENABLE_SCALP_RELAY', False):
        return
    scalp_symbols = get_scalpbot_symbols()
    if symbol not in scalp_symbols:
        return
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not scalp_url:
        return
    relay_payload = {
        'symbol': symbol,
        'tf': tf,
        'type': 'bias',
        'value': value if value in ('buy', 'sell') else 'neutral',
    }
    if price is not None:
        relay_payload['price'] = price
    try:
        try:
            resp = requests.post(f"{scalp_url}/webhook", json=relay_payload, timeout=6)
        except requests.exceptions.Timeout:
            logger.warning(f"[RELAY OKX BIAS {tf.upper()}] {symbol} timeout, retry...")
            resp = requests.post(f"{scalp_url}/webhook", json=relay_payload, timeout=6)
        if 200 <= resp.status_code < 300:
            logger.info(f"[RELAY OKX BIAS {tf.upper()}] {symbol}={relay_payload['value']} → scalpbot OK")
        else:
            logger.warning(f"[RELAY OKX BIAS {tf.upper()}] scalpbot HTTP {resp.status_code}: {resp.text[:200]}")
    except Exception as e:
        logger.warning(f"[RELAY OKX BIAS {tf.upper()}] Erreur: {e}")


def relay_zalt_4h_to_scalp(symbol, df):
    """Relaie le ZALT 4H 55/1.2 pour Continuation A/B."""
    if symbol not in SCALP_SYMBOLS or not CONFIG.get('ENABLE_SCALP_RELAY', False):
        return
    payload = calc_zalt_from_ohlcv(df, length=55, mult=1.2)
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not payload or payload['trend'] not in ('buy', 'sell') or not scalp_url:
        return
    try:
        resp = requests.post(f"{scalp_url}/webhook", json={
            'symbol': symbol, 'tf': '4h', 'type': 'zalt',
            'value': payload['trend'], 'price': payload['close'],
            'event_id': f"okx_scalp_zalt_4h_{int(df['ts'].iloc[-1])}",
        }, timeout=6)
        if not 200 <= resp.status_code < 300:
            logger.warning(f"[RELAY OKX ZALT 4H] {symbol} HTTP {resp.status_code}")
    except requests.RequestException as exc:
        logger.warning(f"[RELAY OKX ZALT 4H] {symbol}: {exc}")


def update_okx_bias_2h(symbol):
    """Bias 2H calcule en interne pour les usages scalp."""
    if not is_trade_symbol(symbol):
        return
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '2h', limit=100), 120)
    bias_value = calc_bias_okx(df) if df is not None else None
    now_ts = time.time()
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        m['bias_2h'] = bias_value
        m['bias_2h_ts'] = now_ts
        persist_runtime_state()
    logger.info(f"[BIAS OKX] {symbol} 2h={bias_value}")
    relay_bias_to_scalp(symbol, bias_value, '2h')
def update_okx_bias_htf(symbol):
    """Bias 4H pour Scalp, 12H pour Swing, 1D pour Pulse et 2D pour Daily."""
    if not get_symbol_config(symbol).get('okx_market_data', True):
        # L'actif reste dans les rapports et conserve les valeurs recues de TradingView.
        # On evite seulement les requetes OKX connues comme invalides.
        return
    trade_symbol = is_trade_symbol(symbol)
    df_1h = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '1h', limit=200), 60) if trade_symbol else None
    bias_1h = calc_bias_okx(df_1h, ema_len=17, sma_len=40) if df_1h is not None else None
    df_4h = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '4h', limit=200), 240) if trade_symbol else None
    bias_4h = calc_bias_okx(df_4h, ema_len=21, sma_len=55) if df_4h is not None else None
    bias_12h = None
    if trade_symbol and CONFIG.get('ENABLE_SWING', False):
        df_12h = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '12h', limit=200), 720)
        bias_12h = calc_bias_okx(df_12h, ema_len=21, sma_len=55) if df_12h is not None else None
    df_1d = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '1d', limit=200), 1440)
    bias_1d = calc_bias_okx(df_1d) if df_1d is not None else None
    bias_2d = None
    if trade_symbol and df_1d is not None and len(df_1d) >= 80:
        try:
            df_2d = aggregate_ohlcv_2d(df_1d)
            bias_2d = calc_bias_okx(df_2d)
        except Exception as e:
            logger.error(f"[BIAS OKX] agregation 2D {symbol}: {e}")

    now_ts = time.time()
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        m['bias_1h'] = bias_1h
        m['bias_1h_ts'] = now_ts
        m['bias_4h'] = bias_4h
        m['bias_4h_ts'] = now_ts
        if bias_12h is not None:
            m['bias_12h'] = bias_12h
            m['bias_12h_ts'] = now_ts
        if bias_1d is not None:
            m['bias_1d'] = bias_1d
            m['bias_1d_ts'] = now_ts
        m['bias_2d'] = bias_2d
        m['bias_2d_ts'] = now_ts
        persist_runtime_state()
    logger.info(f"[BIAS OKX] {symbol} 1h={bias_1h} 4h={bias_4h} 12h={bias_12h} 1d={bias_1d} 2d={bias_2d}")
    if not trade_symbol:
        return
    if symbol in SCALP_SYMBOLS:
        relay_bias_to_scalp(symbol, bias_1h, '1h')
    relay_bias_to_scalp(symbol, bias_4h, '4h')
    if df_4h is not None:
        relay_zalt_4h_to_scalp(symbol, df_4h)
    relay_bias_to_scalp(symbol, bias_1d, '1d')
    daily_price = float(df_1d['close'].iloc[-1]) if df_1d is not None and not df_1d.empty else 0.0
    evaluate_daily(
        symbol, price=daily_price,
        exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
        event_id=f"okx_bias2d_{symbol}_{int(now_ts)}",
        source='okx_bias_2d',
    )
    if CONFIG.get('ENABLE_SWING', False) and is_trade_symbol(symbol):
        evaluate_swing(
            symbol, trigger_dir=None, price=daily_price,
            exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
            event_id=f"okx_swing_bias4h_{symbol}_{int(now_ts)}",
            source='okx_bias_4h',
        )
    if is_pulse_symbol(symbol):
        pulse_price = daily_price
        evaluate_pulse_v3(
            symbol,
            trigger_dir=None,
            price=pulse_price,
            exchange_name=get_symbol_config(symbol).get('exchange', 'okx'),
            event_id=f"okx_bias_1d_{symbol}_{int(now_ts)}",
            source='okx_bias_1d',
        )


def _open_strategy_entry(
    symbol, strategy, direction, signal_type, event_id, price, exchange_name,
    detail_lines, cooldown=3600, quality=False,
):
    """Cree une entree unique et envoie l'alerte Telegram correspondante."""
    pos_key = f"{symbol}_{strategy}"
    exp_ctx = 'buy' if direction == 'LONG' else 'sell'
    with STATE_LOCK:
        pos = SCALP_POSITIONS.get(pos_key)
        if pos and pos.get('direction') != direction:
            SCALP_POSITIONS.pop(pos_key, None)
            pos = None
        if pos is not None:
            logger.info(
                f"[{strategy}] Entree ignoree {symbol} {direction}: "
                f"position logique deja ouverte ({pos.get('direction')})"
            )
            return False
        if not should_send(
            symbol, f"{strategy.lower()}_entry_{signal_type}_{exp_ctx}",
            event_id=event_id, cooldown=cooldown,
        ):
            logger.info(
                f"[{strategy}] Entree ignoree {symbol} {direction}: "
                "cooldown actif ou evenement deja traite"
            )
            return False
        SCALP_POSITIONS[pos_key] = {
            'direction': direction, 'entry_count': 1, 'signal_type': signal_type,
            'opened_at': time.time(), 'invalid_since': None,
        }
    emoji = "\U0001f7e2" if direction == 'LONG' else "\U0001f534"
    telegram_channel = 'telegram_alerts'
    strategy_label = strategy.replace('_', ' ')
    alert_kind = 'QUALITE' if quality else 'ENTREE'
    ntfy_enabled = strategy in ('PULSE', 'SWING', 'SWING_B', 'REVERSAL', 'RCI_CONTEXT')
    message = (
        f"{emoji} <b>[{strategy_label} - {alert_kind}]</b> {symbol}\n"
        f"--------------------\nDirection: {direction}\n"
        f"Price: ${format_price(price)}\nExchange: {exchange_name.upper()}\n"
        f"Time: {datetime.now(ZoneInfo('Asia/Shanghai')).strftime('%Y-%m-%d %H:%M (Shanghai)')}\n\n"
        + "\n".join(detail_lines) + "\n" + get_market_context_info()
    )
    if telegram_channel == 'telegram_scalp2h':
        result = send_notification(
            notification_title_from_message(message), message, priority=5, tags=[],
            telegram=True, ntfy=ntfy_enabled, telegram_channel=telegram_channel,
        )
        telegram_ok = bool(result.get(telegram_channel))
    else:
        telegram_ok = send_telegram_with_buttons(
            message,
            journal_symbol=symbol, journal_strategy=strategy,
            journal_direction=direction, journal_price=price,
            telegram_channel=telegram_channel,
            ntfy=ntfy_enabled,
        )
    if not telegram_ok:
        logger.error(f"[{strategy}] Echec envoi Telegram via {telegram_channel}: {symbol} {direction}")
    persist_runtime_state()
    logger.info(f"[{strategy}] Entree {signal_type}: {symbol} {direction}")
    return True


def _refresh_logical_position(symbol, strategy, confluence_valid, grace_seconds, reason):
    """Libere silencieusement une position logique apres une invalidation continue."""
    pos_key = f"{symbol}_{strategy}"
    now_ts = time.time()
    changed = False
    closed = False
    with STATE_LOCK:
        pos = SCALP_POSITIONS.get(pos_key)
        if not pos:
            return False
        if confluence_valid:
            if pos.get('invalid_since') is not None:
                pos['invalid_since'] = None
                changed = True
        else:
            invalid_since = pos.get('invalid_since')
            if invalid_since is None:
                pos['invalid_since'] = now_ts
                changed = True
            elif now_ts - float(invalid_since) >= grace_seconds:
                SCALP_POSITIONS.pop(pos_key, None)
                changed = True
                closed = True
    if changed:
        persist_runtime_state()
    if closed:
        logger.info(
            f"[{strategy}] Etat logique libere: {symbol} apres {grace_seconds // 3600}H "
            f"d'invalidation continue ({reason})"
        )
    return closed


def _trade_direction_to_ctx(direction):
    return 'buy' if direction == 'LONG' else 'sell'


def _state_signal(m, field, max_age):
    value = m.get(field)
    fresh = is_signal_fresh(m.get(f'{field}_ts'), max_age)
    return value, fresh


def _ctx_label(value):
    return (value or 'NEUTRE').upper()



def _zalt_condition(m, tf, exp_ctx):
    max_age = {
        '2d': 5 * 24 * 3600,
        '1d': 3 * 24 * 3600,
        '12h': 24 * 3600,
        '6h': 18 * 3600,
        '4h': 12 * 3600,
        '2h': 6 * 3600,
        '30m': 90 * 60,
        '15m': 45 * 60,
        '10m': 45 * 60,
        '5m': 20 * 60,
        '1m': 5 * 60,
    }.get(tf, 0)
    value, fresh = _state_signal(m, f'zalt_{tf}', max_age)
    return value, fresh, bool(fresh and value == exp_ctx)


def _bias_condition(m, tf, exp_ctx):
    max_age = {
        '30m': 90 * 60, '2h': 6 * 3600, '4h': 12 * 3600,
        '12h': 24 * 3600, '1d': 3 * 24 * 3600, '2d': 5 * 24 * 3600,
    }.get(tf, 0)
    value, fresh = _state_signal(m, f'bias_{tf}', max_age)
    return value, fresh, bool(fresh and value == exp_ctx)


def _rci_extreme_quality(m, tf, exp_ctx):
    """Extreme contrarien: LONG <= -75, SHORT >= +75; usage decide par la strategie."""
    max_age = {'5m': 20 * 60, '30m': 90 * 60, '1h': 3 * 3600, '2h': 6 * 3600, '4h': 12 * 3600, '12h': 24 * 3600, '1d': 3 * 24 * 3600}.get(tf, 0)
    value = m.get(f'rci_{tf}_10')
    fresh = is_signal_fresh(m.get(f'rci_{tf}_ts'), max_age)
    try:
        value = float(value)
    except (TypeError, ValueError):
        value = None
    aligned = bool(
        fresh and value is not None
        and ((exp_ctx == 'buy' and value <= -75) or (exp_ctx == 'sell' and value >= 75))
    )
    return value, fresh, aligned


def _rci_side_ok(m, tf, exp_ctx):
    value, fresh, _ = _rci_extreme_quality(m, tf, exp_ctx)
    return bool(fresh and value is not None and
                ((exp_ctx == 'buy' and value < 0) or (exp_ctx == 'sell' and value > 0)))


def _rci_quality_line(m, tf, exp_ctx):
    value, fresh, aligned = _rci_extreme_quality(m, tf, exp_ctx)
    label = tf.upper()
    if aligned:
        return f"[QUALITE RCI EXTREME] RCI court {label}: {value:.1f} (seuil +/-75)"
    if fresh and value is not None:
        adverse = (exp_ctx == 'buy' and value > 0) or (exp_ctx == 'sell' and value < 0)
        if adverse:
            return f"[AVERTISSEMENT NON BLOQUANT] RCI court {label}: {value:.1f} du mauvais cote de zero"
        return f"[RCI OK - NON EXTREME] RCI court {label}: {value:.1f} (seuil qualite +/-75)"
    return f"[RCI INDISPONIBLE - NON BLOQUANT] RCI court {label}: donnee absente ou perimee"


def _st_context_condition(m, tf, exp_ctx):
    max_age = {'1m': 5 * 60, '3m': 10 * 60, '5m': 20 * 60, '10m': 30 * 60, '15m': 45 * 60, '30m': 90 * 60, '1h': 3 * 3600, '2h': 6 * 3600, '4h': 12 * 3600, '12h': 24 * 3600, '1d': 25 * 3600, '2d': 5 * 24 * 3600}.get(tf, 0)
    value, fresh = _state_signal(m, f'st_context_{tf}', max_age)
    return value, fresh, bool(fresh and value == exp_ctx)


def _swing_lt_1h_ok(m, exp_ctx):
    value, fresh = _state_signal(m, 'st_context_lt_1h', 3 * 3600)
    return bool(fresh and value != exp_ctx)


def _swing_rci_12h_side_ok(m, exp_ctx):
    value = m.get('rci_12h_10')
    if not is_signal_fresh(m.get('rci_12h_ts'), 24 * 3600):
        return False
    try:
        value = float(value)
    except (TypeError, ValueError):
        return False
    return value < 0 if exp_ctx == 'buy' else value > 0


def _st_context_veto(m, tf, exp_ctx):
    """Veto seulement si le contexte est OPPOSE et frais. Neutre/None/perime = on passe (pas de veto)."""
    max_age = {'15m': 45 * 60, '30m': 90 * 60, '2h': 6 * 3600, '4h': 12 * 3600, '12h': 24 * 3600, '2d': 5 * 24 * 3600}.get(tf, 0)
    value, fresh = _state_signal(m, f'st_context_{tf}', max_age)
    opp = 'sell' if exp_ctx == 'buy' else 'buy'
    veto = bool(fresh and value == opp)
    return value, fresh, veto


def evaluate_reversal(symbol, price=0.0, exchange_name=None, event_id=None, source='state_refresh'):
    """REVERSAL: PREP CTX 1D + CTX 4H + RCI 4H/1D; entree sur nouveau CTX 1H."""
    if not CONFIG.get('ENABLE_REVERSAL', True) or not is_trade_symbol(symbol):
        return False
    init_symbol_states(symbol)
    m = MOMENTUM_STATE[symbol]
    exchange_name = exchange_name or get_symbol_config(symbol).get('exchange', 'okx')
    opened = False
    state_changed = False

    with STATE_LOCK:
        pos = SCALP_POSITIONS.get(f"{symbol}_REVERSAL")
    if pos:
        exp = _trade_direction_to_ctx(pos.get('direction'))
        position_valid = (
            _st_context_condition(m, '1d', exp)[2]
            and _st_context_condition(m, '4h', exp)[2]
            and _rci_extreme_quality(m, '4h', exp)[2]
            and _rci_extreme_quality(m, '1d', exp)[2]
        )
        _refresh_logical_position(symbol, 'REVERSAL', position_valid, 4 * 3600, 'confluence Reversal absente')

    for exp_ctx in ('buy', 'sell'):
        direction = 'LONG' if exp_ctx == 'buy' else 'SHORT'
        ctx1d, ctx1d_fresh, ctx1d_ok = _st_context_condition(m, '1d', exp_ctx)
        ctx4h, ctx4h_fresh, ctx4h_ok = _st_context_condition(m, '4h', exp_ctx)
        ctx1h, ctx1h_fresh, ctx1h_ok = _st_context_condition(m, '1h', exp_ctx)
        rci4h, rci4h_fresh, rci4h_ok = _rci_extreme_quality(m, '4h', exp_ctx)
        rci1d, rci1d_fresh, rci1d_ok = _rci_extreme_quality(m, '1d', exp_ctx)
        armed = ctx1d_ok and ctx4h_ok and rci4h_ok and rci1d_ok

        with STATE_LOCK:
            position_open = bool(SCALP_POSITIONS.get(f"{symbol}_REVERSAL"))
            prep_dir = m.get('reversal_prep_dir')
            if armed and prep_dir != exp_ctx:
                m['reversal_prep_dir'] = exp_ctx
                m['reversal_prep_ts'] = time.time()
                state_changed = True
                send_prep = not position_open
            else:
                send_prep = False
            if not armed and prep_dir == exp_ctx:
                m['reversal_prep_dir'] = None
                m['reversal_prep_ts'] = None
                state_changed = True

        entry_ok = armed and ctx1h_ok and source == 'st_context_1h' and not position_open
        if send_prep:
            prep_message = (
                f"<b>[PREP REVERSAL]</b> {symbol}\n"
                "--------------------\n"
                f"Direction: {direction}\n"
                f"Price: ${format_price(price)}\n"
                f"[OK] ST Context 1D: {_ctx_label(ctx1d)}\n"
                f"[OK] ST Context 4H: {_ctx_label(ctx4h)}\n"
                f"[OK] RCI court 4H extreme favorable: {rci4h:.1f}\n"
                f"[OK] RCI court 1D extreme favorable: {rci1d:.1f}\n"
                "[ATTENTE] Nouvelle zone ST Context 1H alignee"
            )
            send_notification(
                notification_title_from_message(prep_message), prep_message,
                priority=5, tags=[], telegram=True, ntfy=True,
                telegram_channel='telegram_alerts',
            )
            logger.info(f"[PREP REVERSAL] {symbol} {direction}")

        (logger.info if VERBOSE_CHECKS or armed or entry_ok else logger.debug)(
            f"[REVERSAL CHECK] {symbol} source={source} dir={direction} "
            f"ctx1d={ctx1d}/{exp_ctx} fresh={ctx1d_fresh} ok={ctx1d_ok} "
            f"ctx4h={ctx4h}/{exp_ctx} fresh={ctx4h_fresh} ok={ctx4h_ok} "
            f"rci4h={rci4h} fresh={rci4h_fresh} ok={rci4h_ok} "
            f"rci1d={rci1d} fresh={rci1d_fresh} ok={rci1d_ok} "
            f"ctx1h={ctx1h}/{exp_ctx} fresh={ctx1h_fresh} ok={ctx1h_ok} "
            f"armed={armed} entry={entry_ok}"
        )
        if entry_ok:
            event_key = event_id or f"reversal_{symbol}_{int(time.time())}_{exp_ctx}"
            detail_lines = [
                "[OK] Entree REVERSAL",
                f"[OK] ST Context 1D: {_ctx_label(ctx1d)}",
                f"[OK] ST Context 4H: {_ctx_label(ctx4h)}",
                f"[OK] RCI court 4H extreme favorable: {rci4h:.1f}",
                f"[OK] RCI court 1D extreme favorable: {rci1d:.1f}",
                f"[TRIGGER] Nouvelle zone ST Context 1H: {_ctx_label(ctx1h)}",
            ]
            opened = _open_strategy_entry(
                symbol, 'REVERSAL', direction,
                'reversal_ctx1d_ctx4h_rci4h_rci1d_ctx1h',
                event_key, price, exchange_name, detail_lines,
                cooldown=14400, quality=True,
            ) or opened
    if state_changed:
        persist_runtime_state()
    return opened


def evaluate_rci_context(symbol, price=0.0, exchange_name=None, event_id=None, source='state_refresh'):
    """RCI CONTEXT: PREP RCI 1D + CTX 4H + RCI 1H; entree sur nouveau CTX 1H."""
    if not CONFIG.get('ENABLE_RCI_CONTEXT', False) or not is_trade_symbol(symbol):
        return False
    init_symbol_states(symbol)
    m = MOMENTUM_STATE[symbol]
    exchange_name = exchange_name or get_symbol_config(symbol).get('exchange', 'okx')
    opened = False
    state_changed = False

    with STATE_LOCK:
        pos = SCALP_POSITIONS.get(f"{symbol}_RCI_CONTEXT")
    if pos:
        exp = _trade_direction_to_ctx(pos.get('direction'))
        position_valid = (
            _rci_extreme_quality(m, '1d', exp)[2]
            and _st_context_condition(m, '4h', exp)[2]
            and _rci_extreme_quality(m, '1h', exp)[2]
        )
        _refresh_logical_position(
            symbol, 'RCI_CONTEXT', position_valid, 2 * 3600,
            'confluence RCI Context absente',
        )

    for exp_ctx in ('buy', 'sell'):
        direction = 'LONG' if exp_ctx == 'buy' else 'SHORT'
        rci1d, rci1d_fresh, rci1d_ok = _rci_extreme_quality(m, '1d', exp_ctx)
        ctx4h, ctx4h_fresh, ctx4h_ok = _st_context_condition(m, '4h', exp_ctx)
        rci1h, rci1h_fresh, rci1h_ok = _rci_extreme_quality(m, '1h', exp_ctx)
        ctx1h, ctx1h_fresh, ctx1h_ok = _st_context_condition(m, '1h', exp_ctx)
        armed = rci1d_ok and ctx4h_ok and rci1h_ok

        with STATE_LOCK:
            position_open = bool(SCALP_POSITIONS.get(f"{symbol}_RCI_CONTEXT"))
            prep_dir = m.get('rci_context_prep_dir')
            if armed and prep_dir != exp_ctx:
                m['rci_context_prep_dir'] = exp_ctx
                m['rci_context_prep_ts'] = time.time()
                state_changed = True
                send_prep = not position_open
            else:
                send_prep = False
            if not armed and prep_dir == exp_ctx:
                m['rci_context_prep_dir'] = None
                m['rci_context_prep_ts'] = None
                state_changed = True

        entry_ok = armed and ctx1h_ok and source == 'st_context_1h' and not position_open
        if send_prep:
            prep_message = (
                f"<b>[PREP RCI CONTEXT]</b> {symbol}\n"
                "--------------------\n"
                f"Direction: {direction}\n"
                f"Price: ${format_price(price)}\n"
                f"[OK] RCI court 1D extreme favorable: {rci1d:.1f}\n"
                f"[OK] ST Context 4H: {_ctx_label(ctx4h)}\n"
                f"[OK] RCI court 1H extreme favorable: {rci1h:.1f}\n"
                "[ATTENTE] Nouvelle zone ST Context 1H alignee"
            )
            send_notification(
                notification_title_from_message(prep_message), prep_message,
                priority=5, tags=[], telegram=True, ntfy=False,
                telegram_channel='telegram_alerts',
            )
            logger.info(f"[PREP RCI CONTEXT] {symbol} {direction}")

        (logger.info if VERBOSE_CHECKS or armed or entry_ok else logger.debug)(
            f"[RCI CONTEXT CHECK] {symbol} source={source} dir={direction} "
            f"rci1d={rci1d} fresh={rci1d_fresh} ok={rci1d_ok} "
            f"ctx4h={ctx4h}/{exp_ctx} fresh={ctx4h_fresh} ok={ctx4h_ok} "
            f"rci1h={rci1h} fresh={rci1h_fresh} ok={rci1h_ok} "
            f"ctx1h={ctx1h}/{exp_ctx} fresh={ctx1h_fresh} ok={ctx1h_ok} "
            f"armed={armed} entry={entry_ok}"
        )
        if entry_ok:
            event_key = event_id or f"rci_context_{symbol}_{int(time.time())}_{exp_ctx}"
            detail_lines = [
                "[OK] Entree RCI CONTEXT",
                f"[OK] RCI court 1D extreme favorable: {rci1d:.1f}",
                f"[OK] ST Context 4H: {_ctx_label(ctx4h)}",
                f"[OK] RCI court 1H extreme favorable: {rci1h:.1f}",
                f"[TRIGGER] Nouvelle zone ST Context 1H: {_ctx_label(ctx1h)}",
            ]
            opened = _open_strategy_entry(
                symbol, 'RCI_CONTEXT', direction,
                'rci1d_ctx4h_rci1h_ctx1h',
                event_key, price, exchange_name, detail_lines,
                cooldown=14400, quality=False,
            ) or opened
    if state_changed:
        persist_runtime_state()
    return opened


def evaluate_daily(symbol, trigger_dir=None, price=0.0, exchange_name=None, event_id=None, source='state_refresh'):
    """DAILY A: PREP manuelle. DAILY B: PREP puis entree CTX 30m."""
    if not CONFIG.get('ENABLE_DAILY', True) or not is_trade_symbol(symbol):
        return False
    init_symbol_states(symbol)
    m = MOMENTUM_STATE[symbol]
    exchange_name = exchange_name or get_symbol_config(symbol).get('exchange', 'okx')
    opened = False
    state_changed = False

    paths = [
        ('A', 'Bias 2D', lambda exp: _bias_condition(m, '2d', exp), True),
        ('B', 'ZALT 2D (80 / 1.5)', lambda exp: _zalt_condition(m, '2d', exp), is_daily_b_symbol(symbol)),
    ]
    for path, foundation_label, foundation_condition, enabled in paths:
        if not enabled:
            continue
        strategy = f'DAILY_{path}'
        with STATE_LOCK:
            current_pos = SCALP_POSITIONS.get(f"{symbol}_{strategy}")
        if current_pos:
            current_ctx = _trade_direction_to_ctx(current_pos.get('direction'))
            position_valid = (
                foundation_condition(current_ctx)[2]
                and _st_context_condition(m, '4h', current_ctx)[2]
            )
            _refresh_logical_position(
                symbol, strategy, position_valid, 4 * 3600,
                f'confluence Daily {path} absente',
            )

        for exp_ctx in ('buy', 'sell'):
            direction = 'LONG' if exp_ctx == 'buy' else 'SHORT'
            foundation, foundation_fresh, foundation_ok = foundation_condition(exp_ctx)
            ctx4h, ctx4h_fresh, ctx4h_ok = _st_context_condition(m, '4h', exp_ctx)
            ctx30m, ctx30m_fresh, ctx30m_ok = _st_context_condition(m, '30m', exp_ctx)
            rci1d, rci1d_fresh, rci1d_ok = _rci_extreme_quality(m, '1d', exp_ctx)
            rci12h, rci12h_fresh, rci12h_ok = _rci_extreme_quality(m, '12h', exp_ctx)
            armed = foundation_ok and ctx4h_ok
            prep_quality = bool(rci1d_ok or rci12h_ok)
            prep_field = f'daily_{path.lower()}_prep_dir'
            prep_ts_field = f'daily_{path.lower()}_prep_ts'
            quality_field = f'daily_{path.lower()}_quality_dir'

            with STATE_LOCK:
                position_open = bool(SCALP_POSITIONS.get(f"{symbol}_{strategy}"))
                prep_dir = m.get(prep_field)
                if armed and prep_dir != exp_ctx:
                    m[prep_field] = exp_ctx
                    m[prep_ts_field] = time.time()
                    state_changed = True
                    send_prep = not position_open
                else:
                    send_prep = False
                quality_dir = m.get(quality_field)
                send_quality = bool(
                    armed and prep_quality and quality_dir != exp_ctx
                    and prep_dir == exp_ctx and not position_open
                )
                if armed and prep_quality:
                    if quality_dir != exp_ctx:
                        m[quality_field] = exp_ctx
                        state_changed = True
                elif quality_dir == exp_ctx:
                    m[quality_field] = None
                    state_changed = True
                if not armed and prep_dir == exp_ctx:
                    m[prep_field] = None
                    m[prep_ts_field] = None
                    m[quality_field] = None
                    state_changed = True

            entry_ok = path == 'B' and armed and ctx30m_ok and not position_open
            if send_prep:
                prep_title = f"[PREP DAILY {path}{' - QUALITE' if prep_quality else ''}]"
                prep_message = (
                    f"<b>{prep_title}</b> {symbol}\n"
                    "--------------------\n"
                    f"Direction: {direction}\n"
                    f"Price: ${format_price(price)}\n"
                    f"[OK] {foundation_label}: {_ctx_label(foundation)}\n"
                    f"[OK] ST Context 4H: {_ctx_label(ctx4h)}\n"
                    + ("[GESTION MANUELLE] Aucun declencheur automatique pour Daily A\n" if path == 'A'
                       else "[ATTENTE] ST Context 30m aligne pour entrer\n")
                    + _rci_quality_line(m, '1d', exp_ctx) + "\n"
                    + _rci_quality_line(m, '12h', exp_ctx)
                )
                send_notification(
                    notification_title_from_message(prep_message), prep_message,
                    priority=5, tags=[], telegram=True,
                    ntfy=bool(path == 'A' and prep_quality),
                    telegram_channel='telegram_alerts',
                )
                logger.info(f"[PREP DAILY {path}] {symbol} {direction}")
            elif send_quality:
                quality_message = (
                    f"<b>[QUALITE DAILY {path}]</b> {symbol}\n"
                    "--------------------\n"
                    f"Direction: {direction}\n"
                    f"Price: ${format_price(price)}\n"
                    f"[OK] {foundation_label}: {_ctx_label(foundation)}\n"
                    f"[OK] ST Context 4H: {_ctx_label(ctx4h)}\n"
                    + _rci_quality_line(m, '1d', exp_ctx) + "\n"
                    + _rci_quality_line(m, '12h', exp_ctx)
                )
                send_notification(
                    notification_title_from_message(quality_message), quality_message,
                    priority=5, tags=[], telegram=True, ntfy=bool(path == 'A'),
                    telegram_channel='telegram_alerts',
                )
                logger.info(f"[QUALITE DAILY {path}] {symbol} {direction}")

            (logger.info if VERBOSE_CHECKS or armed or entry_ok else logger.debug)(
                f"[DAILY {path} CHECK] {symbol} source={source} dir={direction} "
                f"foundation={foundation}/{exp_ctx} fresh={foundation_fresh} ok={foundation_ok} "
                f"ctx4h={ctx4h}/{ctx4h_ok} ctx4h_fresh={ctx4h_fresh} "
                f"rci1d={rci1d} fresh={rci1d_fresh} ok={rci1d_ok} "
                f"rci12h={rci12h} fresh={rci12h_fresh} ok={rci12h_ok} "
                f"ctx30m={ctx30m}/{ctx30m_ok} ctx30m_fresh={ctx30m_fresh} "
                f"armed={armed} entry={entry_ok}"
            )
            if entry_ok:
                event_key = event_id or f"daily_{path.lower()}_{symbol}_{int(time.time())}_{exp_ctx}"
                detail_lines = [
                    f"[OK] Entree DAILY {path}",
                    f"[OK] {foundation_label}: {_ctx_label(foundation)}",
                    f"[OK] ST Context 4H: {_ctx_label(ctx4h)}",
                    f"[TRIGGER] ST Context 30m: {_ctx_label(ctx30m)}",
                    _rci_quality_line(m, '1d', exp_ctx),
                    _rci_quality_line(m, '12h', exp_ctx),
                ]
                opened = _open_strategy_entry(
                    symbol, strategy, direction,
                    f'daily_{path.lower()}_ctx4h_ctx30m',
                    event_key, price, exchange_name, detail_lines,
                    cooldown=14400, quality=bool(rci1d_ok or rci12h_ok),
                ) or opened
    if state_changed:
        persist_runtime_state()
    return opened


def evaluate_swing(symbol, trigger_dir=None, price=0.0, exchange_name=None, event_id=None,
                   source='state_refresh'):
    opened_a = _evaluate_swing_a(symbol, trigger_dir, price, exchange_name, event_id, source)
    opened_b = _evaluate_swing_b(symbol, price, exchange_name, event_id, source)
    return opened_a or opened_b


def _evaluate_swing_b(symbol, price, exchange_name, event_id, source):
    if not CONFIG.get('ENABLE_SWING', False) or not is_trade_symbol(symbol):
        return False
    init_symbol_states(symbol)
    m = MOMENTUM_STATE[symbol]
    exchange_name = exchange_name or get_symbol_config(symbol).get('exchange', 'okx')
    strategy = 'SWING_B'

    def aligned(exp, require_rci12=True):
        return (
            _bias_condition(m, '12h', exp)[2]
            and _zalt_condition(m, '12h', exp)[2]
            and _rci_extreme_quality(m, '4h', exp)[2]
            and _st_context_condition(m, '30m', exp)[2]
            and (not require_rci12 or _rci_side_ok(m, '12h', exp))
        )

    with STATE_LOCK:
        pos = SCALP_POSITIONS.get(f'{symbol}_{strategy}')
    if pos:
        exp = _trade_direction_to_ctx(pos.get('direction'))
        _refresh_logical_position(symbol, strategy, aligned(exp, require_rci12=False), 3600, 'confluence Swing B absente')
        return False
    ready_dir = next((exp for exp in ('buy', 'sell') if aligned(exp)), None)
    rci12h, _, rci12h_quality = _rci_extreme_quality(m, '12h', ready_dir) if ready_dir else (None, False, False)
    quality = bool(rci12h_quality)
    quality_signature = (rci12h_quality,) if ready_dir else None
    with STATE_LOCK:
        previous_dir = m.get('swing_b_v2_prep_dir')
        previous_basis = m.get('swing_b_prep_basis')
        previous_quality_dir = m.get('swing_b_v2_quality_dir')
        previous_quality_signature = m.get('swing_b_v2_quality_signature')
        if isinstance(previous_quality_signature, list):
            previous_quality_signature = tuple(previous_quality_signature)
        prep_changed = ready_dir != previous_dir or (ready_dir and previous_basis != 'bias12h_zalt12h_rci4h_ctx30m')
        if prep_changed:
            m['swing_b_v2_prep_dir'] = ready_dir
            m['swing_b_v2_prep_ts'] = time.time() if ready_dir else None
            m['swing_b_prep_basis'] = 'bias12h_zalt12h_rci4h_ctx30m' if ready_dir else None
        quality_dir = ready_dir if quality else None
        if quality_dir != previous_quality_dir:
            m['swing_b_v2_quality_dir'] = quality_dir
        m['swing_b_v2_quality_signature'] = quality_signature
    if prep_changed or quality_dir != previous_quality_dir or quality_signature != previous_quality_signature:
        persist_runtime_state()
    if ready_dir and prep_changed:
        direction = 'LONG' if ready_dir == 'buy' else 'SHORT'
        prep_message = (
            f"<b>[PREP SWING B{' - QUALITE' if quality else ''}]</b> {symbol}\n"
            "--------------------\n"
            f"Direction: {direction}\n"
            f"Price: ${format_price(price)}\n"
            "[OK] Bias 12H + ZALT 12H + RCI 4H extreme + ST Context 30m alignes; RCI 12H du bon cote\n"
            + (f"[QUALITE] RCI court 12H extreme favorable: {rci12h:.1f}\n" if rci12h_quality else "")
            +
            "[ATTENTE] Nouvel extreme RCI 5m apres ST Context 5m aligne"
        )
        send_notification(
            notification_title_from_message(prep_message), prep_message,
            priority=5, tags=[], telegram=True, ntfy=True,
            telegram_channel='telegram_alerts',
        )
    elif ready_dir and quality and quality_signature != previous_quality_signature:
        direction = 'LONG' if ready_dir == 'buy' else 'SHORT'
        quality_message = (
            f"<b>[QUALITE SWING B]</b> {symbol}\n"
            "--------------------\n"
            f"Direction: {direction}\n"
            + (f"[QUALITE] RCI court 12H extreme favorable: {rci12h:.1f}\n" if rci12h_quality else "")
            +
            "[ATTENTE] Nouvel extreme RCI 5m apres ST Context 5m aligne"
        )
        send_notification(
            notification_title_from_message(quality_message), quality_message,
            priority=5, tags=[], telegram=True, ntfy=True,
            telegram_channel='telegram_alerts',
        )
    exp = m.get('rci_5m_extreme_entry_dir')
    if (source != 'okx_rci_5m' or prep_changed or exp != ready_dir
            or not _st_context_condition(m, '5m', exp)[2]
            or not _rci_extreme_quality(m, '5m', exp)[2]
            or not m.get('st_context_5m_zone_start_ts')
            or not m.get('swing_b_v2_prep_ts')
            or m.get('rci_5m_extreme_entry_ts', 0) <= max(
                m['st_context_5m_zone_start_ts'], m['swing_b_v2_prep_ts'])):
        return False
    direction = 'LONG' if exp == 'buy' else 'SHORT'
    details = [
        '[OK] Bias 12H + ZALT 12H + RCI 4H extreme + ST Context 30m alignes; RCI 12H du bon cote',
        '[TRIGGER] Nouvel extreme RCI 5m apres ST Context 5m aligne',
    ]
    if rci12h_quality:
        details.append(f'[QUALITE] RCI court 12H extreme favorable: {rci12h:.1f}')
    return _open_strategy_entry(
        symbol, strategy, direction, 'swing_bias12h_zalt12h_rci4h_ctx30m_rci5m',
        event_id, price, exchange_name,
        details,
        cooldown=14400,
        quality=quality,
    )


def _evaluate_swing_a(symbol, trigger_dir=None, price=0.0, exchange_name=None, event_id=None, source='state_refresh'):
    """SWING A: PREP ZALT 12H + CTX 1H + RCI 1H extreme; LT 1H non aligne."""
    if not CONFIG.get('ENABLE_SWING', False) or not is_trade_symbol(symbol):
        return False
    init_symbol_states(symbol)
    m = MOMENTUM_STATE[symbol]
    exchange_name = exchange_name or get_symbol_config(symbol).get('exchange', 'okx')

    with STATE_LOCK:
        pos = SCALP_POSITIONS.get(f"{symbol}_SWING")
    if pos:
        exp = _trade_direction_to_ctx(pos.get('direction'))
        position_valid = (
            _zalt_condition(m, '12h', exp)[2]
            and _st_context_condition(m, '1h', exp)[2]
            and _rci_extreme_quality(m, '1h', exp)[2]
            and _swing_lt_1h_ok(m, exp)
        )
        _refresh_logical_position(symbol, 'SWING', position_valid, 3600, 'confluence Swing absente')

    directions = ['buy', 'sell']
    opened = False
    state_changed = False
    for exp_ctx in directions:
        direction = 'LONG' if exp_ctx == 'buy' else 'SHORT'
        ctx1h, ctx1h_fresh, ctx1h_ok = _st_context_condition(m, '1h', exp_ctx)
        ctx30m, ctx30m_fresh, ctx30m_ok = _st_context_condition(m, '30m', exp_ctx)
        ctx5m, ctx5m_fresh, ctx5m_ok = _st_context_condition(m, '5m', exp_ctx)
        zalt12h, zalt12h_fresh, zalt12h_ok = _zalt_condition(m, '12h', exp_ctx)
        lt1h, lt1h_fresh = _state_signal(m, 'st_context_lt_1h', 3 * 3600)
        lt1h_ok = bool(lt1h_fresh and lt1h != exp_ctx)
        rci1h, rci1h_fresh, rci1h_ok = _rci_extreme_quality(m, '1h', exp_ctx)
        rci4h, rci4h_fresh, rci4h_ok = _rci_extreme_quality(m, '4h', exp_ctx)
        ctx4h, ctx4h_fresh, ctx4h_ok = _st_context_condition(m, '4h', exp_ctx)
        rci12h, rci12h_fresh, rci12h_ok = _rci_extreme_quality(m, '12h', exp_ctx)
        rci12h_opposite = _rci_extreme_quality(m, '12h', 'sell' if exp_ctx == 'buy' else 'buy')[2]
        rci12h_warning = bool(
            rci12h_fresh and rci12h is not None
            and ((exp_ctx == 'buy' and 0 < rci12h < 75)
                 or (exp_ctx == 'sell' and -75 < rci12h < 0))
        )
        rci12h_warning_line = (
            f"[ATTENTION] RCI court 12H du mauvais cote de zero: {rci12h:.1f} (non bloquant)"
            if rci12h_warning else None
        )
        rci30m_ok = bool(
            m.get('swing_rci30m_confirm_dir') == exp_ctx
            and _rci_extreme_quality(m, '30m', exp_ctx)[2]
        )
        armed = bool(zalt12h_ok and ctx1h_ok and rci1h_ok and lt1h_ok and _rci_side_ok(m, '12h', exp_ctx))
        swing_quality_ok = bool(ctx4h_ok or rci12h_ok or (lt1h_fresh and lt1h in ('buy', 'sell') and lt1h != exp_ctx))
        swing_quality_signature = '+'.join(
            name for name, enabled in (('ctx4h', ctx4h_ok), ('rci12h', rci12h_ok),
                                       ('lt1h_opposite', lt1h_fresh and lt1h in ('buy', 'sell') and lt1h != exp_ctx)) if enabled
        )

        quality_lines = []
        if ctx4h_ok:
            quality_lines.append(f"[QUALITE] ST Context 4H aligne: {_ctx_label(ctx4h)}")
        if rci12h_ok:
            quality_lines.append(f"[QUALITE] RCI court 12H extreme favorable: {rci12h:.1f}")
        if lt1h_fresh and lt1h in ('buy', 'sell') and lt1h != exp_ctx:
            quality_lines.append('[QUALITE] ST Context LT 1H oppose')
        if rci12h_warning_line:
            quality_lines.append(rci12h_warning_line)

        rci_filter_line = f"[OK] RCI court 1H extreme favorable: {rci1h:.1f}" if rci1h_ok else "[BLOQUE] RCI court 1H extreme favorable requis"

        swing_route_version = 'telegram_alerts_rci5m_v1'
        with STATE_LOCK:
            prep_dir = m.get('swing_prep_dir')
            quality_dir = m.get('swing_quality_dir')
            quality_signature = m.get('swing_quality_signature')
            position_open = bool(SCALP_POSITIONS.get(f"{symbol}_SWING"))
            prep_route_changed = m.get('swing_prep_route') != swing_route_version
            if armed and (prep_dir != exp_ctx or prep_route_changed):
                m['swing_prep_dir'] = exp_ctx
                m['swing_prep_ts'] = time.time()
                m['swing_prep_route'] = swing_route_version
                state_changed = True
                send_prep = not position_open
            else:
                send_prep = False
            quality_route_changed = m.get('swing_quality_route') != swing_route_version
            quality_changed = quality_signature != swing_quality_signature
            send_quality = bool(
                armed and swing_quality_ok
                and (quality_dir != exp_ctx or quality_route_changed or quality_changed)
                and prep_dir == exp_ctx and not send_prep and not position_open
            )
            if armed and swing_quality_ok and (
                quality_dir != exp_ctx or quality_route_changed or quality_changed
            ):
                m['swing_quality_dir'] = exp_ctx
                m['swing_quality_route'] = swing_route_version
                m['swing_quality_signature'] = swing_quality_signature
                state_changed = True
            elif quality_dir == exp_ctx and not (armed and swing_quality_ok):
                m['swing_quality_dir'] = None
                m['swing_quality_route'] = None
                m['swing_quality_signature'] = None
                state_changed = True
            if not armed and prep_dir == exp_ctx:
                m['swing_prep_dir'] = None
                m['swing_prep_ts'] = None
                m['swing_prep_route'] = None
                if m.get('swing_quality_dir') == exp_ctx:
                    m['swing_quality_dir'] = None
                    m['swing_quality_route'] = None
                    m['swing_quality_signature'] = None
                state_changed = True
        entry_ok = bool(
            armed and ctx5m_ok and source == 'okx_rci_5m' and not position_open
            and m.get('rci_5m_extreme_entry_dir') == exp_ctx
            and _rci_extreme_quality(m, '5m', exp_ctx)[2]
            and m.get('st_context_5m_zone_start_ts')
            and m.get('swing_prep_ts')
            and m.get('rci_5m_extreme_entry_ts', 0) > max(
                m['st_context_5m_zone_start_ts'], m['swing_prep_ts'])
        )

        if send_prep:
            prep_level = " - QUALITE" if swing_quality_ok else ""
            prep_quality_lines = ("\n" + "\n".join(quality_lines)) if quality_lines else ""
            prep_message = (
                f"<b>[PREP SWING{prep_level}]</b> {symbol}\n"
                "--------------------\n"
                f"Direction: {direction}\n"
                f"Price: ${format_price(price)}\n"
                f"[OK] ZALT 12H: {_ctx_label(zalt12h)}\n"
                f"[OK] ST Context 1H: {_ctx_label(ctx1h)}\n"
                f"[OK] ST Context LT 1H non aligne: {_ctx_label(lt1h)}\n"
                f"{rci_filter_line}\n"
                "[ATTENTE] Nouvel extreme RCI 5m apres ST Context 5m aligne"
                f"{prep_quality_lines}"
            )
            send_notification(
                notification_title_from_message(prep_message), prep_message,
                priority=5, tags=[], telegram=True, ntfy=True,
                telegram_channel='telegram_alerts',
            )
            logger.info(f"[PREP SWING] {symbol} {direction}")

        if send_quality:
            quality_message = (
                f"<b>[QUALITE SWING]</b> {symbol}\n"
                "--------------------\n"
                f"Direction: {direction}\n"
                f"Price: ${format_price(price)}\n"
                f"[OK] ZALT 12H: {_ctx_label(zalt12h)}\n"
                f"[OK] ST Context 1H: {_ctx_label(ctx1h)}\n"
                f"[OK] ST Context LT 1H non aligne: {_ctx_label(lt1h)}\n"
                f"{rci_filter_line}\n"
                + "\n".join(quality_lines) + "\n"
                "[ATTENTE] Nouvel extreme RCI 5m apres ST Context 5m aligne"
            )
            send_notification(
                notification_title_from_message(quality_message), quality_message,
                priority=5, tags=[], telegram=True, ntfy=True,
                telegram_channel='telegram_alerts',
            )
            logger.info(f"[QUALITE SWING] {symbol} {direction} ctx4h={ctx4h_ok} ctx1h={ctx1h_ok}")

        (logger.info if VERBOSE_CHECKS or armed or entry_ok else logger.debug)(
            f"[SWING CHECK] {symbol} source={source} dir={direction} "
            f"ctx1h={ctx1h}/{exp_ctx} fresh={ctx1h_fresh} ok={ctx1h_ok} "
            f"ctx30m={ctx30m}/{exp_ctx} fresh={ctx30m_fresh} ok={ctx30m_ok} "
            f"ctx5m={ctx5m}/{exp_ctx} fresh={ctx5m_fresh} ok={ctx5m_ok} "
            f"zalt12h={zalt12h}/{exp_ctx} fresh={zalt12h_fresh} ok={zalt12h_ok} "
            f"lt1h={lt1h}/{exp_ctx} fresh={lt1h_fresh} ok={lt1h_ok} "
            f"rci1h={rci1h} fresh={rci1h_fresh} ok={rci1h_ok} "
            f"rci4h={rci4h} fresh={rci4h_fresh} ok={rci4h_ok} "
            f"ctx4h={ctx4h}/{exp_ctx} fresh={ctx4h_fresh} ok={ctx4h_ok} "
            f"rci12h={rci12h} fresh={rci12h_fresh} ok={rci12h_ok} "
            f"opposite_veto={rci12h_opposite} warning={rci12h_warning} "
            f"quality={swing_quality_ok} "
            f"armed={armed} entry={entry_ok}"
        )
        if entry_ok:
            event_key = event_id or f"swing_{symbol}_{int(time.time())}_{exp_ctx}"
            detail_lines = [
                "[OK] Entree SWING",
                f"[OK] ZALT 12H: {_ctx_label(zalt12h)}",
                f"[OK] ST Context 1H: {_ctx_label(ctx1h)}",
                f"[OK] ST Context LT 1H non aligne: {_ctx_label(lt1h)}",
                rci_filter_line,
                f"[TRIGGER] Nouvel extreme RCI 5m apres ST Context 5m: {_ctx_label(ctx5m)}",
                *quality_lines,
            ]
            opened = _open_strategy_entry(
                symbol,
                'SWING',
                direction,
                'swing_zalt12h_ctx1h_rci1h_ctx5m_rci5m',
                event_key,
                price,
                exchange_name,
                detail_lines,
                cooldown=14400,
                quality=swing_quality_ok,
            ) or opened
    if state_changed:
        persist_runtime_state()
    return opened


def evaluate_pulse_v3(symbol, trigger_dir=None, price=0.0, exchange_name=None, event_id=None, source='state_refresh'):
    """PULSE: Bias 1D + RCI 1D bon cote + CTX 4H; entree RCI 30m apres nouvelle zone CTX 30m."""
    if not is_pulse_enabled() or not is_pulse_symbol(symbol):
        return False
    init_symbol_states(symbol)
    m = MOMENTUM_STATE[symbol]
    exchange_name = exchange_name or get_symbol_config(symbol).get('exchange', 'okx')
    with STATE_LOCK:
        pos = SCALP_POSITIONS.get(f"{symbol}_PULSE")
    if pos:
        exp = _trade_direction_to_ctx(pos.get('direction'))
        position_valid = _bias_condition(m, '1d', exp)[2] and _st_context_condition(m, '4h', exp)[2]
        _refresh_logical_position(symbol, 'PULSE', position_valid, 2 * 3600, 'confluence Pulse absente')

    directions = ['buy', 'sell']
    opened = False
    state_changed = False
    for exp_ctx in directions:
        direction = 'LONG' if exp_ctx == 'buy' else 'SHORT'
        ctx5m, ctx5m_fresh, ctx5m_ok = _st_context_condition(m, '5m', exp_ctx)
        ctx30m, ctx30m_fresh, ctx30m_ok = _st_context_condition(m, '30m', exp_ctx)
        ctx4h, ctx4h_fresh, ctx4h_ok = _st_context_condition(m, '4h', exp_ctx)
        ctx12h, ctx12h_fresh, ctx12h_ok = _st_context_condition(m, '12h', exp_ctx)
        bias1d, bias1d_fresh, bias1d_ok = _bias_condition(m, '1d', exp_ctx)
        rci1d, rci1d_fresh, rci1d_ok = _rci_extreme_quality(m, '1d', exp_ctx)
        armed = bias1d_ok and ctx4h_ok and _rci_side_ok(m, '1d', exp_ctx)
        ctx5m_opposed = bool(ctx5m_fresh and ctx5m in ('buy', 'sell') and ctx5m != exp_ctx)
        ctx4h_start = m.get('pulse_ctx4h_zone_start_ts')
        ctx30m_start = m.get('pulse_ctx30m_zone_start_ts')
        new_ctx30m = bool(ctx30m_ok and ctx4h_start and ctx30m_start and ctx30m_start > ctx4h_start)
        entry_ok = bool(
            armed and new_ctx30m and not ctx5m_opposed and source == 'okx_rci_30m'
            and m.get('rci_30m_extreme_entry_dir') == exp_ctx
            and _rci_extreme_quality(m, '30m', exp_ctx)[2]
            and m.get('rci_30m_extreme_entry_ts', 0) > ctx30m_start
        )
        pulse_quality_ok = bool(rci1d_ok)
        pulse_quality_signature = 'rci1d' if rci1d_ok else ''
        with STATE_LOCK:
            pulse_position_open = bool(SCALP_POSITIONS.get(f"{symbol}_PULSE"))
            prep_dir = m.get('pulse_prep_dir')
            quality_dir = m.get('pulse_quality_dir')
            quality_signature = m.get('pulse_quality_signature')
            if armed and (prep_dir != exp_ctx or m.get('pulse_prep_basis') != 'bias1d_rci1dside_ctx4h_rci30m'):
                m['pulse_prep_dir'] = exp_ctx
                m['pulse_prep_ts'] = time.time()
                m['pulse_prep_basis'] = 'bias1d_rci1dside_ctx4h_rci30m'
                state_changed = True
                send_prep = not pulse_position_open
            else:
                send_prep = False
            send_quality = bool(
                armed and pulse_quality_ok and prep_dir == exp_ctx
                and (quality_dir != exp_ctx or quality_signature != pulse_quality_signature)
                and not send_prep and not pulse_position_open
            )
            if armed and pulse_quality_ok and (
                quality_dir != exp_ctx or quality_signature != pulse_quality_signature
            ):
                m['pulse_quality_dir'] = exp_ctx
                m['pulse_quality_signature'] = pulse_quality_signature
                state_changed = True
            elif quality_dir == exp_ctx and not (armed and pulse_quality_ok):
                m['pulse_quality_dir'] = None
                m['pulse_quality_signature'] = None
                state_changed = True
            if not armed and prep_dir == exp_ctx:
                m['pulse_prep_dir'] = None
                m['pulse_prep_ts'] = None
                m['pulse_prep_basis'] = None
                if m.get('pulse_quality_dir') == exp_ctx:
                    m['pulse_quality_dir'] = None
                    m['pulse_quality_signature'] = None
                state_changed = True
        entry_ok = entry_ok and not pulse_position_open and not send_prep

        if send_prep:
            prep_level = " - QUALITE" if pulse_quality_ok else ""
            quality_lines = []
            if rci1d_ok:
                quality_lines.append(f"[QUALITE] RCI court 1D extreme favorable: {rci1d:.1f}")
            quality_text = ("\n" + "\n".join(quality_lines)) if quality_lines else ""
            prep_message = (
                f"<b>[PREP PULSE{prep_level}]</b> {symbol}\n"
                "--------------------\n"
                f"Direction: {direction}\n"
                f"Price: ${format_price(price)}\n"
                f"[OK] Bias 1D: {_ctx_label(bias1d)}\n"
                f"[OK] ST Context 4H: {_ctx_label(ctx4h)}\n"
                f"[OK] RCI 1D du bon cote: {rci1d:.1f}"
                f"{quality_text}\n"
                "[ATTENTE] Nouvelle zone ST Context 30m, puis nouvel extreme RCI 30m"
            )
            send_notification(
                notification_title_from_message(prep_message), prep_message,
                priority=5, tags=[], telegram=True, ntfy=True,
                telegram_channel='telegram_alerts',
            )
            logger.info(f"[PREP PULSE] {symbol} {direction}")
        if send_quality:
            quality_lines = []
            if rci1d_ok:
                quality_lines.append(f"[QUALITE] RCI court 1D extreme favorable: {rci1d:.1f}")
            quality_message = (
                f"<b>[QUALITE PULSE]</b> {symbol}\n"
                "--------------------\n"
                f"Direction: {direction}\n"
                f"Price: ${format_price(price)}\n"
                f"[OK] Bias 1D: {_ctx_label(bias1d)}\n"
                f"[OK] ST Context 4H: {_ctx_label(ctx4h)}\n"
                f"[OK] RCI 1D du bon cote: {rci1d:.1f}\n"
                + "\n".join(quality_lines) + "\n"
                "[ATTENTE] Nouvelle zone ST Context 30m, puis nouvel extreme RCI 30m"
            )
            send_notification(
                notification_title_from_message(quality_message), quality_message,
                priority=5, tags=[], telegram=True, ntfy=True,
                telegram_channel='telegram_alerts',
            )
            logger.info(
                f"[QUALITE PULSE] {symbol} {direction} rci1d={rci1d_ok}"
            )
        (logger.info if VERBOSE_CHECKS or armed or entry_ok else logger.debug)(
            f"[PULSE CHECK] {symbol} source={source} dir={direction} "
            f"bias1d={bias1d}/{exp_ctx} fresh={bias1d_fresh} ok={bias1d_ok} "
            f"ctx5m={ctx5m}/{ctx5m_ok} ctx5m_fresh={ctx5m_fresh} "
            f"ctx30m={ctx30m}/{ctx30m_ok} new={new_ctx30m} "
            f"ctx4h={ctx4h}/{ctx4h_ok} ctx4h_fresh={ctx4h_fresh} "
            f"ctx12h={ctx12h}/{ctx12h_ok} ctx12h_fresh={ctx12h_fresh} "
            f"rci1d={rci1d} fresh={rci1d_fresh} ok={rci1d_ok} "
            f"armed={armed} entry={entry_ok}"
        )

        if entry_ok:
            event_key = event_id or f"pulse_{symbol}_{int(time.time())}_{exp_ctx}"
            detail_lines = [
                "[OK] Entree PULSE",
                f"[OK] Bias 1D: {_ctx_label(bias1d)}",
                f"[OK] ST Context 4H: {_ctx_label(ctx4h)}",
                f"[OK] RCI 1D du bon cote: {rci1d:.1f}",
                f"[OK] Nouvelle zone ST Context 30m: {_ctx_label(ctx30m)}",
                f"[TRIGGER] Nouvel extreme RCI 30m: {m.get('rci_30m_10'):.1f}",
            ]
            if rci1d_ok:
                detail_lines.append(f"[QUALITE] RCI court 1D extreme favorable: {rci1d:.1f}")
            if ctx12h_ok:
                detail_lines.append(f"[FORTE CONFLUENCE] ST Context 12H: {_ctx_label(ctx12h)}")
            elif ctx12h_fresh and ctx12h in ('buy', 'sell'):
                detail_lines.append(f"[AVERTISSEMENT NON BLOQUANT] ST Context 12H: {_ctx_label(ctx12h)} oppose")
            else:
                detail_lines.append("[INFO NON BLOQUANTE] ST Context 12H: neutre, absent ou perime")
            opened = _open_strategy_entry(
                symbol,
                'PULSE',
                direction,
                'pulse_bias1d_rci1d_ctx4h_ctx30m_rci30m',
                event_key,
                price,
                exchange_name,
                detail_lines,
                cooldown=3600,
                quality=pulse_quality_ok,
            ) or opened
    if state_changed:
        persist_runtime_state()
    return opened


def update_indicators_for_symbol(symbol):
    """Calcule les indicateurs internes OKX utilises par Daily/Pulse/Swing/Scalp.
    RCI 10m n'est plus calcule (OKX n'a pas de granularite 10 minutes)."""
    try:
        if not is_trade_symbol(symbol):
            update_okx_bias_htf(symbol)
            return
        update_okx_bias_2h(symbol)
        update_okx_rci_30m(symbol)
        update_okx_rci_quality(symbol, '1h', 60)
        update_okx_rci_2h(symbol)
        update_okx_rci_quality(symbol, '4h', 4 * 60)
        update_okx_rci_quality(symbol, '12h', 12 * 60)
        update_okx_rci_quality(symbol, '1d', 24 * 60)
        update_okx_zalt_htf(symbol)
        update_okx_zalt_2h_for_scalp(symbol)
        update_okx_zalt_12h(symbol)
        update_okx_zalt_2d(symbol)
        update_okx_bias_htf(symbol)
    except Exception as e:
        logger.error(f"[OKX] update_indicators {symbol}: {e}")


def indicators_scheduler():
    """Recalcule tous les indicateurs depuis OKX toutes les 15 minutes."""
    logger.info("[OKX] Scheduler indicateurs démarré (toutes les 15 minutes)")
    # Premier calcul au démarrage après 30s
    time.sleep(30)
    while True:
        logger.info(f"[OKX] Calcul indicateurs pour {len(CONFIG['SYMBOLS'])} assets trade...")
        for symbol in CONFIG['SYMBOLS']:
            update_indicators_for_symbol(symbol)
            time.sleep(0.5)  # rate limit OKX
        update_zalt12h_report()
        persist_runtime_state()
        logger.info("[OKX] Mise a jour indicateurs terminée")
        # Attendre la prochaine bougie 15m
        now = datetime.now(timezone.utc)
        minutes_to_next = 15 - (now.minute % 15)
        next_15m = now + timedelta(minutes=minutes_to_next)
        next_15m = next_15m.replace(second=10, microsecond=0)
        wait = (next_15m - now).total_seconds()
        logger.info(f"[OKX] Prochain calcul dans {int(wait)}s")
        time.sleep(max(60, wait))


def update_okx_zalt_3m_for_scalp(symbol):
    if symbol not in SCALP_SYMBOLS or not CONFIG.get('ENABLE_SCALP_RELAY', False):
        return
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '3m', limit=200), 3)
    payload = calc_zalt_from_ohlcv(df, length=34, mult=1.2)
    if not payload:
        return
    direction = payload['trend']
    with STATE_LOCK:
        init_symbol_states(symbol)
        m = MOMENTUM_STATE[symbol]
        previous = m.get('scalp_zalt_3m')
        m['scalp_zalt_3m'] = direction
        persist_runtime_state()
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not scalp_url or direction not in ('buy', 'sell'):
        return
    relay = {
        'symbol': symbol, 'strategy': 'scalp', 'tf': '3m', 'type': 'zalt',
        'value': direction, 'price': payload['close'],
        'event_id': f"okx_zalt_3m_{symbol}_{int(time.time())}",
    }
    if previous in ('buy', 'sell') and previous != direction and payload['flip']:
        relay['signal'] = 'trend_flip'
    try:
        response = requests.post(f"{scalp_url}/webhook", json=relay, timeout=6)
        if not 200 <= response.status_code < 300:
            logger.warning(f"[RELAY OKX ZALT 3m] HTTP {response.status_code}: {response.text[:200]}")
    except Exception as exc:
        logger.warning(f"[RELAY OKX ZALT 3m] {symbol}: {exc}")


def scalp_zalt_3m_scheduler():
    """Relais ZALT 3m apres chaque cloture de bougie."""
    time.sleep(20)
    while True:
        for symbol in sorted(SCALP_SYMBOLS):
            try:
                update_okx_zalt_3m_for_scalp(symbol)
            except Exception as exc:
                logger.error(f"[SCALP ZALT 3m] {symbol}: {exc}")
            time.sleep(0.3)
        now = datetime.now(timezone.utc)
        minutes_to_next = 3 - (now.minute % 3)
        next_3m = (now + timedelta(minutes=minutes_to_next)).replace(second=10, microsecond=0)
        time.sleep(max(30, (next_3m - now).total_seconds()))


def update_okx_btc_scalp_15m(symbol):
    """Calcule le Bias 15m et le RCI 15m sur bougies cloturees."""
    if symbol not in SCALP_SYMBOLS:
        return
    df = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '15m', limit=250), 15)
    if df is None:
        return
    bias15m = calc_bias_okx(df, ema_len=21, sma_len=55)
    relay_bias_to_scalp(symbol, bias15m, '15m', price=float(df['close'].iloc[-1]))
    rci = calc_rci_multi(df, lengths=(10, 30, 50))
    if rci[10] is not None:
        relay_rci_to_scalp(symbol, '15m', rci, None, False, False, price=float(df['close'].iloc[-1]))
    df_1h = keep_confirmed_candles(fetch_ohlcv_okx(symbol, '1h', limit=250), 60)
    if df_1h is None:
        return
    bias = calc_bias_okx(df_1h, ema_len=21, sma_len=55)
    zalt = calc_zalt_from_ohlcv(df_1h, length=45, mult=1.3)
    if not CONFIG.get('ENABLE_SCALP_RELAY', False):
        return
    scalp_url = normalize_base_url(os.environ.get('SCALP_BOT_URL', ''))
    if not scalp_url:
        return
    signals = []
    if bias in ('buy', 'sell'):
        signals.append(('bias', bias))
    if zalt and zalt['trend'] in ('buy', 'sell'):
        signals.append(('zalt', zalt['trend']))
    for signal_type, value in signals:
        try:
            resp = requests.post(f"{scalp_url}/webhook", json={
                'symbol': symbol, 'tf': '1h', 'type': signal_type,
                'value': value, 'price': float(df_1h['close'].iloc[-1]),
                'event_id': f"okx_scalp_{signal_type}_1h_{int(df_1h['ts'].iloc[-1])}",
            }, timeout=6)
            if not 200 <= resp.status_code < 300:
                logger.warning(f"[BTC SCALP 15m] {signal_type} relais HTTP {resp.status_code}")
        except requests.RequestException as exc:
            logger.warning(f"[BTC SCALP 15m] {signal_type} relais: {exc}")


def scalp_15m_scheduler():
    """Met a jour le Bias et le RCI Scalp apres chaque cloture 15m."""
    logger.info("[OKX] Scheduler Scalp 15m demarre (Bias + RCI)")
    time.sleep(20)
    last_btc_15m_bucket = None
    while True:
        bucket = int(time.time() // (15 * 60))
        if bucket != last_btc_15m_bucket:
            try:
                for symbol in sorted(SCALP_SYMBOLS):
                    try:
                        update_okx_btc_scalp_15m(symbol)
                    except Exception as e:
                        logger.error(f"[SCALP 15m] {symbol}: {e}")
                last_btc_15m_bucket = bucket
            except Exception as e:
                logger.error(f"[BTC SCALP 15m] {e}")
        now = datetime.now(timezone.utc)
        minutes_to_next = 15 - (now.minute % 15)
        next_15m = (now + timedelta(minutes=minutes_to_next)).replace(second=10, microsecond=0)
        time.sleep(max(30, (next_15m - now).total_seconds()))


def startup():
    try:
        logger.info("🚀 Démarrage du bot...")
        init_redis()
        load_runtime_state()
        send_start_notification()

        # Configurer le webhook Telegram pour les boutons inline
        try:
            tok = CONFIG.get('TELEGRAM_BOT_TOKEN', '')
            base_url = os.environ.get('PUBLIC_BASE_URL', '').rstrip('/')
            if tok and base_url:
                if not base_url.startswith(('https://', 'http://')):
                    base_url = f'https://{base_url}'
                wh_url = f'{base_url}/telegram_callback'
                wh_payload = {'url': wh_url}
                tg_secret = os.environ.get('TELEGRAM_WEBHOOK_SECRET', '')
                if tg_secret:
                    wh_payload['secret_token'] = tg_secret
                resp_wh = requests.post(f'https://api.telegram.org/bot{tok}/setWebhook', json=wh_payload, timeout=10)
                telegram_result = resp_wh.json()
                if resp_wh.status_code != 200 or not telegram_result.get('ok'):
                    raise RuntimeError(f"Telegram setWebhook HTTP {resp_wh.status_code}: {resp_wh.text[:200]}")
                logger.info(f'✅ Telegram webhook configuré: {wh_url}')
            elif tok and not base_url:
                logger.warning('⚠️ PUBLIC_BASE_URL non défini — webhook Telegram non configuré')
                logger.warning('⚠️ Le bouton Telegram (journal) ne fonctionnera PAS')
                # Envoyer un avertissement sur Telegram
                send_info('⚠️ <b>Bot démarré sans webhook Telegram.</b>\nLe bouton inline (journal) est désactivé.\nConfigurer PUBLIC_BASE_URL sur Railway.')
        except Exception as e:
            logger.warning(f'⚠️ Telegram webhook setup: {e}')

        indicators_thread = threading.Thread(target=indicators_scheduler, daemon=True)
        indicators_thread.start()

        scalp_15m_thread = threading.Thread(target=scalp_15m_scheduler, daemon=True)
        scalp_15m_thread.start()
        threading.Thread(target=scalp_zalt_3m_scheduler, daemon=True).start()
        threading.Thread(target=rci_5m_scheduler, daemon=True).start()

        signal_watchdog_thread = threading.Thread(target=tv_signal_watchdog, daemon=True)
        signal_watchdog_thread.start()

        scalp_url_check = os.environ.get('SCALP_BOT_URL', '')
        if not CONFIG.get('ENABLE_SCALP_RELAY', False):
            logger.info('Relay scalpbot en pause — strategie scalp en retravail')
        elif not scalp_url_check:
            logger.warning('⚠️ SCALP_BOT_URL non défini — relay scalpbot désactivé')
        else:
            logger.info(f'✅ Relay scalpbot activé →{scalp_url_check}')
        logger.info("⏰ Schedulers démarrés (indicateurs OKX + watchdog TradingView détaillé)")
    except Exception as e:
        logger.error(f"❌ Erreur au démarrage: {e}")

# Démarrer les schedulers seulement dans le worker principal
if os.environ.get('ENABLE_SCHEDULERS', '1') == '1':
    startup_thread = threading.Thread(target=startup, daemon=True)
    startup_thread.start()

if __name__ == '__main__':
    logger.info(f"✅ Bot démarré sur {CONFIG['WEBHOOK_HOST']}:{CONFIG['WEBHOOK_PORT']}")
    app.run(host=CONFIG['WEBHOOK_HOST'], port=CONFIG['WEBHOOK_PORT'], debug=False)
