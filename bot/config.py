import json
import os
from pathlib import Path

DATA_DIR = Path(os.environ.get('DATA_DIR', '/data'))
STATE_FILE = DATA_DIR / 'paper-state.json'
CONFIG_FILE = DATA_DIR / 'config.json'

DEFAULTS = {
    'paperEquityUsd': 1000.0,
    'symbols': ['BTC-USD', 'ETH-USD', 'SOL-USD'],
    'autoSelect': True,
    'autoSelectCryptoOnly': True,
    'maxSymbols': 5,
    'scanIntervalSec': 600,
    'scannerMinVolume24hUsd': 25000.0,
    'scannerMaxRegimeVol': 35.0,

    'makerEnabled': True,
    'mmOrderUsd': 50.0,
    'mmSpreadBps': 16.0,
    'mmVolatilityBps': 4.0,
    'mmParticipation': 0.25,
    'mmMaxInventoryUsd': 50.0,
    'mmRequoteSec': 2.0,
    'mmImbalanceBps': 6.0,
    'mmInventorySkewBps': 9.0,
    'mmReduceInventoryPct': 70.0,
    'mmDirectionalBiasBps': 4.0,
    'mmJoinTouch': False,
    'cheapMode': True,
    'mmMinNetEdgeBps': 2.0,
    'mmToxicityBps': 8.0,
    'mmToxicityMinFills': 6.0,
    'mmSymbolCooldownMin': 30.0,
    'mmInventoryEscalationMin': 10.0,

    'dnEnabled': True,
    'dnOrderUsd': 50.0,
    'dnMaxPairs': 2,
    'dnMinCarryAprPct': 60.0,
    'dnExitAprPct': 8.0,
    'dnTakeProfitPct': 1.0,
    'dnStopLossPct': 2.5,
    'dnMaxHoldHours': 36.0,
    'dnExpectedHoldHours': 24.0,
    'dnCooldownMin': 20.0,
    'dnMinVolume24hUsd': 100000.0,
    'dnCryptoOnly': True,

    'makerFeeBps': 0.0,
    'takerFeeBps': 3.5,
    'slippageBps': 2.0,
    'dailyVolumeTargetUsd': 2500.0,
    'paceEnabled': False,
    'paceOrderUsd': 50.0,
    'paceHoldSec': 60.0,
    'paceCooldownSec': 45.0,
    'paceMaxLossUsd': 0.35,
    'maxRoundTripsPerHour': 6.0,
    'directionalSignals': True,

    'maxGrossUsd': 200.0,
    'maxPerSymbolUsd': 75.0,
    'maxDailyLossPct': 3.0,
    'maxDrawdownPct': 8.0,
    'atrStopMultiple': 1.5,
    'maxAtrPct': 2.0,
    'maxVolatilityBps': 70.0,
    'volatilityLookbackSec': 120.0,
    'newsGuardEnabled': True,
    'newsBeforeMin': 20.0,
    'newsAfterMin': 10.0,
    'newsUsdOnly': True,
    'emergencyErrorCount': 3.0,
    'closeOnRisk': True,
    'enabled': True,
    'oneWayMode': True,

    'liveTradingEnabled': False,
    'liveMakerEntry': True,
    'liveMakerWaitSec': 25.0,
    'liveTakerFallback': False,
    'liveCloseMarket': False,
    'liveCloseFallback': True,
    'liveLeverage': 1.0,
    'liveMaxOrderUsd': 50.0,
    'liveMmEnabled': False,
    'liveMmOrderUsd': 25.0,
    'liveSpreadMinLegUsd': 20.0,
    'liveSpreadMaxLegUsd': 30.0,
    'liveMmMaxInventoryUsd': 50.0,
    'liveMmMaxSymbols': 1,
    'liveMmRequoteSec': 8.0,
    'liveMmHardStopEnabled': True,
    'liveMmHardStopAtrMult': 4.0,
    'liveMmHardStopMinPct': 3.0,
    'liveMmHardStopMaxPct': 8.0,
    'liveMmHardStopSlippageBps': 80.0,
    'liveMmHardStopReplaceBps': 100.0,
    'liveMmSoftLossAtrMult': 1.2,
    'liveMmSoftLossFallbackPct': 0.8,
    'liveMmSoftLossMinUsd': 0.08,
    'liveMmSoftExitAfterMin': 8.0,
    'liveSpreadMode': 'current',
    'liveSpreadMinScoreDiff': 0.55,
    'liveSpreadProfitBps': 12.0,
    'liveSpreadTakeProfitUsd': 2.0,
    'liveSpreadExitBufferUsd': 0.15,
    'liveSpreadMaxLossUsd': 5.0,
    'liveSpreadMaxHoldHours': 4.0,
    'liveSpreadTimeStopMinProfitUsd': 0.5,
    'liveSpreadVolCooldownMin': 20.0,
    'liveSpreadDivergenceBps': 35.0,
    'liveSpreadExtremeDivergenceBps': 80.0,
    'liveSpreadThinDepthMult': 2.0,
    'liveSpreadEmergencySlippageBps': 35.0,
    'liveSpreadWickConfirmSec': 8.0,
    'liveSpreadExtremeWickConfirmSec': 4.0,
    'liveSpreadWickWorsenUsd': 1.0,
    'liveSpreadEmergencyLadderSec': 5.0,
    'liveSpreadMinEntryDepthMult': 1.5,
    'liveSpreadMaxEntrySpreadBps': 20.0,
    'liveVolatilityLeverageEnabled': True,
    'liveLeverageRestoreSec': 600.0,
    'liveSpreadTfWeight': 1.5,
    'liveSpreadEntryTimeoutSec': 120.0,
    'liveSpreadPassiveExitSec': 90.0,
    'liveSpreadLegCloseGraceSec': 4.0,
    'liveSpreadLegRepriceSec': 3.0,
    'liveSpreadBreakevenArmLossUsd': 2.0,
    'liveSpreadProfitRetrySec': 60.0,
    'liveSpreadCloseRiskBps': 3.0,
    'liveSpreadConcurrentCloseEnabled': True,
    'liveSpreadConcurrentCloseSlippageBps': 8.0,
    'liveSpreadConcurrentCloseRiskBps': 2.0,
    'liveSpreadHedgeSlippageBps': 60.0,
    'liveSpreadCooldownMin': 10.0,
    'liveSpreadVolWeight': False,
    'liveSpreadMaxPairs': 1.0,
    'liveSpreadMaxCryptoPairs': 3.0,
    'liveSpreadMaxTradFiPairs': 1.0,
    'liveCryptoPairs': ['BTC-USD/ETH-USD', 'BTC-USD/SOL-USD', 'ETH-USD/SOL-USD', 'BTC-USD/XRP-USD', 'SOL-USD/XRP-USD', 'SOL-USD/HYPE-USD', 'ETH-USD/HYPE-USD', 'ZEC-USD/NEAR-USD'],
    'liveStockPairs': ['MU-USD/SKHYNIX-USD', 'SNDK-USD/MU-USD', 'QQQ-USD/US500-USD', 'QQQ-USD/META-USD'],
    'liveSpreadUseTradFi': True,
    'liveSpreadPreferTradFi': True,
    'liveSpreadCheapestHedge': True,
    'tradFiTakerFeeBps': 1.5,
    'liveSpreadMinCorrelation': 0.55,
    'liveSpreadZScoreEntry': 1.20,
    'liveSpreadMinMeanReversion': 0.12,
    'liveSpreadMaxVolRatio': 3.0,
    'liveSpreadCorrelationWeight': 1.0,
    'liveSpreadTradFiScanBonus': 6.0,
    'liveDynamicSizing': True,
    'liveSpreadMinExpectedNetUsd': 0.0,
}


PAIR_LIST_KEYS = ('liveCryptoPairs', 'liveStockPairs')


def canonical_pair(value):
    text = str(value or '').upper().strip().replace(' ', '')
    if '/' not in text:
        return None
    left, right = [x.strip() for x in text.split('/', 1)]
    if not left or not right or left == right:
        return None
    if not left.endswith('-USD'):
        left += '-USD'
    if not right.endswith('-USD'):
        right += '-USD'
    return left + '/' + right


def clean_pair_list(value):
    if isinstance(value, str):
        import re
        raw = [x for x in re.split(r'[\n,;]+', value) if x.strip()]
    elif isinstance(value, list):
        raw = value
    else:
        return []
    out = []
    for item in raw:
        pair = canonical_pair(item)
        if pair and pair not in out:
            out.append(pair)
    return out[:40]


NUMERIC_KEYS = {k for k, v in DEFAULTS.items() if isinstance(v, (int, float)) and not isinstance(v, bool)}
BOOL_KEYS = {k for k, v in DEFAULTS.items() if isinstance(v, bool)}


def load_config():
    cfg = dict(DEFAULTS)
    raw = {}
    try:
        if CONFIG_FILE.exists():
            loaded = json.loads(CONFIG_FILE.read_text())
            if isinstance(loaded, dict):
                raw = loaded
                cfg.update(raw)
    except Exception:
        pass
    # Fully remove retired spread-holding keys even when present in old config files.
    for obsolete in ('liveSpreadMinHoldMin', 'liveSpreadMaxHoldMin', 'liveSpreadTimeStopLossToleranceUsd'):
        raw.pop(obsolete, None)
        cfg.pop(obsolete, None)
    # Migrate the former fixed pair size into a natural +/-20% random range.
    # Existing installations therefore keep approximately the sizing the user chose,
    # while new installs default to a small $20-$30 range.
    if 'liveSpreadMinLegUsd' not in raw or 'liveSpreadMaxLegUsd' not in raw:
        try:
            center = float(cfg.get('liveMmOrderUsd') or 25.0)
        except Exception:
            center = 25.0
        center = max(1.0, center)
        cfg['liveSpreadMinLegUsd'] = round(center * 0.8, 2)
        cfg['liveSpreadMaxLegUsd'] = round(center * 1.2, 2)
    try:
        if (float(raw.get('liveMmHardStopAtrMult', 0) or 0) == 2.5
                and float(raw.get('liveMmHardStopMinPct', 0) or 0) == 1.5
                and float(raw.get('liveMmHardStopMaxPct', 0) or 0) == 4.0):
            cfg['liveMmHardStopAtrMult'] = 4.0
            cfg['liveMmHardStopMinPct'] = 3.0
            cfg['liveMmHardStopMaxPct'] = 8.0
    except Exception:
        pass
    cfg['symbols'] = [str(s).upper() for s in cfg.get('symbols', []) if str(s).strip()]
    return cfg


def clean_patch(patch):
    out = {}
    for k, v in (patch or {}).items():
        if k not in DEFAULTS:
            continue
        if k in BOOL_KEYS:
            out[k] = bool(v)
        elif k in NUMERIC_KEYS:
            try:
                out[k] = float(v)
            except Exception:
                continue
        elif k in PAIR_LIST_KEYS:
            out[k] = clean_pair_list(v)
        elif k == 'symbols':
            if isinstance(v, str):
                v = [x.strip() for x in v.split(',')]
            if isinstance(v, list):
                out[k] = [str(x).upper().strip() for x in v if str(x).strip()][:12]
        elif k == 'liveSpreadMode':
            mode = str(v or '').strip().lower()
            if mode in ('current', 'quality', 'volume'):
                out[k] = 'volume' if mode == 'volume' else 'current'
        elif k in ('autoSelect', 'makerEnabled', 'dnEnabled', 'closeOnRisk', 'enabled'):
            out[k] = bool(v)
    positive = ['paperEquityUsd','maxSymbols','scanIntervalSec','scannerMinVolume24hUsd','scannerMaxRegimeVol','mmOrderUsd','mmSpreadBps','mmVolatilityBps','mmParticipation','mmMaxInventoryUsd','mmRequoteSec','mmImbalanceBps','mmInventorySkewBps','mmReduceInventoryPct','mmDirectionalBiasBps','dnOrderUsd','dnMaxPairs','dnMinCarryAprPct','dnExitAprPct','dnTakeProfitPct','dnStopLossPct','dnMaxHoldHours','dnExpectedHoldHours','dnCooldownMin','dnMinVolume24hUsd','takerFeeBps','slippageBps','dailyVolumeTargetUsd','paceOrderUsd','paceHoldSec','paceCooldownSec','paceMaxLossUsd','maxRoundTripsPerHour','liveMakerWaitSec','liveLeverage','liveMaxOrderUsd','maxGrossUsd','maxPerSymbolUsd','maxDailyLossPct','maxDrawdownPct','atrStopMultiple','maxAtrPct','maxVolatilityBps','volatilityLookbackSec','newsBeforeMin','newsAfterMin','emergencyErrorCount','mmMinNetEdgeBps','mmToxicityBps','mmToxicityMinFills','mmSymbolCooldownMin','mmInventoryEscalationMin','liveMmOrderUsd','liveSpreadMinLegUsd','liveSpreadMaxLegUsd','liveMmMaxInventoryUsd','liveMmMaxSymbols','liveMmRequoteSec','liveMmHardStopAtrMult','liveMmHardStopMinPct','liveMmHardStopMaxPct','liveMmHardStopSlippageBps','liveMmSoftLossAtrMult','liveMmSoftLossFallbackPct','liveMmSoftLossMinUsd','liveMmSoftExitAfterMin','liveSpreadMinScoreDiff','liveSpreadProfitBps','liveSpreadTakeProfitUsd','liveSpreadExitBufferUsd','liveSpreadMaxLossUsd','liveSpreadTfWeight','liveSpreadEntryTimeoutSec','liveSpreadPassiveExitSec','liveSpreadHedgeSlippageBps','liveSpreadEmergencySlippageBps','liveSpreadWickConfirmSec','liveSpreadExtremeWickConfirmSec','liveSpreadWickWorsenUsd','liveSpreadEmergencyLadderSec','liveSpreadMinEntryDepthMult','liveSpreadMaxEntrySpreadBps','liveSpreadCooldownMin','liveSpreadMaxHoldHours','liveSpreadTimeStopMinProfitUsd','liveSpreadCloseRiskBps','liveSpreadConcurrentCloseSlippageBps','liveSpreadConcurrentCloseRiskBps','liveSpreadVolCooldownMin','liveSpreadDivergenceBps','liveSpreadExtremeDivergenceBps','liveSpreadThinDepthMult','liveSpreadMaxPairs','liveSpreadMaxCryptoPairs','liveSpreadMaxTradFiPairs','tradFiTakerFeeBps','liveSpreadMinCorrelation','liveSpreadZScoreEntry','liveSpreadMinMeanReversion','liveSpreadMaxVolRatio','liveSpreadCorrelationWeight','liveSpreadTradFiScanBonus','liveSpreadMinExpectedNetUsd']
    for k in positive:
        if k in out and out[k] < 0:
            out.pop(k, None)
    if 'mmParticipation' in out:
        out['mmParticipation'] = max(0.01, min(1.0, out['mmParticipation']))
    if 'makerFeeBps' in out:
        out['makerFeeBps'] = max(-100.0, min(100.0, out['makerFeeBps']))
    if 'maxSymbols' in out:
        out['maxSymbols'] = int(max(1, min(8, out['maxSymbols'])))
    if 'liveSpreadMaxPairs' in out:
        out['liveSpreadMaxPairs'] = int(max(1, min(5, out['liveSpreadMaxPairs'])))
    if 'liveSpreadMaxCryptoPairs' in out:
        out['liveSpreadMaxCryptoPairs'] = int(max(0, min(4, out['liveSpreadMaxCryptoPairs'])))
    if 'liveSpreadMaxTradFiPairs' in out:
        out['liveSpreadMaxTradFiPairs'] = int(max(0, min(2, out['liveSpreadMaxTradFiPairs'])))
    if 'dnMaxPairs' in out:
        out['dnMaxPairs'] = int(max(1, min(5, out['dnMaxPairs'])))
    if 'liveLeverage' in out:
        out['liveLeverage'] = max(1.0, min(20.0, out['liveLeverage']))
    if 'liveSpreadMinCorrelation' in out:
        out['liveSpreadMinCorrelation'] = max(0.0, min(0.95, out['liveSpreadMinCorrelation']))
    if 'liveMmMaxSymbols' in out:
        out['liveMmMaxSymbols'] = int(max(1, min(3, out['liveMmMaxSymbols'])))
    if 'liveMmOrderUsd' in out and 'liveMaxOrderUsd' not in out:
        # Keep the legacy hard order cap synchronized with the simplified pair-size control.
        out['liveMaxOrderUsd'] = out['liveMmOrderUsd']
    return out


def save_config(cfg):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    tmp = CONFIG_FILE.with_suffix('.tmp')
    tmp.write_text(json.dumps(cfg, indent=2, sort_keys=True))
    tmp.replace(CONFIG_FILE)
