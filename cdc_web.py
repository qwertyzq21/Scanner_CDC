"""
CDC ActionZone V3 - Web Dashboard
==================================
Run:  python cdc_web.py
Then open:  http://localhost:5000
"""

import threading, uuid, time, json, sys, os
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

_BASE_DIR      = os.path.dirname(os.path.abspath(__file__))
PORTFOLIO_FILE = os.path.join(_BASE_DIR, "portfolio.json")
WATCHLIST_FILE = os.path.join(_BASE_DIR, "watchlist.json")


def load_watchlist() -> list:
    try:
        if not os.path.exists(WATCHLIST_FILE): return []
        with open(WATCHLIST_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return []

def save_watchlist(data: list):
    with open(WATCHLIST_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def _migrate_portfolio(raw: list) -> list:
    """Migrate old flat format [{ticker,buy_price,...}] → new lot format [{ticker,lots:[...]}]"""
    migrated = []
    for item in raw:
        if "lots" in item:
            migrated.append(item)
        else:
            # Old format — wrap as single lot
            lot = {
                "id":        item.get("id", str(uuid.uuid4())[:8]),
                "buy_price": item.get("buy_price", 0),
                "quantity":  item.get("quantity", 0),
                "buy_date":  item.get("buy_date", ""),
                "note":      item.get("note", ""),
            }
            migrated.append({"ticker": item["ticker"], "lots": [lot]})
    return migrated

def load_portfolio() -> list:
    try:
        if not os.path.exists(PORTFOLIO_FILE): return []
        with open(PORTFOLIO_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        return _migrate_portfolio(raw)
    except Exception:
        return []

def save_portfolio(data: list):
    with open(PORTFOLIO_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

def _detect_group(ticker: str) -> str:
    if ticker.endswith(".BK"):  return "thai"
    if ticker.endswith("-USD"): return "crypto"
    if ticker in set(_ETF):     return "etf"
    return "us"

def _calc_position(p: dict, cr: dict) -> dict:
    """Calculate aggregated stats for a position with multiple lots."""
    lots      = p.get("lots", [])
    tot_qty   = sum(l.get("quantity", 0) or 0 for l in lots)
    tot_cost  = sum((l.get("buy_price", 0) or 0) * (l.get("quantity", 0) or 0) for l in lots)
    avg_price = tot_cost / tot_qty if tot_qty else 0
    cur_price = cr.get("price")
    pl_pct    = round((cur_price - avg_price) / avg_price * 100, 2) if cur_price and avg_price else None
    pl_amount = round((cur_price - avg_price) * tot_qty, 2) if cur_price and avg_price and tot_qty else None
    zone      = cr.get("zone")
    signal    = cr.get("last_action")
    sig_age   = cr.get("signal_age")
    sell_alert= zone in ("Strong Bear","Bear Rally") or (signal=="SELL" and sig_age is not None and sig_age<=5)
    # Enrich each lot with individual P&L
    enriched_lots = []
    for l in lots:
        bp = l.get("buy_price", 0) or 0
        qty= l.get("quantity",  0) or 0
        lot_pl_pct = round((cur_price - bp) / bp * 100, 2) if cur_price and bp else None
        lot_pl_amt = round((cur_price - bp) * qty, 2)      if cur_price and bp and qty else None
        enriched_lots.append({**l, "pl_pct": lot_pl_pct, "pl_amount": lot_pl_amt})
    mkt_value = round((cur_price or avg_price or 0) * tot_qty, 2)
    return {
        "ticker":        p["ticker"],
        "group":         _detect_group(p["ticker"]),
        "lots":          enriched_lots,
        "lot_count":     len(lots),
        "avg_price":     round(avg_price, 4),
        "total_qty":     tot_qty,
        "total_cost":    round(tot_cost, 2),
        "market_value":  mkt_value,
        "current_price": cur_price,
        "zone":          zone,
        "pl_pct":        pl_pct,
        "pl_amount":     pl_amount,
        "last_action":   signal,
        "signal_age":    sig_age,
        "sell_alert":    sell_alert,
    }


def _cache_path(group: str) -> str:
    return os.path.join(_BASE_DIR, f"cdc_cache_{group}.json")


def save_cache(data: dict):
    group = data.get("group", "custom")
    path  = _cache_path(group)
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        print(f"  [cache] saved → {path}")
    except Exception as e:
        print(f"  [cache] save failed: {e}")


def load_cache(group: str) -> dict | None:
    path = _cache_path(group)
    try:
        if not os.path.exists(path):
            return None
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def load_last_cache() -> dict | None:
    """โหลด cache ล่าสุดที่มีอยู่ (ใช้ตอน auto-scan เพื่อรู้ group เดิม)"""
    for group in ["thai", "us", "crypto", "all"]:
        c = load_cache(group)
        if c:
            return c
    return None

import numpy as np
import pandas as pd

# ─────────────────────────── Ticker Data ────────────────────────────

_THAI = [
    "PTT.BK","AOT.BK","ADVANC.BK","KBANK.BK","SCB.BK","BBL.BK","KTB.BK","BAY.BK",
    "TRUE.BK","CPALL.BK","CPN.BK","HMPRO.BK","BDMS.BK","BH.BK","SCC.BK",
    "SCCC.BK","IVL.BK","PTTGC.BK","TOP.BK","PTTEP.BK","IRPC.BK","RATCH.BK","EGCO.BK",
    "GULF.BK","BEM.BK","BTS.BK","MINT.BK","CENTEL.BK","AWC.BK","LH.BK","QH.BK",
    "SPALI.BK","AP.BK","SIRI.BK","MTC.BK","SAWAD.BK","KCE.BK","DELTA.BK","HANA.BK",
    "MAJOR.BK","COM7.BK","JMART.BK","OSP.BK","TU.BK","CBG.BK","ICHI.BK",
    "BCH.BK","CHG.BK",
]

_SP500 = [
    # Removed acquired/delisted (2024-2025):
    # ANSS(→SNPS), CTLT(→Novo), CDAY(→DAY rebranded), CMA(acquired), DAY(rebranded),
    # DFS(→COF), FI(Fiserv ticker issue), HES(→CVX), IPG(→OMC), JNPR(→HPE),
    # K(→Mars/Kellanova), MRO(→COP), PARA(→Skydance), WBA(private)
    "MMM","AOS","ABT","ABBV","ACN","ADBE","AMD","AES","AFL","A","APD","ABNB","AKAM","ALB",
    "ARE","ALGN","ALLE","LNT","ALL","GOOGL","GOOG","MO","AMZN","AMCR","AEE","AAL","AEP",
    "AXP","AIG","AMT","AWK","AMP","AME","AMGN","APH","ADI","AON","APA","AAPL","AMAT",
    "APTV","ACGL","ADM","ANET","AJG","AIZ","T","ATO","ADSK","AZO","AVB","AVY","AXON","BKR",
    "BALL","BAC","BK","BBWI","BAX","BDX","BRK-B","BBY","BIO","TECH","BIIB","BLK","BX","BA",
    "BXP","BSX","BMY","AVGO","BR","BRO","BF-B","CDNS","CZR","CPT","CPB","COF","CAH","KMX",
    "CCL","CARR","CAT","CBOE","CBRE","CDW","CE","COR","CNC","CF","CRL","SCHW",
    "CHTR","CVX","CMG","CB","CHD","CI","CINF","CTAS","CSCO","C","CFG","CLX","CME","CMS","KO",
    "CTSH","CL","CMCSA","CAG","COP","ED","STZ","CEG","COO","CPRT","GLW","CPAY","CTVA",
    "CSGP","COST","CTRA","CCI","CSX","CMI","CVS","DHI","DHR","DRI","DVA","DECK","DE",
    "DAL","DVN","DXCM","FANG","DLR","DG","DLTR","D","DPZ","DOV","DOW","DTE","DUK","DD",
    "EMN","ETN","EBAY","ECL","EIX","EW","EA","ELV","LLY","EMR","ENPH","ETR","EOG","EPAM",
    "EQT","EFX","EQIX","EQR","ESS","EL","ETSY","EG","ES","EXC","EXPE","EXPD","EXR","XOM",
    "FFIV","FDS","FICO","FAST","FRT","FDX","FIS","FITB","FSLR","FE","FMC","F","FTNT",
    "FTV","FOXA","FOX","BEN","FCX","GRMN","IT","GE","GEHC","GEV","GEN","GNRC","GD","GIS",
    "GM","GPC","GILD","GPN","GL","GDDY","GS","HAL","HIG","HAS","HCA","DOC","HSIC","HSY",
    "HPE","HLT","HOLX","HD","HON","HRL","HST","HWM","HPQ","HUBB","HUM","HBAN","HII",
    "IBM","IEX","IDXX","ITW","INCY","IR","PODD","INTC","ICE","IFF","IP","INTU","ISRG",
    "IVZ","INVH","IQV","IRM","JBHT","JBL","JKHY","J","JNJ","JCI","JPM","KVUE",
    "KDP","KEY","KEYS","KMB","KIM","KMI","KLAC","KHC","KR","LHX","LH","LRCX","LW","LVS",
    "LDOS","LEN","LIN","LYV","LKQ","LMT","L","LOW","LYB","MTB","MPC","MKTX","MAR",
    "MMC","MLM","MAS","MA","MTCH","MKC","MCD","MCK","MDT","MRK","META","MET","MTD","MGM",
    "MCHP","MU","MSFT","MAA","MRNA","MHK","MOH","TAP","MDLZ","MPWR","MNST","MCO","MS","MOS",
    "MSI","MSCI","NDAQ","NTAP","NFLX","NEM","NWSA","NWS","NEE","NKE","NI","NDSN","NSC",
    "NTRS","NOC","NCLH","NRG","NUE","NVDA","NVR","NXPI","ORLY","OXY","ODFL","OMC","ON",
    "OKE","ORCL","OTIS","PCAR","PKG","PLTR","PANW","PH","PAYX","PAYC","PYPL","PNR",
    "PEP","PFE","PCG","PM","PSX","PNW","PNC","POOL","PPG","PPL","PFG","PG","PGR","PLD",
    "PRU","PEG","PTC","PSA","PHM","PWR","QCOM","DGX","RL","RJF","RTX","O","REG","REGN","RF",
    "RSG","RMD","RVTY","ROK","ROL","ROP","ROST","RCL","SPGI","CRM","SBAC","SLB","STX","SRE",
    "NOW","SHW","SPG","SWKS","SJM","SW","SNA","SOLV","SO","LUV","SWK","SBUX","STT","STLD",
    "STE","SYK","SMCI","SYF","SNPS","SYY","TMUS","TROW","TTWO","TPR","TRGP","TGT","TEL",
    "TDY","TFX","TER","TSLA","TXN","TXT","TMO","TJX","TSCO","TT","TDG","TRV","TRMB","TFC",
    "TYL","TSN","USB","UBER","UDR","ULTA","UNP","UAL","UPS","URI","UNH","UHS","VLO","VTR",
    "VLTO","VRSN","VRSK","VZ","VRTX","VTRS","VICI","V","VST","VMC","WRB","GWW","WAB",
    "WMT","DIS","WBD","WM","WAT","WEC","WFC","WELL","WST","WDC","WHR","WY","WMB","WTW",
    "WYNN","XEL","XYL","YUM","ZBRA","ZBH","ZTS",
]

_CRYPTO_FALLBACK = [
    "BTC-USD","ETH-USD","BNB-USD","SOL-USD","XRP-USD","DOGE-USD","ADA-USD","AVAX-USD",
    "SHIB-USD","DOT-USD","LINK-USD","LTC-USD","UNI-USD","ATOM-USD","NEAR-USD","APT-USD",
    "ICP-USD","FIL-USD","ARB-USD","OP-USD","INJ-USD","RUNE-USD","IMX-USD","AAVE-USD",
    "GRT-USD","ALGO-USD","THETA-USD","FTM-USD","EGLD-USD","SAND-USD","MANA-USD","AXS-USD",
    "XTZ-USD","EOS-USD","FLOW-USD","NEO-USD","CRO-USD","LDO-USD","QNT-USD","RNDR-USD",
    "SNX-USD","ENS-USD","ZEC-USD","DASH-USD","BAT-USD","COMP-USD","YFI-USD","SUSHI-USD",
    "ROSE-USD","CHZ-USD","TRX-USD","HBAR-USD","VET-USD","ETC-USD","BCH-USD","XLM-USD",
    "MKR-USD","STX-USD","PEPE-USD","WIF-USD","FLOKI-USD","TON-USD","MATIC-USD","KAVA-USD",
    "ONE-USD","CELO-USD","ZIL-USD","ANKR-USD","STORJ-USD","RVN-USD","DCR-USD","MINA-USD",
    "WAVES-USD","QTUM-USD","ICX-USD","LSK-USD","DGB-USD","ZEN-USD","BAND-USD","SXP-USD",
    "HOT-USD","SC-USD","NMR-USD","OXT-USD","MLN-USD","CVC-USD","OGN-USD","BTT-USD",
    "WIN-USD","NEM-USD","ARDR-USD","KDA-USD","IOST-USD","SRM-USD","CAKE-USD","XEM-USD",
]

def _get_crypto():
    import urllib.request, json as _json
    stables = {"USDT","USDC","DAI","BUSD","TUSD","USDP","FDUSD","PYUSD","USDD","FRAX","WBTC","STETH"}
    try:
        url = ("https://api.coingecko.com/api/v3/coins/markets"
               "?vs_currency=usd&order=market_cap_desc&per_page=100&page=1&sparkline=false")
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=8) as r:
            data = _json.loads(r.read())
        return [c["symbol"].upper()+"-USD" for c in data if c["symbol"].upper() not in stables]
    except Exception:
        return [t for t in _CRYPTO_FALLBACK if t.replace("-USD","") not in stables]

def _get_sp500():
    try:
        tables = pd.read_html("https://en.wikipedia.org/wiki/List_of_S%26P_500_companies")
        return [t.replace(".", "-") for t in tables[0]["Symbol"].tolist()]
    except Exception:
        return list(dict.fromkeys(_SP500))

_ETF = [
    # US Broad Market
    "SPY","VOO","VTI","IVV","QQQ","IWM","DIA","RSP","VUG","VTV",
    # Sector (SPDR)
    "XLK","XLF","XLE","XLV","XLI","XLY","XLC","XLP","XLU","XLRE","XLB",
    # Sector (Vanguard / iShares)
    "VGT","VHT","VFH","VDE","VIS","VAW","VOX",
    "IBB","IYR","ITB","KRE","KBE",
    # International
    "EFA","EEM","VEA","VWO","IEFA","IEMG","EWJ","EWZ","FXI","KWEB",
    "VPL","VGK","EWT","EWY","EWG","EWU","EWC","EWA",
    # Fixed Income
    "TLT","IEF","SHY","AGG","BND","HYG","LQD","MUB","BNDX","EMB",
    # Commodity
    "GLD","IAU","SLV","USO","UNG","PDBC","CPER","WEAT","CORN","SOYB",
    # Real Estate
    "VNQ","SCHH","IYR",
    # Leveraged (popular)
    "TQQQ","SQQQ","UPRO","SPXU","LABU","LABD","UVXY",
    # Thematic / Tech
    "ARKK","ARKG","ARKF","ARKW","BOTZ","ROBO","HACK","CIBR",
    "SMH","SOXX","MCHI","TIGER","EURL",
    # Dividend
    "VYM","DVY","SCHD","DGRO","HDV",
    # Multi-Asset / Other
    "AOR","AOA","AOM","AOK","NTSX",
]

GROUPS = {
    "thai":   lambda: _THAI,
    "us":     _get_sp500,
    "crypto": _get_crypto,
    "etf":    lambda: _ETF,
    "all":    lambda: _THAI + _get_sp500() + _get_crypto() + _ETF,
}


# ─────────────────────────── CDC Logic ──────────────────────────────

ZONE_ORDER = ["Strong Bull","Pullback","Weak Bull","Weak Bear","Bear Rally","Strong Bear"]

ZONE_CFG = {
    "Strong Bull": {"color":"#1565C0","bg":"rgba(21,101,192,0.15)","label":"Strong Bull"},
    "Pullback":    {"color":"#0097A7","bg":"rgba(0,151,167,0.12)","label":"Pullback"},
    "Weak Bull":   {"color":"#388E3C","bg":"rgba(56,142,60,0.12)","label":"Weak Bull"},
    "Weak Bear":   {"color":"#F9A825","bg":"rgba(249,168,37,0.12)","label":"Weak Bear"},
    "Bear Rally":  {"color":"#E65100","bg":"rgba(230,81,0,0.12)","label":"Bear Rally"},
    "Strong Bear": {"color":"#C62828","bg":"rgba(198,40,40,0.15)","label":"Strong Bear"},
}

def _classify(c, f, s):
    if c >= f and f >= s: return "Strong Bull"
    if f >= c >= s:       return "Pullback"
    if f >= s >= c:       return "Weak Bull"
    if c >= s >= f:       return "Weak Bear"
    if s >= c >= f:       return "Bear Rally"
    return "Strong Bear"

def _analyze(ticker, period):
    """Fetch price data once and compute signals for ALL methods simultaneously."""
    try:
        import yfinance as yf, logging, contextlib, io, socket
        socket.setdefaulttimeout(20)          # hard cap on all socket ops
        logging.getLogger("yfinance").setLevel(logging.CRITICAL)
        logging.getLogger("urllib3").setLevel(logging.CRITICAL)
        with contextlib.redirect_stderr(io.StringIO()):
            raw = yf.download(ticker, period=period, auto_adjust=True, progress=False, timeout=15)
        if raw.empty or len(raw) < 30: return None
        if isinstance(raw.columns, pd.MultiIndex):
            raw.columns = raw.columns.get_level_values(0)
        close = raw["Close"].squeeze()
        ef    = close.ewm(span=12, adjust=False).mean()
        es    = close.ewm(span=26, adjust=False).mean()
        cv, fv, sv = close.values.astype(float), ef.values.astype(float), es.values.astype(float)

        # ── 6-zone classification ─────────────────────────────────────
        zones = np.where((cv>=fv)&(fv>=sv),"Strong Bull",
                np.where((fv>=cv)&(cv>=sv),"Pullback",
                np.where((fv>=sv)&(sv>=cv),"Weak Bull",
                np.where((cv>=sv)&(sv>=fv),"Weak Bear",
                np.where((sv>=cv)&(cv>=fv),"Bear Rally","Strong Bear")))))

        # ── helper: pack a signal into a dict ────────────────────────
        today = pd.Timestamp.now().normalize()
        def _sig(action, date, price):
            age = (today - date.normalize()).days if date else None
            return {
                "last_action": action,
                "last_date":   date.strftime("%Y-%m-%d") if date else None,
                "last_price":  round(float(price), 4) if price is not None else None,
                "signal_age":  age,
            }

        # ── Method 1 : CDC ActionZone V3 (EMA12/26 crossover) ────────
        sig_cdc = _sig(None, None, None)
        for i in range(len(raw)-1, 0, -1):
            was, now = fv[i-1] > sv[i-1], fv[i] > sv[i]
            if not was and now:
                sig_cdc = _sig("BUY",  raw.index[i], close.iloc[i]); break
            elif was and not now:
                sig_cdc = _sig("SELL", raw.index[i], close.iloc[i]); break

        # ── Method 2 : CDC Zone Entry — enter Strong Bull / Strong Bear
        sig_cdc_strict = _sig(None, None, None)
        for i in range(len(raw)-1, 0, -1):
            pz, cz = zones[i-1], zones[i]
            if cz == "Strong Bull" and pz != "Strong Bull":
                sig_cdc_strict = _sig("BUY",  raw.index[i], close.iloc[i]); break
            elif cz == "Strong Bear" and pz != "Strong Bear":
                sig_cdc_strict = _sig("SELL", raw.index[i], close.iloc[i]); break

        # ── Method 3 : MACD Crossover (12 / 26 / 9) ─────────────────
        macd_line   = ef - es
        signal_line = macd_line.ewm(span=9, adjust=False).mean()
        mv, slv     = macd_line.values, signal_line.values
        sig_macd    = _sig(None, None, None)
        for i in range(len(raw)-1, 0, -1):
            wa, na = mv[i-1] > slv[i-1], mv[i] > slv[i]
            if not wa and na:
                sig_macd = _sig("BUY",  raw.index[i], close.iloc[i]); break
            elif wa and not na:
                sig_macd = _sig("SELL", raw.index[i], close.iloc[i]); break

        # ── Method 4 : RSI Reversal (period = 14) ────────────────────
        delta   = close.diff()
        gain    = delta.clip(lower=0).ewm(com=13, adjust=False).mean()
        loss    = (-delta.clip(upper=0)).ewm(com=13, adjust=False).mean()
        rsi     = 100 - (100 / (1 + gain / loss.replace(0, np.nan)))
        rv      = rsi.values
        sig_rsi = _sig(None, None, None)
        for i in range(len(raw)-1, 0, -1):
            if rv[i-1] <= 30 and rv[i] > 30:
                sig_rsi = _sig("BUY",  raw.index[i], close.iloc[i]); break
            elif rv[i-1] >= 70 and rv[i] < 70:
                sig_rsi = _sig("SELL", raw.index[i], close.iloc[i]); break

        return {
            "ticker":     ticker,
            "price":      round(float(close.iloc[-1]), 4),
            "zone":       zones[-1],
            "spread_pct": round((float(ef.iloc[-1])-float(es.iloc[-1]))/float(es.iloc[-1])*100, 2),
            "closes":     [round(float(x), 4) for x in cv[-30:].tolist()],
            # Top-level CDC signal (for portfolio / watchlist compat)
            "last_action": sig_cdc["last_action"],
            "last_date":   sig_cdc["last_date"],
            "last_price":  sig_cdc["last_price"],
            "signal_age":  sig_cdc["signal_age"],
            # All methods pre-computed
            "signals": {
                "cdc":        sig_cdc,
                "cdc_strict": sig_cdc_strict,
                "macd":       sig_macd,
                "rsi":        sig_rsi,
            },
        }
    except Exception:
        return None


# ─────────────────────────── Scan State ─────────────────────────────

_scans = {}   # scan_id → {"progress": 0-100, "done": bool, "results": [...]}

# Startup scan state (shown on loading page)
_startup = {
    "running": False,
    "done":    False,
    "groups":  [
        {"name": "Thai SET50",    "key": "thai",   "progress": 0, "done": False},
        {"name": "US S&P 500",    "key": "us",     "progress": 0, "done": False},
        {"name": "Crypto Top 100","key": "crypto", "progress": 0, "done": False},
        {"name": "ETF",           "key": "etf",    "progress": 0, "done": False},
    ],
}

_auto_rescan = {
    "running":     False,
    "next_time":   None,   # Unix timestamp float
    "last_rescan": None,   # ISO string
}

def _auto_scan_all(period="2y", days=3):
    """Scan all groups on server startup. Skip if cache already exists."""
    _startup["running"] = True
    for grp in _startup["groups"]:
        key = grp["key"]
        # If cache exists, mark as done and skip scanning
        if load_cache(key):
            grp["progress"] = 100
            grp["done"]     = True
            print(f"  [startup] {grp['name']} — cache found, skipping scan")
            continue
        tickers = GROUPS[key]()
        total   = len(tickers)
        results, done = [], 0
        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = {pool.submit(_analyze, t, period): t for t in tickers}
            try:
                for fut in as_completed(futures, timeout=600):
                    done += 1
                    try:
                        r = fut.result()
                    except Exception:
                        r = None
                    if r: results.append(r)
                    grp["progress"] = round(done / total * 100)
            except Exception:
                print(f"  [startup] {grp['name']} — timeout, {done}/{total} done")
                grp["progress"] = 100
        zone_rank = {z: i for i, z in enumerate(ZONE_ORDER)}
        results.sort(key=lambda r: (zone_rank.get(r["zone"], 99), r["signal_age"] or 999))
        save_cache({
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "group": key, "period": period, "days": days,
            "total": len(results), "results": results,
        })
        grp["done"]     = True
        grp["progress"] = 100
        print(f"  [startup] {grp['name']} done — {len(results)} results")
    _startup["running"] = False
    _startup["done"]    = True
    print("  [startup] All groups cached.")

def _rescan_all_groups(period="2y", days=3):
    """Force-rescan all groups (called by auto-rescan scheduler)."""
    for key in ["thai", "us", "crypto", "etf"]:
        tickers = GROUPS[key]()
        total, results, done = len(tickers), [], 0
        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = {pool.submit(_analyze, t, period): t for t in tickers}
            try:
                for fut in as_completed(futures, timeout=600):
                    done += 1
                    try:
                        r = fut.result()
                    except Exception:
                        r = None
                    if r: results.append(r)
            except Exception:
                print(f"  [auto-rescan] {key} — timeout, {done}/{total} done")
        zone_rank = {z: i for i, z in enumerate(ZONE_ORDER)}
        results.sort(key=lambda r: (zone_rank.get(r["zone"], 99), r["signal_age"] or 999))
        save_cache({
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "group": key, "period": period, "days": days,
            "total": len(results), "results": results,
        })
        print(f"  [auto-rescan] {key} done — {len(results)} results")

def _auto_rescan_loop(interval_hours=1):
    """Background thread: rescan all groups every interval_hours."""
    import time as _time
    _auto_rescan["next_time"] = datetime.now().timestamp() + interval_hours * 3600
    _time.sleep(interval_hours * 3600)
    while True:
        _auto_rescan["running"] = True
        print(f"  [auto-rescan] Starting scheduled rescan...")
        try:
            _rescan_all_groups()
        except Exception as e:
            print(f"  [auto-rescan] Error: {e}")
        _auto_rescan["running"]     = False
        _auto_rescan["last_rescan"] = datetime.now().isoformat(timespec="seconds")
        _auto_rescan["next_time"]   = datetime.now().timestamp() + interval_hours * 3600
        print(f"  [auto-rescan] Done. Next rescan in {interval_hours}h.")
        _time.sleep(interval_hours * 3600)

def _run_scan(scan_id, tickers, period, max_age, group="custom"):
    state = _scans[scan_id]
    results, done, total = [], 0, len(tickers)
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = {pool.submit(_analyze, t, period): t for t in tickers}
        try:
            for fut in as_completed(futures, timeout=600):
                done += 1
                try:
                    r = fut.result()
                except Exception:
                    r = None
                if r: results.append(r)
                state["progress"] = round(done / total * 100)
                state["scanned"]  = done
        except Exception:
            print(f"  [scan] timeout — {done}/{total} done, finishing early")
            state["progress"] = 100
            state["scanned"]  = total
    zone_rank = {z: i for i, z in enumerate(ZONE_ORDER)}
    results.sort(key=lambda r: (zone_rank.get(r["zone"], 99), r["signal_age"] or 999))
    state["results"] = results
    state["done"]    = True
    # Save to cache
    save_cache({
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "group":     group,
        "period":    period,
        "days":      max_age,
        "total":     len(results),
        "results":   results,
    })
    print(f"  [cache] saved {len(results)} results → group={group}")


# ─────────────────────────── Flask App ──────────────────────────────

HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>Scanner Gun</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#09101f;--bg2:#0d1828;--bg3:#111e30;--bg4:#162438;
  --border:#1e3044;--border2:#273d56;
  --text:#dce8f5;--text2:#8ba4bc;--muted:#4a6275;
  --accent:#3b82f6;--accent2:#60a5fa;--glow:rgba(59,130,246,.15);
  --buy:#22d9a0;--buy-dim:rgba(34,217,160,.1);
  --sell:#f0005c;--sell-dim:rgba(240,0,92,.1);
  --font:-apple-system,BlinkMacSystemFont,'Segoe UI',system-ui,sans-serif;
  --mono:'Cascadia Code','Consolas','Courier New',monospace;
}
body{background:var(--bg);color:var(--text);font-family:var(--font);min-height:100vh;font-size:14px;line-height:1.5}
nav{position:sticky;top:0;z-index:200;height:56px;padding:0 20px;display:flex;align-items:center;gap:14px;background:rgba(9,16,31,.94);backdrop-filter:blur(16px);border-bottom:1px solid var(--border)}
.n-logo{width:30px;height:30px;border-radius:7px;background:var(--accent);display:flex;align-items:center;justify-content:center;font-size:13px;font-weight:900;color:#fff;box-shadow:0 0 14px rgba(59,130,246,.35);flex-shrink:0}
.n-name{font-size:14px;font-weight:700;letter-spacing:-.3px}
.n-ver{font-size:10px;color:var(--muted);font-family:var(--mono);margin-left:3px}
.n-tabs{display:flex;gap:2px;margin-left:18px}
.n-tab{padding:5px 14px;border-radius:6px;font-size:13px;font-weight:600;cursor:pointer;border:none;background:transparent;color:var(--muted);transition:.15s;font-family:var(--font)}
.n-tab:hover{background:var(--bg4);color:var(--text2)}
.n-tab.on{background:var(--glow);color:var(--accent2);outline:1px solid rgba(59,130,246,.25)}
.n-right{display:flex;align-items:center;gap:12px;margin-left:auto}
.n-dot{width:6px;height:6px;border-radius:50%;background:var(--buy);box-shadow:0 0 6px var(--buy);animation:blink 2.5s ease infinite;flex-shrink:0}
@keyframes blink{0%,100%{opacity:1}50%{opacity:.3}}
.n-clock{font-family:var(--mono);font-size:11px;color:var(--muted)}
.n-rescan{font-size:10px;color:var(--muted);font-family:var(--mono)}
.layout{display:grid;grid-template-columns:260px 1fr;min-height:calc(100vh - 56px)}
aside{background:var(--bg2);border-right:1px solid var(--border);padding:18px 14px;position:sticky;top:56px;height:calc(100vh - 56px);overflow-y:auto;display:flex;flex-direction:column;gap:18px}
aside::-webkit-scrollbar{width:3px}
aside::-webkit-scrollbar-thumb{background:var(--border2);border-radius:99px}
.sb-lbl{font-size:10px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:1.2px;margin-bottom:9px;padding-bottom:6px;border-bottom:1px solid var(--border)}
.g-grid{display:grid;grid-template-columns:1fr 1fr;gap:5px}
.g-btn{padding:9px 9px 7px;border-radius:8px;border:1px solid var(--border);background:var(--bg3);cursor:pointer;text-align:left;transition:.15s}
.g-btn:hover{border-color:var(--border2);background:var(--bg4)}
.g-btn.on{border-color:var(--accent);background:var(--glow)}
.g-btn:last-child:nth-child(odd){grid-column:span 2}
.g-icon{font-size:15px;margin-bottom:3px}
.g-name{font-size:11px;font-weight:600;color:var(--text)}
.g-cnt{font-size:10px;color:var(--muted);font-family:var(--mono)}
.ctrl-lbl{font-size:11px;font-weight:600;color:var(--text2);margin-bottom:4px;display:flex;align-items:center;justify-content:space-between}
.ctrl-lbl b{font-size:9px;color:var(--buy);font-weight:700;letter-spacing:.3px}
.ctrl-row{margin-bottom:11px}
select,input[type=number]{width:100%;background:var(--bg3);border:1px solid var(--border);color:var(--text);padding:7px 10px;border-radius:7px;font-size:13px;font-family:var(--font);outline:none;transition:.15s;appearance:none;background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='10' height='6'%3E%3Cpath d='M0 0l5 6 5-6z' fill='%234a6275'/%3E%3C/svg%3E");background-repeat:no-repeat;background-position:right 10px center;padding-right:28px}
select:focus,input[type=number]:focus{border-color:var(--accent)}
.m-grid{display:grid;grid-template-columns:1fr 1fr;gap:4px}
.m-btn{padding:6px 7px;border-radius:6px;border:1px solid var(--border);background:var(--bg3);cursor:pointer;transition:.15s;text-align:center;font-size:11px;font-weight:600;color:var(--muted);font-family:var(--font)}
.m-btn:hover{border-color:var(--border2);color:var(--text2)}
.m-btn.on{border-color:var(--accent);background:var(--glow);color:var(--accent2)}
.hint{background:var(--bg3);border:1px solid var(--border);border-radius:6px;padding:8px 10px;font-size:11px;color:var(--text2);line-height:1.5;margin-top:6px}
.btn-scan{width:100%;padding:10px;border-radius:8px;border:none;background:var(--accent);color:#fff;font-size:14px;font-weight:700;font-family:var(--font);cursor:pointer;transition:.15s;box-shadow:0 2px 10px rgba(59,130,246,.3)}
.btn-scan:hover{background:#2563eb}
.btn-scan:disabled{opacity:.4;cursor:not-allowed}
.pbar-wrap{margin-top:10px}
.pbar-track{height:2px;background:var(--bg4);border-radius:99px;overflow:hidden}
.pbar-fill{height:100%;background:var(--accent);border-radius:99px;transition:width .4s ease;width:0%}
.pbar-info{display:flex;justify-content:space-between;margin-top:4px;font-size:10px;color:var(--muted);font-family:var(--mono)}
.leg-list{display:flex;flex-direction:column;gap:4px}
.leg-row{display:flex;align-items:center;gap:7px;font-size:11px;color:var(--text2)}
.leg-dot{width:9px;height:9px;border-radius:2px;flex-shrink:0}
main{padding:26px;background:var(--bg);min-height:calc(100vh - 56px)}
.hero{display:flex;flex-direction:column;align-items:center;justify-content:center;min-height:55vh;text-align:center}
.hero-ico{font-size:54px;margin-bottom:18px;opacity:.55;animation:float 3.5s ease-in-out infinite}
@keyframes float{0%,100%{transform:translateY(0)}50%{transform:translateY(-9px)}}
.hero h2{font-size:17px;font-weight:700;margin-bottom:6px}
.hero p{font-size:13px;color:var(--muted);max-width:280px;line-height:1.6}
.res-hd{display:flex;align-items:center;justify-content:space-between;margin-bottom:18px}
.res-title{font-size:17px;font-weight:700;letter-spacing:-.3px}
.res-meta{display:flex;align-items:center;gap:8px;font-size:11px;color:var(--muted);font-family:var(--mono)}
.live-dot{width:6px;height:6px;border-radius:50%;background:var(--buy);box-shadow:0 0 5px var(--buy);flex-shrink:0}
.stats{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:22px}
.stat{background:var(--bg2);border:1px solid var(--border);border-radius:12px;padding:16px 20px;border-left:3px solid transparent;position:relative;overflow:hidden}
.stat.tot{border-left-color:var(--accent)}.stat.fre{border-left-color:#fbbf24}.stat.buy{border-left-color:var(--buy)}.stat.sel{border-left-color:var(--sell)}
.stat-ico{font-size:17px;margin-bottom:7px;line-height:1}
.stat-n{font-size:28px;font-weight:800;line-height:1;font-family:var(--mono);margin-bottom:3px}
.stat.tot .stat-n{color:var(--accent)}.stat.fre .stat-n{color:#fbbf24}.stat.buy .stat-n{color:var(--buy)}.stat.sel .stat-n{color:var(--sell)}
.stat-l{font-size:11px;color:var(--muted)}
.stat-delta{font-size:10px;margin-top:5px;padding:2px 7px;border-radius:99px;display:inline-flex;align-items:center;gap:3px;font-weight:600}
.stat.buy .stat-delta{background:var(--buy-dim);color:var(--buy)}.stat.sel .stat-delta{background:var(--sell-dim);color:var(--sell)}
.stat.fre .stat-delta{background:rgba(251,191,36,.1);color:#fbbf24}.stat.tot .stat-delta{background:var(--glow);color:var(--accent2)}
.zone-filter{display:flex;gap:5px;flex-wrap:wrap;margin-bottom:18px}
.zf-btn{display:flex;align-items:center;gap:4px;padding:4px 10px;border-radius:99px;border:1px solid var(--border);background:var(--bg3);cursor:pointer;transition:.15s;font-size:11px;font-weight:600;color:var(--text2)}
.zf-btn:hover{border-color:var(--border2);color:var(--text)}
.zf-dot{width:6px;height:6px;border-radius:50%;flex-shrink:0}
.section{margin-bottom:26px}
.sec-hd{display:flex;align-items:center;gap:9px;padding-bottom:9px;border-bottom:1px solid var(--border);margin-bottom:11px}
.sec-ico{width:26px;height:26px;border-radius:6px;display:flex;align-items:center;justify-content:center;font-size:12px;font-weight:700}
.sec-ico.b{background:rgba(34,217,160,.1);color:var(--buy)}.sec-ico.s{background:rgba(240,0,92,.1);color:var(--sell)}
.sec-title{font-size:13px;font-weight:700}.sec-title.b{color:var(--buy)}.sec-title.s{color:var(--sell)}
.sec-cnt{margin-left:auto;padding:2px 9px;border-radius:99px;font-size:11px;font-weight:700;font-family:var(--mono)}
.sec-cnt.b{background:rgba(34,217,160,.1);color:var(--buy);border:1px solid rgba(34,217,160,.2)}
.sec-cnt.s{background:rgba(240,0,92,.1);color:var(--sell);border:1px solid rgba(240,0,92,.2)}
.tbl-wrap{background:var(--bg2);border:1px solid var(--border);border-radius:10px;overflow:hidden}
table{width:100%;border-collapse:collapse;font-size:13px}
thead{background:var(--bg3)}
th{padding:8px 13px;text-align:left;font-size:10px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.9px;white-space:nowrap;cursor:pointer;user-select:none}
th:hover{color:var(--text2)}
th.sa::after{content:' ▲';font-size:8px}th.sd::after{content:' ▼';font-size:8px}
tbody tr{border-top:1px solid var(--border);transition:background .1s}
tbody tr:hover{background:var(--bg3)}
td{padding:10px 13px;vertical-align:middle}
.tc{display:flex;align-items:center;gap:8px}
.ava{width:30px;height:30px;border-radius:7px;background:var(--bg4);border:1px solid var(--border2);display:flex;align-items:center;justify-content:center;font-size:9px;font-weight:800;color:var(--text2);font-family:var(--mono);flex-shrink:0}
.tsym{font-size:13px;font-weight:700;font-family:var(--mono)}
.texch{font-size:10px;color:var(--muted);margin-top:1px}
.zbadge{display:inline-flex;align-items:center;gap:5px;padding:3px 10px;border-radius:6px;font-size:11px;font-weight:600;white-space:nowrap;letter-spacing:.1px}
.sig-badge{display:inline-flex;align-items:center;gap:4px;padding:3px 9px;border-radius:6px;font-size:12px;font-weight:700;font-family:var(--mono)}
.sig-b{background:var(--buy-dim);color:var(--buy);border:1px solid rgba(34,217,160,.2)}
.sig-s{background:var(--sell-dim);color:var(--sell);border:1px solid rgba(240,0,92,.2)}
.sig-n{background:var(--bg4);color:var(--muted);border:1px solid var(--border)}
.age-pill{font-size:10px;padding:2px 6px;border-radius:99px;font-family:var(--mono);font-weight:600;margin-left:4px;letter-spacing:0}
.age-fresh{background:rgba(34,217,160,.15);color:var(--buy)}.age-ok{background:rgba(251,191,36,.15);color:#fbbf24}.age-old{background:rgba(249,115,22,.15);color:#f97316}
.pcell{font-family:var(--mono);font-size:13px;font-weight:600}
.spcell{font-family:var(--mono);font-size:12px;color:var(--text2)}
.spark{overflow:visible}
.scan-view{display:flex;flex-direction:column;align-items:center;justify-content:center;min-height:44vh;gap:16px}
.ring-wrap{position:relative;width:68px;height:68px;display:flex;align-items:center;justify-content:center}
.ring{position:absolute;inset:0;border-radius:50%;border:2px solid var(--border);border-top-color:var(--accent);animation:spin 1s linear infinite}
.ring2{position:absolute;width:48px;height:48px;border-radius:50%;border:2px solid transparent;border-bottom-color:var(--buy);animation:spin .7s linear infinite reverse}
@keyframes spin{to{transform:rotate(360deg)}}
.scan-pct{font-size:13px;font-weight:800;font-family:var(--mono);color:var(--accent)}
.scan-txt{font-size:13px;color:var(--text2)}
#lo{position:fixed;inset:0;z-index:9999;background:var(--bg);display:flex;flex-direction:column;align-items:center;justify-content:center;transition:opacity .5s}
#lo.gone{opacity:0;pointer-events:none}
.lo-logo{width:52px;height:52px;border-radius:13px;background:var(--accent);display:flex;align-items:center;justify-content:center;font-size:20px;font-weight:900;color:#fff;box-shadow:0 0 28px rgba(59,130,246,.4);margin-bottom:22px;animation:float 3s ease-in-out infinite}
.lo-h{font-size:18px;font-weight:700;margin-bottom:3px}.lo-s{font-size:12px;color:var(--muted);margin-bottom:36px}
.lo-groups{display:flex;flex-direction:column;gap:10px;width:320px}
.lo-g{background:var(--bg2);border:1px solid var(--border);border-radius:8px;padding:11px 14px}
.lo-gh{display:flex;justify-content:space-between;margin-bottom:7px}
.lo-gn{font-size:12px;font-weight:600}.lo-gp{font-family:var(--mono);font-size:11px;color:var(--muted)}
.lo-track{height:3px;background:var(--bg4);border-radius:99px;overflow:hidden}
.lo-fill{height:100%;border-radius:99px;transition:width .4s ease;width:0%}
.lo-thai{background:var(--buy)}.lo-us{background:var(--accent)}.lo-crypto{background:#fbbf24}.lo-etf{background:#a78bfa}
.lo-done{font-size:10px;padding:1px 6px;border-radius:99px;background:rgba(34,217,160,.1);color:var(--buy);font-weight:700}
.port-bar{display:flex;align-items:center;gap:10px;margin-bottom:18px}
.cur-tog{display:flex;border:1px solid var(--border);border-radius:6px;overflow:hidden}
.cur-btn{padding:4px 11px;font-size:11px;font-weight:700;cursor:pointer;border:none;background:transparent;color:var(--muted);font-family:var(--mono);transition:.1s}
.cur-btn.on{background:var(--accent);color:#fff}
.fx{font-size:10px;color:var(--muted);font-family:var(--mono)}
.add-btn{display:flex;align-items:center;gap:6px;padding:7px 13px;border-radius:7px;background:var(--glow);border:1px solid rgba(59,130,246,.3);color:var(--accent2);font-size:12px;font-weight:600;cursor:pointer;transition:.15s;margin-left:auto}
.add-btn:hover{background:rgba(59,130,246,.2)}
.pl-p{color:var(--buy);font-weight:700;font-family:var(--mono)}.pl-n{color:var(--sell);font-weight:700;font-family:var(--mono)}
.sell-row{background:rgba(240,0,92,.04)!important}.sell-row:hover{background:rgba(240,0,92,.08)!important}
.sell-tag{display:inline-flex;align-items:center;gap:3px;padding:2px 7px;border-radius:99px;font-size:10px;font-weight:700;background:rgba(240,0,92,.12);color:var(--sell);border:1px solid rgba(240,0,92,.2);animation:blink 1.2s ease infinite;margin-left:5px}
.chart-card{background:var(--bg2);border:1px solid var(--border);border-radius:10px;padding:22px 28px;display:flex;align-items:center;justify-content:center;gap:44px;margin-bottom:22px}
.chart-card h3{font-size:10px;font-weight:700;color:var(--muted);margin-bottom:12px;text-transform:uppercase;letter-spacing:.8px;text-align:center}
.cw{position:relative;width:190px;height:190px;flex-shrink:0}
.cc{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center;pointer-events:none}
.cc-v{font-size:16px;font-weight:800;font-family:var(--mono)}.cc-l{font-size:10px;color:var(--muted);margin-top:2px}
.cl{display:flex;flex-direction:column;gap:7px;min-width:190px}
.li{display:flex;align-items:center;justify-content:space-between;padding:4px 7px;border-radius:5px;cursor:pointer;transition:.1s}
.li:hover{background:var(--bg4)}.li.hl{background:var(--glow);outline:1px solid rgba(59,130,246,.2)}
.ld{width:8px;height:8px;border-radius:2px;flex-shrink:0;margin-right:7px}.ln{font-size:11px;font-weight:600;flex:1}.lv{font-size:11px;font-family:var(--mono);color:var(--text2)}.lp{font-size:10px;color:var(--muted);margin-left:4px}
.wl-row{display:flex;gap:7px;margin-bottom:18px}
.wl-in{flex:1;background:var(--bg3);border:1px solid var(--border);color:var(--text);padding:8px 11px;border-radius:7px;font-size:13px;font-family:var(--mono);outline:none;transition:.15s;text-transform:uppercase}
.wl-in:focus{border-color:var(--accent)}
.wl-add{padding:8px 14px;border-radius:7px;background:var(--accent);border:none;color:#fff;font-size:13px;font-weight:600;cursor:pointer;white-space:nowrap;transition:.15s}
.wl-add:hover{background:#2563eb}
.del-btn{padding:2px 9px;border-radius:5px;border:1px solid var(--border);background:transparent;color:var(--muted);cursor:pointer;font-size:11px;transition:.15s}
.del-btn:hover{border-color:rgba(240,0,92,.4);color:var(--sell)}
.modal-bg{position:fixed;inset:0;z-index:500;background:rgba(0,0,0,.65);backdrop-filter:blur(4px);display:none;align-items:center;justify-content:center}
.modal-bg.show{display:flex}
.modal{background:var(--bg2);border:1px solid var(--border2);border-radius:12px;padding:22px;width:390px;max-width:95vw;animation:fu .2s ease}
@keyframes fu{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:none}}
.modal h3{font-size:14px;font-weight:700;margin-bottom:16px}
.fr{margin-bottom:11px}.fr label{display:block;font-size:10px;font-weight:700;color:var(--text2);margin-bottom:4px;text-transform:uppercase;letter-spacing:.7px}
.fr input{width:100%;background:var(--bg3);border:1px solid var(--border);color:var(--text);padding:7px 10px;border-radius:6px;font-size:13px;font-family:var(--font);outline:none;transition:.15s}
.fr input:focus{border-color:var(--accent)}
.m-btns{display:flex;gap:7px;margin-top:16px}
.m-cancel{flex:1;padding:8px;border-radius:6px;border:1px solid var(--border2);background:transparent;color:var(--text2);font-size:13px;font-weight:600;cursor:pointer;font-family:var(--font);transition:.15s}
.m-cancel:hover{background:var(--bg4)}
.m-ok{flex:1;padding:8px;border-radius:6px;border:none;background:var(--accent);color:#fff;font-size:13px;font-weight:600;cursor:pointer;font-family:var(--font);transition:.15s}
.m-ok:hover{background:#2563eb}

.exp-row td{padding:0!important}
.exp-box{padding:20px 22px;background:var(--bg3);border-top:1px solid var(--border);animation:fu .2s ease}
.exp-top{display:flex;align-items:flex-start;gap:22px;margin-bottom:14px}
.exp-name{font-size:15px;font-weight:800;margin-bottom:3px}
.exp-meta{font-size:11px;color:var(--muted);display:flex;gap:10px;flex-wrap:wrap}
.exp-sum{font-size:12px;color:var(--text2);line-height:1.65;flex:1;min-width:0}
.exp-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:8px;margin-bottom:12px}
.exp-card{background:var(--bg4);border:1px solid var(--border);border-radius:7px;padding:10px 12px}
.exp-cl{font-size:10px;color:var(--muted);font-weight:700;text-transform:uppercase;letter-spacing:.7px;margin-bottom:3px}
.exp-cv{font-size:14px;font-weight:700;font-family:var(--mono)}
.exp-foot{display:flex;align-items:center;gap:10px;font-size:11px}
.rec-badge{padding:3px 9px;border-radius:99px;font-size:11px;font-weight:700;text-transform:uppercase}
.rec-buy{background:rgba(34,217,160,.12);color:var(--buy);border:1px solid rgba(34,217,160,.25)}
.rec-hold{background:rgba(251,191,36,.12);color:#fbbf24;border:1px solid rgba(251,191,36,.25)}
.rec-sell{background:rgba(240,0,92,.12);color:var(--sell);border:1px solid rgba(240,0,92,.25)}
.wl-row-btn{padding:4px 9px;border-radius:5px;border:1px solid var(--border);background:transparent;color:var(--muted);cursor:pointer;font-size:11px;transition:.15s;font-family:var(--font);white-space:nowrap}
.wl-row-btn:hover{border-color:var(--accent);color:var(--accent2);background:var(--glow)}
.wl-row-btn.added{border-color:var(--buy);color:var(--buy);background:var(--buy-dim)}
.exp-load{display:flex;align-items:center;gap:10px;padding:18px 22px;color:var(--muted);font-size:12px}
.exp-spin{width:14px;height:14px;border-radius:50%;border:2px solid var(--border);border-top-color:var(--accent);animation:spin .8s linear infinite;flex-shrink:0}
.no-sig{text-align:center;padding:36px 20px;display:flex;flex-direction:column;align-items:center;gap:9px}
.no-sig p{font-size:12px;color:var(--muted)}
.drill-back{padding:4px 11px;border-radius:6px;background:var(--bg3);border:1px solid var(--border);color:var(--text2);font-size:12px;cursor:pointer;transition:.15s;font-family:var(--font)}
.drill-back:hover{color:var(--text);border-color:var(--accent)}
</style>
</head>
<body>

<!-- Loading overlay -->
<div id="lo">
  <div class="lo-logo">SG</div>
  <div class="lo-h">Scanner Gun</div>
  <div class="lo-s">Loading market data&hellip;</div>
  <div class="lo-groups" id="lo-groups">
    <div class="lo-g"><div class="lo-gh"><span class="lo-gn">Thai SET</span><span class="lo-gp" id="lo-thai-pct">0%</span></div><div class="lo-track"><div class="lo-fill lo-thai" id="lo-thai-bar"></div></div></div>
    <div class="lo-g"><div class="lo-gh"><span class="lo-gn">US S&P 500</span><span class="lo-gp" id="lo-us-pct">0%</span></div><div class="lo-track"><div class="lo-fill lo-us" id="lo-us-bar"></div></div></div>
    <div class="lo-g"><div class="lo-gh"><span class="lo-gn">Crypto</span><span class="lo-gp" id="lo-crypto-pct">0%</span></div><div class="lo-track"><div class="lo-fill lo-crypto" id="lo-crypto-bar"></div></div></div>
    <div class="lo-g"><div class="lo-gh"><span class="lo-gn">ETF</span><span class="lo-gp" id="lo-etf-pct">0%</span></div><div class="lo-track"><div class="lo-fill lo-etf" id="lo-etf-bar"></div></div></div>
  </div>
</div>

<!-- Nav -->
<nav>
  <div class="n-logo">SG</div>
  <span class="n-name">Scanner Gun<span class="n-ver">v3</span></span>
  <div class="n-tabs">
    <button class="n-tab on" onclick="switchTab('scanner')">📡 Scanner</button>
    <button class="n-tab" onclick="switchTab('portfolio')">💼 Portfolio</button>
    <button class="n-tab" onclick="switchTab('watchlist')">👀 Watchlist</button>
  </div>
  <div class="n-right">
    <span class="n-dot"></span>
    <span class="n-rescan" id="n-rescan"></span>
    <span class="n-clock" id="n-clock"></span>
  </div>
</nav>

<!-- Layout -->
<div class="layout" id="layout">
  <aside id="sidebar">
    <!-- Scanner controls (shown when tab=scanner) -->
    <div id="sb-scanner">
      <div class="sb-section">
        <div class="sb-lbl">Group</div>
        <div class="g-grid">
          <button class="g-btn on" onclick="setGroup('thai')"><div class="g-icon">🇹🇭</div><div class="g-name">Thai</div><div class="g-cnt">~800</div></button>
          <button class="g-btn" onclick="setGroup('us')"><div class="g-icon">🇺🇸</div><div class="g-name">US</div><div class="g-cnt">~500</div></button>
          <button class="g-btn" onclick="setGroup('crypto')"><div class="g-icon">₿</div><div class="g-name">Crypto</div><div class="g-cnt">~30</div></button>
          <button class="g-btn" onclick="setGroup('etf')"><div class="g-icon">📊</div><div class="g-name">ETF</div><div class="g-cnt">~30</div></button>
        </div>
      </div>
      <div class="sb-section">
        <div class="sb-lbl">Settings</div>
        <div class="ctrl-row">
          <div class="ctrl-lbl">Period</div>
          <select id="period-sel" onchange="S.period=this.value">
            <option value="6mo">6 months</option>
            <option value="1y">1 year</option>
            <option value="2y" selected>2 years</option>
            <option value="5y">5 years</option>
          </select>
        </div>
        <div class="ctrl-row">
          <div class="ctrl-lbl">Max Signal Age (days)</div>
          <input type="number" id="age-inp" value="3" min="1" max="365" onchange="S.maxAge=parseInt(this.value)||3">
        </div>
      </div>
      <div class="sb-section">
        <div class="ctrl-lbl">Signal Method <b>instant ⚡</b></div>
        <div class="m-grid">
          <button class="m-btn on" onclick="setMethod('cdc')">CDC V3</button>
          <button class="m-btn" onclick="setMethod('cdc_strict')">Strict</button>
          <button class="m-btn" onclick="setMethod('macd')">MACD</button>
          <button class="m-btn" onclick="setMethod('rsi')">RSI(14)</button>
        </div>
        <div class="hint" id="method-hint">BUY เมื่อ EMA12 ตัด EMA26 ขึ้น (DC2Invest standard)</div>
      </div>
      <div class="sb-section">
        <button class="btn-scan" id="scan-btn" onclick="startScan()">⚡ Scan Now</button>
        <div class="pbar-wrap" id="pbar-wrap" style="display:none">
          <div class="pbar-track"><div class="pbar-fill" id="pbar-fill"></div></div>
          <div class="pbar-info"><span id="pbar-txt">0%</span><span id="pbar-cnt"></span></div>
        </div>
      </div>
    </div>
    <!-- Legend always visible -->
    <div class="sb-section">
      <div class="sb-lbl">Zone Legend</div>
      <div class="leg-list">
        <div class="leg-row"><span class="leg-dot" style="background:#22d9a0"></span><span>Strong Bull</span></div>
        <div class="leg-row"><span class="leg-dot" style="background:#38bdf8"></span><span>Pullback</span></div>
        <div class="leg-row"><span class="leg-dot" style="background:#a3e635"></span><span>Weak Bull</span></div>
        <div class="leg-row"><span class="leg-dot" style="background:#fbbf24"></span><span>Weak Bear</span></div>
        <div class="leg-row"><span class="leg-dot" style="background:#f97316"></span><span>Bear Rally</span></div>
        <div class="leg-row"><span class="leg-dot" style="background:#f0005c"></span><span>Strong Bear</span></div>
      </div>
    </div>
  </aside>
  <main id="main">
    <div class="hero"><div class="hero-ico">📡</div><h2>Ready to Scan</h2><p>Select a group and click Scan Now.</p></div>
  </main>
</div>

<!-- Add Position Modal -->
<div class="modal-bg" id="add-modal">
  <div class="modal">
    <h3>Add Position</h3>
    <div class="fr"><label>Ticker</label><input id="m-ticker" placeholder="e.g. AAPL, PTT.BK" style="text-transform:uppercase;font-family:var(--mono)"></div>
    <div class="fr"><label>Buy Price</label><input type="number" id="m-price" step="0.01" placeholder="0.00"></div>
    <div class="fr"><label>Quantity</label><input type="number" id="m-qty" step="1" placeholder="0"></div>
    <div class="fr"><label>Buy Date</label><input type="date" id="m-date"></div>
    <div class="fr"><label>Note (optional)</label><input id="m-note" placeholder="Optional note"></div>
    <div class="m-btns">
      <button class="m-cancel" onclick="closeModal()">Cancel</button>
      <button class="m-ok" onclick="addPosition()">Add</button>
    </div>
  </div>
</div>

<script>
// ─── Constants ─────────────────────────────────────────────────
const ZC = {'Strong Bull':'#22d9a0','Pullback':'#38bdf8','Weak Bull':'#a3e635','Weak Bear':'#fbbf24','Bear Rally':'#f97316','Strong Bear':'#f0005c'};
const ZB = {'Strong Bull':'rgba(34,217,160,.11)','Pullback':'rgba(56,189,248,.11)','Weak Bull':'rgba(163,230,53,.11)','Weak Bear':'rgba(251,191,36,.11)','Bear Rally':'rgba(249,115,22,.11)','Strong Bear':'rgba(240,0,92,.11)'};
const ZO = ['Strong Bull','Pullback','Weak Bull','Weak Bear','Bear Rally','Strong Bear'];
const METHODS = {
  cdc:        {label:'CDC V3',      hint:'BUY เมื่อ EMA12 ตัด EMA26 ขึ้น (DC2Invest standard)'},
  cdc_strict: {label:'CDC Strict',  hint:'BUY เฉพาะตอน zone เปลี่ยนเป็น Strong Bull'},
  macd:       {label:'MACD Signal', hint:'BUY เมื่อ MACD line ตัด Signal line ขึ้น'},
  rsi:        {label:'RSI(14)',      hint:'BUY เมื่อ RSI ข้ามผ่าน 30 ขึ้น (Oversold exit)'},
};
const PALLETE = ['#3b82f6','#22d9a0','#fbbf24','#f97316','#a78bfa','#f0005c','#38bdf8','#84cc16','#fb7185','#34d399'];

// ─── App State ─────────────────────────────────────────────────
const S = {
  tab:'scanner', group:'thai', period:'2y', maxAge:3, method:'cdc',
  results:[], scanning:false, progress:0, scanned:0, total:0,
  ts:null, fromCache:false, activeZone:'all',
  sortCol:'zone', sortDir:'asc',
  currency:'USD', fxRate:35, portfolioDrill:null,
  expandedTicker:null, infoCache:{}, watchlisted:new Set(), prevBuys:null, prevSells:null, prevFresh:null,
  portChart:null,
};

// ─── Helpers ───────────────────────────────────────────────────
const api = (u,o) => fetch(u,o).then(r=>r.json());
const fmtP = p => p==null?'—':p>=1000?p.toLocaleString('en',{minimumFractionDigits:2,maximumFractionDigits:2}):p>=1?p.toFixed(2):p.toFixed(4);
const fmtPct = p => p==null?'—':(p>=0?'+':'')+p.toFixed(2)+'%';
const fmtV = (v,sym,mul) => v==null?'—':sym+Math.round(v*mul).toLocaleString();

function getSig(r,m){
  return (r.signals&&r.signals[m])||{last_action:r.last_action,last_date:r.last_date,last_price:r.last_price,signal_age:r.signal_age};
}

function spark(closes,w=78,h=34){
  if(!closes||closes.length<2) return '<span style="color:var(--muted);font-size:10px">—</span>';
  const pts=closes.slice(-30);
  const mn=Math.min(...pts),mx=Math.max(...pts),rng=mx-mn||1;
  const xs=pts.map((_,i)=>(i/(pts.length-1))*w);
  const ys=pts.map(v=>h-((v-mn)/rng)*h);
  const d=xs.map((x,i)=>(i?'L':'M')+x.toFixed(1)+','+ys[i].toFixed(1)).join('');
  const c=pts[pts.length-1]>=pts[0]?'#22d9a0':'#f0005c';
  return `<svg class="spark" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}"><path d="${d}" fill="none" stroke="${c}" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/><circle cx="${xs[xs.length-1].toFixed(1)}" cy="${ys[ys.length-1].toFixed(1)}" r="2" fill="${c}"/></svg>`;
}

function zbadge(z){
  if(!z) return '<span style="color:var(--muted)">—</span>';
  const c=ZC[z]||'#4a6275';
  return `<span class="zbadge" style="color:${c};border:0.5px solid ${c}40;background:${c}0d"><span style="width:6px;height:6px;border-radius:50%;background:${c};display:inline-block;flex-shrink:0"></span>${z}</span>`;
}

function sigbadge(a,age){
  if(!a) return '<span class="sig-badge sig-n">—</span>';
  const cls=a==='BUY'?'sig-b':'sig-s';
  const arr=a==='BUY'?'↑':'↓';
  let ageHtml='';
  if(age!=null){
    const ageCls=age<=1?'age-fresh':age<=3?'age-ok':'age-old';
    ageHtml=`<span class="age-pill ${ageCls}">${age}d</span>`;
  }
  return `<span class="sig-badge ${cls}">${arr} ${a}${ageHtml}</span>`;
}

// ─── Tab switching ─────────────────────────────────────────────
function switchTab(t){
  S.tab=t;
  document.querySelectorAll('.n-tab').forEach((b,i)=>{
    b.classList.toggle('on',['scanner','portfolio','watchlist'][i]===t);
  });
  document.getElementById('sb-scanner').style.display=t==='scanner'?'':'none';
  if(t==='scanner') renderScanner();
  else if(t==='portfolio') renderPortfolio();
  else renderWatchlist();
}

// ─── Group / Method ────────────────────────────────────────────
function setGroup(g){
  S.group=g; S.activeZone='all'; S.sortCol='zone'; S.sortDir='asc';
  document.querySelectorAll('.g-btn').forEach(b=>b.classList.remove('on'));
  const idx={thai:0,us:1,crypto:2,etf:3}[g];
  document.querySelectorAll('.g-btn')[idx]?.classList.add('on');
  // Load cache for this group
  api('/api/cache?group='+g).then(d=>{
    if(d.exists&&d.results){S.prevBuys=S.results.length?S.results.filter(r=>getSig(r,S.method).last_action==='BUY').length:null;S.prevSells=S.results.length?S.results.filter(r=>getSig(r,S.method).last_action==='SELL').length:null;S.prevFresh=S.results.length?S.results.filter(r=>{const s=getSig(r,S.method);return s.signal_age!=null&&s.signal_age<=3;}).length:null;S.results=d.results;S.ts=d.timestamp;S.fromCache=true;}
    else{S.results=[];S.ts=null;S.fromCache=false;}
    renderScanner();
  }).catch(()=>{});
}

function setMethod(m){
  S.method=m;
  document.querySelectorAll('.m-btn').forEach((b,i)=>{
    b.classList.toggle('on',['cdc','cdc_strict','macd','rsi'][i]===m);
  });
  const h=document.getElementById('method-hint');
  if(h) h.textContent=METHODS[m]?.hint||'';
  if(S.results.length) renderScanner();
}

// ─── Scan ──────────────────────────────────────────────────────
let _pollId=null;
function startScan(){
  if(S.scanning) return;
  S.scanning=true; S.results=[]; S.progress=0; S.scanned=0;
  document.getElementById('scan-btn').disabled=true;
  document.getElementById('scan-btn').textContent='⏳ Scanning…';
  document.getElementById('pbar-wrap').style.display='block';
  document.getElementById('main').innerHTML=`<div class="scan-view"><div class="ring-wrap"><div class="ring"></div><div class="ring2"></div><span class="scan-pct" id="sp">0%</span></div><div class="scan-txt" id="st">Preparing…</div><div style="width:240px"><div class="pbar-track"><div class="pbar-fill" id="sf" style="width:0%"></div></div></div></div>`;
  api('/api/scan',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({group:S.group,period:S.period,days:S.maxAge})}).then(d=>{
    S.total=d.total;
    _pollId=setInterval(()=>{
      api('/api/progress/'+d.scan_id).then(st=>{
        const sp=document.getElementById('sp'),sf=document.getElementById('sf'),stxt=document.getElementById('st');
        if(sp) sp.textContent=st.progress+'%';
        if(sf) sf.style.width=st.progress+'%';
        if(stxt) stxt.textContent=`Scanning ${st.scanned}/${st.total} tickers…`;
        document.getElementById('pbar-fill').style.width=st.progress+'%';
        document.getElementById('pbar-txt').textContent=st.progress+'%';
        document.getElementById('pbar-cnt').textContent=`${st.scanned}/${st.total}`;
        if(st.done){
          clearInterval(_pollId);
          S.scanning=false; S.results=st.results; S.fromCache=false; S.ts=new Date().toISOString(); S.activeZone='all';
          document.getElementById('scan-btn').disabled=false;
          document.getElementById('scan-btn').textContent='⚡ Scan Now';
          document.getElementById('pbar-wrap').style.display='none';
          renderScanner();
        }
      });
    },600);
  }).catch(()=>{S.scanning=false;document.getElementById('scan-btn').disabled=false;document.getElementById('scan-btn').textContent='⚡ Scan Now';});
}

// ─── Sort ──────────────────────────────────────────────────────
function sortRows(rows,col,dir,method){
  return [...rows].sort((a,b)=>{
    const sa=getSig(a,method),sb=getSig(b,method);
    let va,vb;
    if(col==='zone'){va=ZO.indexOf(a.zone);vb=ZO.indexOf(b.zone);}
    else if(col==='ticker'){return dir==='asc'?a.ticker.localeCompare(b.ticker):b.ticker.localeCompare(a.ticker);}
    else if(col==='price'){va=a.price||0;vb=b.price||0;}
    else if(col==='age'){va=sa.signal_age??9999;vb=sb.signal_age??9999;}
    else if(col==='spread'){va=a.spread_pct||0;vb=b.spread_pct||0;}
    else{va=0;vb=0;}
    return dir==='asc'?va-vb:vb-va;
  });
}

function thSort(col,label){
  const active=S.sortCol===col;
  const cls=active?(S.sortDir==='asc'?'sa':'sd'):'';
  return `<th class="${cls}" onclick="doSort('${col}')">${label}</th>`;
}

function doSort(col){
  if(S.sortCol===col) S.sortDir=S.sortDir==='asc'?'desc':'asc';
  else{S.sortCol=col;S.sortDir='asc';}
  renderScanner();
}


// ─── Ticker Info Accordion ──────────────────────────────────────
function fmtM(n){if(n==null)return '—';if(n>=1e12)return '$'+(n/1e12).toFixed(2)+'T';if(n>=1e9)return '$'+(n/1e9).toFixed(1)+'B';if(n>=1e6)return '$'+(n/1e6).toFixed(0)+'M';return '$'+n.toLocaleString();}
function fmtPct2(n){return n==null?'—':(n*100).toFixed(1)+'%';}

function addToWatchlist(ticker,btnId,e){
  e.stopPropagation();
  api('/api/watchlist/add',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ticker})}).then(()=>{
    S.watchlisted.add(ticker);
    const btn=document.getElementById(btnId);
    if(btn){btn.textContent='✓ Added';btn.classList.add('added');btn.disabled=true;}
  }).catch(()=>{alert('Failed to add '+ticker);});
}

function toggleExpand(ticker,rowId){
  const existing=document.getElementById('exp-'+rowId);
  if(existing){existing.remove();if(S.expandedTicker===ticker){S.expandedTicker=null;return;}}
  else{const old=document.querySelector('.exp-row');if(old)old.remove();}
  S.expandedTicker=ticker;
  const row=document.getElementById(rowId);
  if(!row)return;
  const cols=row.querySelectorAll('td').length;
  const expRow=document.createElement('tr');
  expRow.className='exp-row';expRow.id='exp-'+rowId;
  expRow.innerHTML=`<td colspan="${cols}"><div class="exp-load"><div class="exp-spin"></div>กำลังโหลดข้อมูล ${ticker}…</div></td>`;
  row.after(expRow);

  if(S.infoCache[ticker]){renderExpand(expRow,cols,S.infoCache[ticker]);return;}
  api('/api/ticker-info/'+encodeURIComponent(ticker)).then(d=>{
    S.infoCache[ticker]=d;
    renderExpand(expRow,cols,d);
  }).catch(()=>{expRow.querySelector('td').innerHTML='<div class="exp-load">Failed to load info.</div>';});
}

function buildThaiSummary(d){
  const parts=[];
  // Sector/Industry map to Thai
  const sectorTH={'Technology':'เทคโนโลยี','Healthcare':'สุขภาพ','Financial Services':'การเงิน',
    'Consumer Cyclical':'สินค้าผู้บริโภค (Cyclical)','Consumer Defensive':'สินค้าผู้บริโภค (Defensive)',
    'Energy':'พลังงาน','Industrials':'อุตสาหกรรม','Basic Materials':'วัตถุดิบ',
    'Real Estate':'อสังหาริมทรัพย์','Communication Services':'สื่อสาร','Utilities':'สาธารณูปโภค',
    'Cryptocurrency':'คริปโตเคอร์เรนซี','ETF':'กองทุน ETF'};
  const sec=sectorTH[d.sector]||d.sector||'';
  const ind=d.industry||'';
  const cty=d.country||'';
  const emp=d.employees;

  // Sentence 1: who they are
  let s1=`${d.name} `;
  if(sec) s1+=`ดำเนินธุรกิจในกลุ่ม${sec}`;
  if(ind&&ind!==d.sector) s1+=` ด้าน ${ind}`;
  if(cty) s1+=` ตั้งอยู่ที่ ${cty}`;
  if(emp) s1+=` มีพนักงานทั้งหมด ${emp.toLocaleString()} คน`;
  parts.push(s1.trim()+'.');

  // Sentence 2: financials
  const rev=d.totalRevenue,mg=d.profitMargins,rg=d.revenueGrowth,eg=d.earningsGrowth;
  let s2='';
  if(rev) s2+=`รายได้รวม ${fmtM(rev)}`;
  if(mg!=null) s2+=(s2?' ':'')+`อัตรากำไรสุทธิ ${fmtPct2(mg)}`;
  if(rg!=null){
    const dir=rg>=0?'เติบโต':'ลดลง';
    s2+=(s2?' ':'')+`รายได้${dir} ${Math.abs(rg*100).toFixed(1)}% YoY`;
  }
  if(eg!=null){
    const dir=eg>=0?'เติบโต':'ลดลง';
    s2+=(s2?', ':'')+`กำไร${dir} ${Math.abs(eg*100).toFixed(1)}%`;
  }
  if(s2) parts.push(s2+'.');

  // Sentence 3: ROE / debt
  let s3='';
  if(d.roe!=null) s3+=`ผลตอบแทนต่อผู้ถือหุ้น (ROE) ${fmtPct2(d.roe)}`;
  if(d.debtToEquity!=null) s3+=(s3?' ':'')+`D/E Ratio ${d.debtToEquity.toFixed(1)}`;
  if(s3) parts.push(s3+'.');

  // Sentence 4: analyst
  const rec=d.recommendation||'';
  const recTH={'strong_buy':'ซื้อทันที','buy':'แนะนำซื้อ','hold':'ถือ','sell':'ขาย','strong_sell':'ขายทันที'};
  if(rec){
    let s4=`นักวิเคราะห์แนะนำ: ${recTH[rec]||rec}`;
    if(d.targetMeanPrice) s4+=` ราคาเป้าหมายเฉลี่ย $${d.targetMeanPrice.toFixed(2)}`;
    parts.push(s4+'.');
  }

  return parts.join(' ');
}

function renderExpand(expRow,cols,d){
  if(d.error){expRow.querySelector('td').innerHTML=`<div class="exp-load">ไม่สามารถโหลดข้อมูลได้: ${d.error}</div>`;return;}
  const rec=d.recommendation||'';
  const recCls=rec.includes('buy')?'rec-buy':rec.includes('sell')?'rec-sell':'rec-hold';
  const recTH={'strong_buy':'ซื้อทันที','buy':'แนะนำซื้อ','hold':'ถือ','sell':'ขาย','strong_sell':'ขายทันที'};
  const recLabel=recTH[rec]||rec.replace(/_/g,' ').toUpperCase()||'—';
  const website=d.website?`<a href="${d.website}" target="_blank" style="color:var(--accent2);text-decoration:none">${d.website.replace(/https?:\/\//,'').split('/')[0]}</a>`:'';
  const thaiSummary=buildThaiSummary(d);
  const cards=[
    {l:'มูลค่าตลาด',v:fmtM(d.marketCap)},
    {l:'P/E (ปัจจุบัน)',v:d.trailingPE?d.trailingPE.toFixed(1)+'x':'—'},
    {l:'P/E (คาดการณ์)',v:d.forwardPE?d.forwardPE.toFixed(1)+'x':'—'},
    {l:'กำไรต่อหุ้น (EPS)',v:d.eps?'$'+d.eps.toFixed(2):'—'},
    {l:'รายได้รวม',v:fmtM(d.totalRevenue)},
    {l:'การเติบโตรายได้',v:fmtPct2(d.revenueGrowth)},
    {l:'อัตรากำไรสุทธิ',v:fmtPct2(d.profitMargins)},
    {l:'ROE',v:fmtPct2(d.roe)},
  ].map(c=>`<div class="exp-card"><div class="exp-cl">${c.l}</div><div class="exp-cv">${c.v}</div></div>`).join('');
  expRow.querySelector('td').innerHTML=`<div class="exp-box">
    <div class="exp-top">
      <div style="flex:1;min-width:0">
        <div class="exp-name">${d.name}</div>
        <div class="exp-meta">
          ${d.sector?`<span>📌 ${d.sector}</span>`:''}
          ${d.industry?`<span>🏭 ${d.industry}</span>`:''}
          ${d.country?`<span>🌏 ${d.country}</span>`:''}
          ${d.employees?`<span>👥 ${d.employees.toLocaleString()} คน</span>`:''}
          ${website}
        </div>
      </div>
    </div>
    <p class="exp-sum" style="margin-bottom:14px">${thaiSummary}</p>
    <div class="exp-grid">${cards}</div>
    <div class="exp-foot" style="margin-top:10px">
      ${rec?`<span>นักวิเคราะห์: <span class="rec-badge ${recCls}">${recLabel}</span></span>`:''}
      ${d.targetMeanPrice?`<span style="margin-left:10px">เป้าหมาย: <b style="color:var(--buy)">$${d.targetMeanPrice.toFixed(2)}</b></span>`:''}
      ${d['52wHigh']?`<span style="margin-left:10px;color:var(--muted)">ช่วง 52w: $${d['52wLow']?.toFixed(2)} – $${d['52wHigh']?.toFixed(2)}</span>`:''}
      ${d.dividendYield?`<span style="margin-left:10px;color:var(--muted)">เงินปันผล: ${(d.dividendYield*100).toFixed(2)}%</span>`:''}
      ${d.beta?`<span style="margin-left:10px;color:var(--muted)">Beta: ${d.beta.toFixed(2)}</span>`:''}
    </div>
  </div>`;
}

// ─── Scanner Render ────────────────────────────────────────────
function renderScanner(){
  const main=document.getElementById('main');
  if(S.scanning) return;
  if(!S.results.length){
    main.innerHTML=`<div class="hero"><div class="hero-ico">📡</div><h2>Ready to Scan</h2><p>Select a group and click Scan Now.</p></div>`;
    return;
  }

  const m=S.method;
  const filtered=(S.activeZone==='all'?S.results:S.results.filter(r=>r.zone===S.activeZone))
    .filter(r=>{const s=getSig(r,m);return s.signal_age==null||s.signal_age<=S.maxAge;});
  const buys=sortRows(filtered.filter(r=>getSig(r,m).last_action==='BUY'),S.sortCol,S.sortDir,m);
  const sells=sortRows(filtered.filter(r=>getSig(r,m).last_action==='SELL'),S.sortCol,S.sortDir,m);

  const allFresh=S.results.filter(r=>{const s=getSig(r,m);return s.signal_age!=null&&s.signal_age<=3;});
  const allBuys=S.results.filter(r=>getSig(r,m).last_action==='BUY');
  const allSells=S.results.filter(r=>getSig(r,m).last_action==='SELL');

  const tsStr=S.ts?new Date(S.ts).toLocaleString('th-TH',{hour:'2-digit',minute:'2-digit',day:'2-digit',month:'short'}):'';
  const grpNames={thai:'🇹🇭 Thai',us:'🇺🇸 US',crypto:'₿ Crypto',etf:'📊 ETF'};

  // Zone filter bar
  const zoneCounts={all:S.results.length};
  ZO.forEach(z=>{zoneCounts[z]=S.results.filter(r=>r.zone===z).length;});
  const zonePills=[{k:'all',l:'All',c:'#60a5fa'},...ZO.map(z=>({k:z,l:z,c:ZC[z]}))];
  const zfHtml=zonePills.filter(z=>z.k==='all'||zoneCounts[z.k]>0).map(z=>{
    const on=S.activeZone===z.k;
    const style=on?`background:${z.c}18;border-color:${z.c}55;color:${z.c}`:'';
    return `<button class="zf-btn${on?' on':''}" style="${style}" onclick="setZone('${z.k}')"><span class="zf-dot" style="background:${z.c}"></span>${z.l} <span style="opacity:.6">${zoneCounts[z.k]||0}</span></button>`;
  }).join('');

  function buildTable(rows,type,title){
    if(!rows.length) return '';
    const cls=type==='buy'?'b':'s';
    const rows_html=rows.map(r=>{
      const sig=getSig(r,m);
      const sym=r.ticker.replace('.BK','').replace('-USD','');
      const zc=ZC[r.zone]||'#4a6275';
      const rid='row-'+r.ticker.replace(/[^a-zA-Z0-9]/g,'_');
      return `<tr id="${rid}" style="border-left:3px solid ${zc}20;cursor:pointer" onclick="toggleExpand('${r.ticker}','${rid}')">
        <td><div class="tc"><div class="ava">${sym.slice(0,4)}</div><div><div class="tsym">${r.ticker}</div><div class="texch">${r.zone||''}</div></div></div></td>
        <td>${zbadge(r.zone)}</td>
        <td class="pcell">${fmtP(r.price)}</td>
        <td>${sigbadge(sig.last_action,sig.signal_age)}</td>
        <td class="spcell">${r.spread_pct!=null?(r.spread_pct>=0?'+':'')+r.spread_pct.toFixed(2)+'%':'—'}</td>
        <td>${spark(r.closes)}</td>
        <td onclick="event.stopPropagation()"><button id="wlbtn-${rid}" class="wl-row-btn${S.watchlisted.has(r.ticker)?' added':''}" onclick="addToWatchlist('${r.ticker}','wlbtn-${rid}',event)" ${S.watchlisted.has(r.ticker)?'disabled':''}>${S.watchlisted.has(r.ticker)?'✓ Added':'+ Watchlist'}</button></td>
      </tr>`;
    }).join('');
    return `<div class="section"><div class="sec-hd"><div class="sec-ico ${cls}">${type==='buy'?'▲':'▼'}</div><span class="sec-title ${cls}">${title}</span><span class="sec-cnt ${cls}">${rows.length}</span></div>
      <div class="tbl-wrap"><table><thead><tr>${thSort('ticker','Ticker')}${thSort('zone','Zone')}${thSort('price','Price')}${thSort('age','Signal')}${thSort('spread','Spread')}<th>30d</th><th></th></tr></thead><tbody>${rows_html}</tbody></table></div></div>`;
  }

  const noSig=!buys.length&&!sells.length?`<div class="no-sig"><div style="font-size:30px;opacity:.4">🔍</div><p>No signals for current filter.</p></div>`:'';

  main.innerHTML=`
    <div class="res-hd">
      <div class="res-title">${grpNames[S.group]||S.group} Scanner</div>
      <div class="res-meta">${S.fromCache?`<span class="live-dot" style="background:#fbbf24;box-shadow:0 0 5px #fbbf24"></span><span>Cached</span>`:`<span class="live-dot"></span><span>Live</span>`} <span>${tsStr}</span> <span>· ${S.results.length} stocks · ${METHODS[m]?.label||m}</span></div>
    </div>
    <div class="stats">
      <div class="stat tot"><div class="stat-ico">📡</div><div class="stat-n">${S.results.length}</div><div class="stat-l">Total Scanned</div></div>
      <div class="stat fre"><div class="stat-ico">⚡</div><div class="stat-n">${allFresh.length}</div><div class="stat-l">Fresh (≤3d)</div>${S.prevFresh!=null?`<div class="stat-delta">${allFresh.length>=S.prevFresh?'▲':'▼'} ${Math.abs(allFresh.length-(S.prevFresh||0))} vs รอบก่อน</div>`:''}</div>
      <div class="stat buy"><div class="stat-ico">📈</div><div class="stat-n">${allBuys.length}</div><div class="stat-l">BUY Signals</div>${S.prevBuys!=null?`<div class="stat-delta">${allBuys.length>=S.prevBuys?'▲':'▼'} ${Math.abs(allBuys.length-(S.prevBuys||0))} vs รอบก่อน</div>`:''}</div>
      <div class="stat sel"><div class="stat-ico">📉</div><div class="stat-n">${allSells.length}</div><div class="stat-l">SELL Signals</div>${S.prevSells!=null?`<div class="stat-delta">${allSells.length>=S.prevSells?'▲':'▼'} ${Math.abs(allSells.length-(S.prevSells||0))} vs รอบก่อน</div>`:''}</div>
    </div>
    <div class="zone-filter">${zfHtml}</div>
    ${buildTable(buys,'buy','BUY Signals')}
    ${buildTable(sells,'sell','SELL Signals')}
    ${noSig}
  `;
}

function setZone(z){
  S.activeZone=z; renderScanner();
}

// ─── Portfolio ─────────────────────────────────────────────────
let _portPositions=[];
function renderPortfolio(){
  const main=document.getElementById('main');
  main.innerHTML=`<div class="hero"><div class="hero-ico" style="animation:none">⏳</div><h2>Loading portfolio…</h2></div>`;
  Promise.all([api('/api/portfolio'),api('/api/exchange-rate')]).then(([pos,fx])=>{
    _portPositions=pos;
    S.fxRate=fx.thb_per_usd||35;
    S.portDrill=null;
    _renderPortContent();
  }).catch(()=>{main.innerHTML=`<div class="hero"><div class="hero-ico">⚠️</div><h2>Failed to load</h2></div>`;});
}

function _renderPortContent(){
  const main=document.getElementById('main');
  if(!_portPositions.length){
    main.innerHTML=`<div class="port-bar"><button class="add-btn" onclick="openModal()">+ Add Position</button></div><div class="hero"><div class="hero-ico">💼</div><h2>No positions yet</h2><p>Add your first position to start tracking.</p></div>`;
    return;
  }
  if(S.portDrill){
    _renderDrill(S.portDrill);
    return;
  }
  const mul=S.currency==='THB'?S.fxRate:1,sym=S.currency==='THB'?'฿':'$';
  const totalMv=_portPositions.reduce((s,p)=>s+(p.market_value||0)*mul,0);
  const totalCost=_portPositions.reduce((s,p)=>s+(p.total_cost||0)*mul,0);
  const totalPl=totalMv-totalCost;
  const plPct=totalCost>0?totalPl/totalCost*100:0;
  const winning=_portPositions.filter(p=>(p.pl_pct||0)>0).length;

  const rows=_portPositions.map(p=>{
    const zc=ZC[p.zone]||'#4a6275';
    const isSell=p.sell_alert;
    const mv=fmtV(p.market_value,sym,mul);
    const pa=fmtV(p.pl_amount,sym,mul);
    return `<tr class="${isSell?'sell-row':''}" style="border-left:3px solid ${zc}22;cursor:pointer" onclick="drillPort('${p.ticker}')">
      <td><div class="tc"><div class="ava">${p.ticker.slice(0,4)}</div><div><div class="tsym">${p.ticker}</div><div class="texch">${p.lot_count} lot${p.lot_count!==1?'s':''}</div></div></div></td>
      <td>${zbadge(p.zone)}</td>
      <td class="pcell">${sym}${fmtP((p.avg_price||0)*mul)}</td>
      <td style="font-family:var(--mono)">${p.total_qty}</td>
      <td class="pcell">${mv}</td>
      <td class="${(p.pl_pct||0)>=0?'pl-p':'pl-n'}">${fmtPct(p.pl_pct)}</td>
      <td class="${(p.pl_amount||0)>=0?'pl-p':'pl-n'}">${pa}</td>
      <td>${sigbadge(p.last_action,p.signal_age)}${isSell?'<span class="sell-tag">⚠ SELL</span>':''}</td>
    </tr>`;
  }).join('');

  // Donut chart data
  const chartData=_portPositions.map((p,i)=>({label:p.ticker,value:(p.market_value||0)*mul,color:PALLETE[i%PALLETE.length],pl:p.pl_pct}));

  main.innerHTML=`
    <div class="port-bar">
      <div class="cur-tog"><button class="cur-btn${S.currency==='USD'?' on':''}" onclick="setCur('USD')">USD</button><button class="cur-btn${S.currency==='THB'?' on':''}" onclick="setCur('THB')">THB</button></div>
      <span class="fx">1 USD = ฿${S.fxRate.toFixed(2)}</span>
      <button class="add-btn" onclick="openModal()">+ Add Position</button>
    </div>
    <div class="stats" style="margin-bottom:16px">
      <div class="stat tot"><div class="stat-n" style="font-size:18px">${sym}${Math.round(totalMv).toLocaleString()}</div><div class="stat-l">Market Value</div></div>
      <div class="stat ${totalPl>=0?'buy':'sel'}"><div class="stat-n" style="font-size:18px;color:${totalPl>=0?'var(--buy)':'var(--sell)'}">${totalPl>=0?'+':''}${sym}${Math.round(Math.abs(totalPl)).toLocaleString()}</div><div class="stat-l">P&L (${fmtPct(plPct)})</div></div>
      <div class="stat fre"><div class="stat-n">${_portPositions.length}</div><div class="stat-l">Positions</div></div>
      <div class="stat buy"><div class="stat-n">${winning}</div><div class="stat-l">Winning (${_portPositions.length>0?Math.round(winning/_portPositions.length*100):0}%)</div></div>
    </div>
    <div class="chart-card">
      <div><h3>Allocation</h3><div class="cw"><canvas id="port-chart" width="190" height="190"></canvas><div class="cc"><div class="cc-v" id="cc-v">${sym}${Math.round(totalMv).toLocaleString()}</div><div class="cc-l" id="cc-l">Total</div></div></div></div>
      <div class="cl" id="chart-legend">${chartData.map((d,i)=>`<div class="li" onmouseenter="hlChart(${i})" onmouseleave="hlChart(-1)"><span class="ld" style="background:${d.color}"></span><span class="ln">${d.label}</span><span class="lv">${sym}${Math.round(d.value).toLocaleString()}</span><span class="lp">${fmtPct(d.pl)}</span></div>`).join('')}</div>
    </div>
    <div class="tbl-wrap"><table>
      <thead><tr><th>Ticker</th><th>Zone</th><th>Avg Price</th><th>Qty</th><th>Mkt Value</th><th>P&L %</th><th>P&L Amt</th><th>Signal</th></tr></thead>
      <tbody>${rows}</tbody>
    </table></div>
  `;

  // Build donut chart
  if(S.portChart){S.portChart.destroy();S.portChart=null;}
  const ctx=document.getElementById('port-chart');
  if(ctx&&chartData.length){
    S.portChart=new Chart(ctx,{
      type:'doughnut',
      data:{labels:chartData.map(d=>d.label),datasets:[{data:chartData.map(d=>d.value),backgroundColor:chartData.map(d=>d.color),borderWidth:0,hoverOffset:5}]},
      options:{cutout:'72%',responsive:false,plugins:{legend:{display:false},tooltip:{enabled:false}},onHover:(_,els)=>hlChart(els.length?els[0].index:-1)},
    });
  }
}

function hlChart(i){
  document.querySelectorAll('.li').forEach((el,j)=>el.classList.toggle('hl',j===i));
  const mul=S.currency==='THB'?S.fxRate:1,sym=S.currency==='THB'?'฿':'$';
  const totalMv=_portPositions.reduce((s,p)=>s+(p.market_value||0)*mul,0);
  const ccv=document.getElementById('cc-v'),ccl=document.getElementById('cc-l');
  if(!ccv||!ccl) return;
  if(i<0){ccv.textContent=sym+Math.round(totalMv).toLocaleString();ccl.textContent='Total';}
  else{const p=_portPositions[i];ccv.textContent=fmtPct(p?.pl_pct);ccl.textContent=p?.ticker||'';}
}

function drillPort(ticker){
  S.portDrill=ticker; _renderDrill(ticker);
}

function _renderDrill(ticker){
  const main=document.getElementById('main');
  const p=_portPositions.find(x=>x.ticker===ticker);
  if(!p){S.portDrill=null;_renderPortContent();return;}
  const mul=S.currency==='THB'?S.fxRate:1,sym=S.currency==='THB'?'฿':'$';
  const lots=(p.lots||[]).map(l=>`<tr>
    <td style="font-family:var(--mono);font-size:11px;color:var(--muted)">${l.id}</td>
    <td class="pcell">${sym}${fmtP((l.buy_price||0)*mul)}</td>
    <td style="font-family:var(--mono)">${l.quantity}</td>
    <td style="font-size:12px;color:var(--text2)">${l.buy_date||'—'}</td>
    <td style="font-size:12px;color:var(--text2)">${l.note||'—'}</td>
    <td class="${(l.pl_pct||0)>=0?'pl-p':'pl-n'}">${fmtPct(l.pl_pct)}</td>
    <td class="${((l.pl_amount||0)*mul)>=0?'pl-p':'pl-n'}">${sym}${Math.round(Math.abs((l.pl_amount||0)*mul)).toLocaleString()}</td>
    <td><button class="del-btn" onclick="removeLot('${ticker}','${l.id}')">✕ Remove</button></td>
  </tr>`).join('');
  main.innerHTML=`
    <div style="display:flex;align-items:center;gap:10px;margin-bottom:18px">
      <button class="drill-back" onclick="S.portDrill=null;_renderPortContent()">← Back</button>
      <span style="font-size:17px;font-weight:700">${ticker}</span>
      ${zbadge(p.zone)}
      ${p.sell_alert?'<span class="sell-tag">⚠ SELL Alert</span>':''}
    </div>
    <div class="tbl-wrap"><table>
      <thead><tr><th>Lot ID</th><th>Buy Price</th><th>Qty</th><th>Date</th><th>Note</th><th>P&L %</th><th>P&L Amt</th><th></th></tr></thead>
      <tbody>${lots}</tbody>
    </table></div>`;
}

function removeLot(ticker,lot_id){
  if(!confirm('Remove this lot?')) return;
  api('/api/portfolio/remove-lot',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ticker,lot_id})}).then(()=>{
    renderPortfolio();
  });
}

function setCur(c){S.currency=c;_renderPortContent();}

// ─── Modal ─────────────────────────────────────────────────────
function openModal(){
  document.getElementById('m-date').value=new Date().toISOString().slice(0,10);
  document.getElementById('add-modal').classList.add('show');
}
function closeModal(){document.getElementById('add-modal').classList.remove('show');}
function addPosition(){
  const ticker=document.getElementById('m-ticker').value.trim().toUpperCase();
  const price=parseFloat(document.getElementById('m-price').value)||0;
  if(!ticker||!price){alert('Ticker and price required');return;}
  api('/api/portfolio/add',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({
    ticker,buy_price:price,quantity:parseFloat(document.getElementById('m-qty').value)||0,
    buy_date:document.getElementById('m-date').value,note:document.getElementById('m-note').value
  })}).then(()=>{closeModal();renderPortfolio();});
}

// ─── Watchlist ─────────────────────────────────────────────────
function renderWatchlist(){
  const main=document.getElementById('main');
  main.innerHTML=`<div class="res-hd"><div class="res-title">Watchlist</div></div><div class="wl-row"><input class="wl-in" id="wl-in" placeholder="Add ticker (e.g. AAPL, PTT.BK)" onkeydown="if(event.key==='Enter')wlAdd()"><button class="wl-add" onclick="wlAdd()">+ Add</button></div><div class="hero"><div class="hero-ico" style="animation:none">⏳</div><h2>Loading…</h2></div>`;
  api('/api/watchlist').then(items=>{
    if(!items.length){
      document.getElementById('main').innerHTML=document.getElementById('main').innerHTML.replace(/<div class="hero">.*<\/div>/s,'<div class="hero"><div class="hero-ico">👀</div><h2>Watchlist empty</h2><p>Add tickers above.</p></div>');
      return;
    }
    const rows=items.map(w=>{
      const zc=ZC[w.zone]||'#4a6275';
      return `<tr style="border-left:3px solid ${zc}22">
        <td><div class="tc"><div class="ava">${w.ticker.slice(0,4)}</div><div><div class="tsym">${w.ticker}</div><div class="texch">${w.added_date||''}</div></div></div></td>
        <td>${zbadge(w.zone)}</td>
        <td class="pcell">${fmtP(w.price)}</td>
        <td>${sigbadge(w.last_action,w.signal_age)}</td>
        <td class="spcell">${w.spread_pct!=null?(w.spread_pct>=0?'+':'')+w.spread_pct.toFixed(2)+'%':'—'}</td>
        <td>${spark(w.closes)}</td>
        <td><button class="del-btn" onclick="wlRemove('${w.ticker}')">✕</button></td>
      </tr>`;
    }).join('');
    const main=document.getElementById('main');
    main.innerHTML=`<div class="res-hd"><div class="res-title">Watchlist</div><div class="res-meta">${items.length} symbols</div></div>
      <div class="wl-row"><input class="wl-in" id="wl-in" placeholder="Add ticker (e.g. AAPL, PTT.BK)" onkeydown="if(event.key==='Enter')wlAdd()"><button class="wl-add" onclick="wlAdd()">+ Add</button></div>
      <div class="tbl-wrap"><table><thead><tr><th>Ticker</th><th>Zone</th><th>Price</th><th>Signal</th><th>Spread</th><th>30d</th><th></th></tr></thead><tbody>${rows}</tbody></table></div>`;
  }).catch(()=>{});
}

function wlAdd(){
  const inp=document.getElementById('wl-in');
  if(!inp) return;
  const t=inp.value.trim().toUpperCase();
  if(!t) return;
  api('/api/watchlist/add',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ticker:t})}).then(()=>{inp.value='';renderWatchlist();});
}
function wlRemove(ticker){
  if(!confirm('Remove '+ticker+'?')) return;
  api('/api/watchlist/remove',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ticker})}).then(()=>renderWatchlist());
}

// ─── Startup loading overlay ────────────────────────────────────
function pollStartup(){
  const keys=['thai','us','crypto','etf'];
  const poll=setInterval(()=>{
    api('/api/startup-status').then(d=>{
      if(d.groups){
        keys.forEach((k,i)=>{
          const g=d.groups[i];
          const bar=document.getElementById('lo-'+k+'-bar');
          const pct=document.getElementById('lo-'+k+'-pct');
          if(bar) bar.style.width=(g?.progress||0)+'%';
          if(pct) pct.textContent=g?.done?'✓ Done':(g?.progress||0)+'%';
        });
      }
      if(d.done){
        clearInterval(poll);
        setTimeout(()=>{
          const lo=document.getElementById('lo');
          if(lo){lo.classList.add('gone');setTimeout(()=>lo.remove(),600);}
          // Load cache for default group
          setGroup('thai');
        },900);
      }
    }).catch(()=>{});
  },600);
}

// ─── Clock & Rescan status ──────────────────────────────────────
function updateClock(){document.getElementById('n-clock').textContent=new Date().toLocaleTimeString('th-TH');}
setInterval(updateClock,1000);updateClock();

function pollRescan(){
  api('/api/rescan-status').then(d=>{
    const el=document.getElementById('n-rescan');
    if(el&&d.next_time) el.textContent='Next scan: '+new Date(d.next_time).toLocaleTimeString('th-TH',{hour:'2-digit',minute:'2-digit'});
  }).catch(()=>{});
}
pollRescan();setInterval(pollRescan,60000);

// ─── Init ───────────────────────────────────────────────────────
pollStartup();
</script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.min.js"></script>
</body>
</html>
"""


# ─────────────────────────── Flask Routes ───────────────────────────

def create_app():
    try:
        from flask import Flask, request, jsonify
    except ImportError:
        print("[ERROR] Flask not installed. Run:  pip install flask")
        sys.exit(1)

    app = Flask(__name__)
    app.config["JSON_SORT_KEYS"] = False

    @app.route("/")
    def index():
        from flask import Response
        return Response(HTML, mimetype="text/html")

    @app.route("/api/portfolio", methods=["GET"])
    def api_portfolio_get():
        from flask import jsonify
        positions = load_portfolio()
        all_cached = {}
        for g in ["thai","us","crypto","etf"]:
            c = load_cache(g)
            if c:
                for r in c.get("results",[]): all_cached[r["ticker"]] = r
        missing = [p["ticker"] for p in positions if p["ticker"] not in all_cached]
        if missing:
            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = {pool.submit(_analyze, t, "6mo"): t for t in missing}
                for fut in as_completed(futures):
                    r = fut.result()
                    if r: all_cached[r["ticker"]] = r
        return jsonify([_calc_position(p, all_cached.get(p["ticker"],{})) for p in positions])

    @app.route("/api/portfolio/add", methods=["POST"])
    def api_portfolio_add():
        from flask import request, jsonify
        body   = request.get_json()
        ticker = body.get("ticker","").upper().strip()
        if not ticker: return jsonify({"error":"no ticker"}), 400
        lot = {
            "id":        str(uuid.uuid4())[:8],
            "buy_price": float(body.get("buy_price") or 0),
            "quantity":  float(body.get("quantity")  or 0),
            "buy_date":  body.get("buy_date",""),
            "note":      body.get("note",""),
        }
        positions = load_portfolio()
        existing  = next((p for p in positions if p["ticker"]==ticker), None)
        if existing:
            existing["lots"].append(lot)   # Add new lot to existing ticker
        else:
            positions.append({"ticker": ticker, "lots": [lot]})
        save_portfolio(positions)
        return jsonify({"ok": True})

    @app.route("/api/portfolio/update-lot", methods=["POST"])
    def api_portfolio_update_lot():
        from flask import request, jsonify
        body      = request.get_json()
        ticker    = body.get("ticker","").upper()
        lot_id    = body.get("lot_id","")
        positions = load_portfolio()
        for p in positions:
            if p["ticker"] == ticker:
                for l in p["lots"]:
                    if l["id"] == lot_id:
                        if "buy_price" in body: l["buy_price"] = float(body["buy_price"])
                        if "quantity"  in body: l["quantity"]  = float(body["quantity"])
                        if "buy_date"  in body: l["buy_date"]  = body["buy_date"]
                        if "note"      in body: l["note"]       = body["note"]
        save_portfolio(positions)
        return jsonify({"ok": True})

    @app.route("/api/portfolio/remove-lot", methods=["POST"])
    def api_portfolio_remove_lot():
        from flask import request, jsonify
        body      = request.get_json()
        ticker    = body.get("ticker","").upper()
        lot_id    = body.get("lot_id","")
        positions = load_portfolio()
        for p in positions:
            if p["ticker"] == ticker:
                p["lots"] = [l for l in p["lots"] if l["id"] != lot_id]
        # Remove ticker if no lots left
        positions = [p for p in positions if p["lots"]]
        save_portfolio(positions)
        return jsonify({"ok": True})

    @app.route("/api/portfolio/remove", methods=["POST"])
    def api_portfolio_remove():
        from flask import request, jsonify
        ticker    = request.get_json().get("ticker","").upper()
        positions = [p for p in load_portfolio() if p["ticker"] != ticker]
        save_portfolio(positions)
        return jsonify({"ok": True})

    @app.route("/api/exchange-rate")
    def api_exchange_rate():
        from flask import jsonify
        import contextlib, io, logging
        try:
            import yfinance as yf
            logging.getLogger("yfinance").setLevel(logging.CRITICAL)
            with contextlib.redirect_stderr(io.StringIO()):
                raw = yf.download("USDTHB=X", period="5d", progress=False)
            if isinstance(raw.columns, pd.MultiIndex):
                raw.columns = raw.columns.get_level_values(0)
            rate = float(raw["Close"].dropna().iloc[-1]) if not raw.empty else 35.0
        except Exception:
            rate = 35.0
        return jsonify({"thb_per_usd": round(rate, 4), "usd_per_thb": round(1/rate, 6)})

    @app.route("/api/startup-status")
    def api_startup_status():
        from flask import jsonify
        all_from_cache = all(g["done"] and g["progress"]==100 for g in _startup["groups"])
        return jsonify({
            "running":        _startup["running"],
            "done":           _startup["done"],
            "groups":         _startup["groups"],
            "all_from_cache": all_from_cache and _startup["done"],
        })

    @app.route("/api/cache")
    def api_cache():
        from flask import request, jsonify
        group = request.args.get("group", "thai")

        # "all" = merge thai + us + crypto caches
        if group == "all":
            merged, timestamps = [], []
            for g in ["thai", "us", "crypto", "etf"]:
                c = load_cache(g)
                if c:
                    for r in c.get("results", []):
                        merged.append({**r, "_group": g})
                    if c.get("timestamp"): timestamps.append(c["timestamp"])
            if not merged:
                return jsonify({"exists": False, "group": "all"})
            zone_rank = {z: i for i, z in enumerate(ZONE_ORDER)}
            merged.sort(key=lambda r: (zone_rank.get(r["zone"], 99), r["signal_age"] or 999))
            oldest = min(timestamps) if timestamps else None
            return jsonify({
                "exists": True, "group": "all",
                "timestamp": oldest, "period": "mixed", "days": 3, "method": "cdc",
                "total": len(merged), "results": merged, "age_hours": None,
            })

        c = load_cache(group)
        if not c:
            return jsonify({"exists": False, "group": group})
        try:
            saved = datetime.fromisoformat(c["timestamp"])
            age   = round((datetime.now() - saved).total_seconds() / 3600, 1)
        except Exception:
            age = None
        return jsonify({
            "exists":    True,
            "timestamp": c.get("timestamp"),
            "group":     c.get("group", group),
            "period":    c.get("period", "2y"),
            "days":      c.get("days", 3),

            "total":     c.get("total", 0),
            "age_hours": age,
            "results":   c.get("results", []),
        })

    @app.route("/api/ticker-info/<ticker>")
    def api_ticker_info(ticker):
        from flask import jsonify
        import yfinance as yf, math
        try:
            info = yf.Ticker(ticker).info
            def safe(v):
                try: return None if (v is None or (isinstance(v, float) and math.isnan(v))) else v
                except: return None
            return jsonify({
                "name":           safe(info.get("longName")) or ticker,
                "sector":         safe(info.get("sector", "")),
                "industry":       safe(info.get("industry", "")),
                "country":        safe(info.get("country", "")),
                "website":        safe(info.get("website", "")),
                "summary":        safe(info.get("longBusinessSummary", "")),
                "marketCap":      safe(info.get("marketCap")),
                "employees":      safe(info.get("fullTimeEmployees")),
                "trailingPE":     safe(info.get("trailingPE")),
                "forwardPE":      safe(info.get("forwardPE")),
                "eps":            safe(info.get("trailingEps")),
                "totalRevenue":   safe(info.get("totalRevenue")),
                "revenueGrowth":  safe(info.get("revenueGrowth")),
                "earningsGrowth": safe(info.get("earningsGrowth")),
                "profitMargins":  safe(info.get("profitMargins")),
                "roe":            safe(info.get("returnOnEquity")),
                "debtToEquity":   safe(info.get("debtToEquity")),
                "dividendYield":  safe(info.get("dividendYield")),
                "beta":           safe(info.get("beta")),
                "targetMeanPrice":safe(info.get("targetMeanPrice")),
                "recommendation": safe(info.get("recommendationKey", "")),
                "52wHigh":        safe(info.get("fiftyTwoWeekHigh")),
                "52wLow":         safe(info.get("fiftyTwoWeekLow")),
            })
        except Exception as e:
            return jsonify({"error": str(e)}), 500

    @app.route("/api/scan", methods=["POST"])
    def api_scan():
        from flask import request, jsonify
        body   = request.get_json()
        group  = body.get("group", "thai")
        period = body.get("period", "2y")
        days   = int(body.get("days", 3))
        tickers = GROUPS.get(group, GROUPS["thai"])()
        scan_id = str(uuid.uuid4())[:8]
        _scans[scan_id] = {"progress": 0, "scanned": 0, "total": len(tickers), "done": False, "results": []}

        t = threading.Thread(target=_run_scan, args=(scan_id, tickers, period, days, group), daemon=True)
        t.start()
        return jsonify({"scan_id": scan_id, "total": len(tickers)})

    @app.route("/api/progress/<scan_id>")
    def api_progress(scan_id):
        from flask import jsonify
        state = _scans.get(scan_id)
        if not state:
            return jsonify({"error": "not found"}), 404
        return jsonify({
            "progress": state["progress"],
            "scanned":  state["scanned"],
            "total":    state["total"],
            "done":     state["done"],
            "results":  state["results"] if state["done"] else [],
        })

    # ── Watchlist ──────────────────────────────────────────────────────
    @app.route("/api/watchlist", methods=["GET"])
    def api_watchlist_get():
        from flask import jsonify
        items = load_watchlist()
        # Enrich with live data from cache
        all_cached = {}
        for g in ["thai","us","crypto","etf"]:
            c = load_cache(g)
            if c:
                for r in c.get("results",[]): all_cached[r["ticker"]] = r
        missing = [w["ticker"] for w in items if w["ticker"] not in all_cached]
        if missing:
            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = {pool.submit(_analyze, t, "6mo"): t for t in missing}
                for fut in as_completed(futures):
                    r = fut.result()
                    if r: all_cached[r["ticker"]] = r
        enriched = []
        for w in items:
            cr = all_cached.get(w["ticker"], {})
            enriched.append({
                **w,
                "price":       cr.get("price"),
                "zone":        cr.get("zone"),
                "last_action": cr.get("last_action"),
                "signal_age":  cr.get("signal_age"),
                "last_date":   cr.get("last_date"),
                "last_price":  cr.get("last_price"),
                "spread_pct":  cr.get("spread_pct"),
                "closes":      cr.get("closes"),
            })
        return jsonify(enriched)

    @app.route("/api/watchlist/add", methods=["POST"])
    def api_watchlist_add():
        from flask import request, jsonify
        body   = request.get_json()
        ticker = body.get("ticker","").upper().strip()
        if not ticker: return jsonify({"error":"no ticker"}), 400
        items = load_watchlist()
        if any(w["ticker"] == ticker for w in items):
            return jsonify({"ok": True, "already": True})
        items.append({
            "ticker":     ticker,
            "note":       body.get("note",""),
            "added_date": datetime.now().strftime("%Y-%m-%d"),
        })
        save_watchlist(items)
        return jsonify({"ok": True})

    @app.route("/api/watchlist/remove", methods=["POST"])
    def api_watchlist_remove():
        from flask import request, jsonify
        ticker = request.get_json().get("ticker","").upper()
        items  = [w for w in load_watchlist() if w["ticker"] != ticker]
        save_watchlist(items)
        return jsonify({"ok": True})

    # ── Auto-rescan status ─────────────────────────────────────────────
    @app.route("/api/rescan-status")
    def api_rescan_status():
        from flask import jsonify
        return jsonify({
            "running":     _auto_rescan["running"],
            "next_time":   _auto_rescan["next_time"],
            "last_rescan": _auto_rescan["last_rescan"],
        })

    return app


def run_scan_blocking(group="thai", period="2y", days=3):
    """Scan แบบ blocking (ใช้ใน --scan-only mode) — รอจนเสร็จแล้ว save cache"""
    tickers = GROUPS.get(group, GROUPS["thai"])()
    total   = len(tickers)
    print(f"  Scanning {total} tickers  group={group}  period={period}")
    results, done = [], 0
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = {pool.submit(_analyze, t, period): t for t in tickers}
        for fut in as_completed(futures):
            done += 1
            r = fut.result()
            if r: results.append(r)
            pct = round(done / total * 100)
            bar = "\u2588" * (pct // 5) + "\u2591" * (20 - pct // 5)
            print(f"\r  [{bar}] {pct:3d}%  ({done}/{total})", end="", flush=True)
    print()
    zone_rank = {z: i for i, z in enumerate(ZONE_ORDER)}
    results.sort(key=lambda r: (zone_rank.get(r["zone"], 99), r["signal_age"] or 999))
    save_cache({
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "group": group, "period": period, "days": days,
        "total": len(results), "results": results,
    })
    print(f"  Done -- {len(results)} results cached.")
    return results


if __name__ == "__main__":
    try:
        import yfinance
    except ImportError:
        print("[ERROR] Missing packages. Run:  pip install flask yfinance pandas numpy")
        sys.exit(1)

    # -- scan-only mode: python cdc_web.py --scan-only [group] [period] [days] --
    if "--scan-only" in sys.argv:
        args   = sys.argv[sys.argv.index("--scan-only") + 1:]
        group  = args[0] if len(args) > 0 else "thai"
        period = args[1] if len(args) > 1 else "2y"
        days   = int(args[2]) if len(args) > 2 else 3
        print(f"\n  CDC ActionZone V3 -- Scanning ({group} / {period})")
        print("  " + "-"*38)
        run_scan_blocking(group=group, period=period, days=days)
        sys.exit(0)

    # -- server mode --
    app = create_app()
    print("\n  CDC ActionZone V3 - Web Dashboard")
    print("  Dashboard: http://localhost:5000")
    print("  Press Ctrl+C to stop\n")
    threading.Thread(target=_auto_scan_all,    daemon=True).start()
    threading.Thread(target=_auto_rescan_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=5000, debug=False, use_reloader=False)
