# Coleta unificada de metais via Yahoo Finance, com retries e validação.
import json
import math
import os
import time
from datetime import datetime, timezone, timedelta

import yfinance as yf

METALS = {
    "OURO": "GC=F",
    "PRATA": "SI=F",
    "COBRE": "HG=F",
    "PLATINA": "PL=F",
    "PALADIO": "PA=F",
    "NIQUEL": "NIY=F",
    "ETF_LITIO": "LIT",
    "MINERIO_FERRO": "TIO=F",
    "ALUMINIO": "ALI=F",
    "ZINCO": "ZNC=F",
    "ESTANHO": "TIN=F",
    "CHUMBO": "LEAD=F",
    "URANIO_PROXY": "URA",
    "TERRAS_RARAS_PROXY": "REMX",
}

RETRIES = 3
RETRY_DELAY = 2


def safe_round(value, digits=2):
    try:
        value = float(value)
        if not math.isfinite(value):
            return None
        return round(value, digits)
    except (TypeError, ValueError, OverflowError):
        return None


def fetch_metal_data(symbol, ticker):
    last_error = None
    for attempt in range(1, RETRIES + 1):
        try:
            hist = yf.Ticker(ticker).history(period="1mo", auto_adjust=False, timeout=20)
            if hist is None or hist.empty or "Close" not in hist.columns:
                raise ValueError("Yahoo Finance retornou histórico vazio")
            hist = hist.dropna(subset=["Close"])
            if hist.empty:
                raise ValueError("Histórico sem preços de fechamento válidos")

            current = hist.iloc[-1]
            current_price = safe_round(current["Close"])
            if current_price is None:
                raise ValueError("Preço atual inválido")

            # Daily change: latest close versus previous available trading close.
            previous_close = safe_round(hist.iloc[-2]["Close"]) if len(hist) >= 2 else None
            change_24h = (
                safe_round(((current_price - previous_close) / previous_close) * 100)
                if previous_close not in (None, 0) else None
            )

            # 7-calendar-day change: compare with the latest observation on/before
            # the target date, not the first row of an arbitrary 10-day window.
            latest_date = hist.index[-1]
            target_date = latest_date - timedelta(days=7)
            eligible = hist.loc[hist.index <= target_date]
            prior_7d = safe_round(eligible.iloc[-1]["Close"]) if len(eligible) else None
            change_7d = (
                safe_round(((current_price - prior_7d) / prior_7d) * 100)
                if prior_7d not in (None, 0) else None
            )

            return {
                "ticker": ticker,
                "price": current_price,
                "change_24h": change_24h,
                "change_7d": change_7d,
                "observed_at": str(latest_date.date()),
                "high": safe_round(current.get("High")),
                "low": safe_round(current.get("Low")),
                "volume": safe_round(current.get("Volume"), 0),
            }
        except Exception as exc:
            last_error = exc
            print(f"[AVISO] {symbol} tentativa {attempt}/{RETRIES}: {exc}")
            if attempt < RETRIES:
                time.sleep(RETRY_DELAY * attempt)

    raise RuntimeError(f"Falha final em {symbol} ({ticker}): {last_error}")


def collect_all(selected_assets=None):
    now = datetime.now(timezone.utc)
    snapshot = {
        "date": now.strftime("%d/%m/%Y"),
        "time": now.strftime("%H:%M UTC"),
        "metals": {},
        "collection_errors": {},
        "expected_assets": list(METALS.keys()),
        "collection_scope": list(selected_assets) if selected_assets else list(METALS.keys()),
    }

    selected = set(selected_assets or METALS.keys())
    unknown = selected - set(METALS.keys())
    if unknown:
        raise ValueError(f"Ativos desconhecidos para recuperação: {sorted(unknown)}")

    print(f"[COLETA] Iniciando coleta de metais ({len(selected)}/{len(METALS)})...")
    for name, ticker in METALS.items():
        if name not in selected:
            continue
        try:
            data = fetch_metal_data(name, ticker)
            snapshot["metals"][name] = data
            print(f"[OK] {name} coletado: {data['price']}")
        except Exception as exc:
            snapshot["collection_errors"][name] = str(exc)
            print(f"[ERRO] {name}: {exc}")

    print(f"[COLETA] Sucesso: {len(snapshot['metals'])}/{len(METALS)}")
    print(f"[COLETA] Falhas: {len(snapshot['collection_errors'])}")

    # Mesmo sem ativos válidos, devolva o snapshot para que o runner possa
    # produzir um recibo PARTIAL/FAILED preservando entregas anteriores.
    with open("snapshot.json", "w", encoding="utf-8") as f:
        json.dump(snapshot, f, indent=2, ensure_ascii=False)

    return snapshot


if __name__ == "__main__":
    print(json.dumps(collect_all(), indent=2, ensure_ascii=False))
