# Pipeline principal de metais — recibo com evidência por ativo.
import json
import os
import sys
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from collector_unified import METALS, collect_all
from report_unified import generate_all_reports
from telegram_sender import send


def _csv_env(name):
    return [item.strip() for item in os.getenv(name, "").split(",") if item.strip()]


def send_reports(asset_names, reports, send_fn):
    """Send one report per asset and count delivery only with Telegram message_id evidence."""
    if len(asset_names) != len(reports):
        raise ValueError(
            f"Relatórios desalinhados: {len(asset_names)} ativos para {len(reports)} relatórios"
        )

    delivered = set()
    message_ids = {}
    send_errors = []

    for asset_name, report in zip(asset_names, reports):
        try:
            result = send_fn(report)
            if not isinstance(result, dict) or not result.get("ok"):
                raise RuntimeError("Telegram retornou resposta sem ok=true")
            message_id = (result.get("result") or {}).get("message_id")
            if message_id is None:
                raise RuntimeError("Telegram não retornou message_id; entrega não comprovada")
            delivered.add(asset_name)
            message_ids[asset_name] = message_id
            print(f"[OK] Enviado: {asset_name}; message_id={message_id}")
        except Exception as exc:
            detail = f"{asset_name}: {exc}"
            send_errors.append(detail)
            print(f"[ERRO ENVIO] {detail}", file=sys.stderr)

    return delivered, message_ids, send_errors


def write_delivery_result(delivered, collection_errors, send_errors, message_ids=None):
    expected = list(METALS.keys())
    delivered = sorted(set(delivered).intersection(expected))
    missing = [name for name in expected if name not in delivered]
    if not missing:
        status = "DELIVERED"
    elif delivered:
        status = "PARTIAL"
    else:
        status = "FAILED"

    now = datetime.now(timezone.utc)
    receipt = {
        "report": "metals",
        "status": status,
        "timestamp_utc": now.isoformat(),
        "date_brt": now.astimezone(ZoneInfo("America/Sao_Paulo")).date().isoformat(),
        "run_id": os.getenv("GITHUB_RUN_ID"),
        "repository": os.getenv("GITHUB_REPOSITORY"),
        "expected_assets": expected,
        "delivered_assets": delivered,
        "message_ids": message_ids or {},
        "missing_assets": missing,
        "collection_errors": collection_errors,
        "send_errors": send_errors,
    }
    os.makedirs("delivery", exist_ok=True)
    with open("delivery/result.json", "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False, indent=2)
    print(f"[DELIVERY] status={status}; delivered={len(delivered)}/{len(expected)}; missing={missing}")
    return receipt


def main():
    print("== METALS REPORTER INICIANDO ==")
    if not os.getenv("TELEGRAM_BOT_TOKEN") or not os.getenv("TELEGRAM_CHAT_ID_METALS"):
        raise RuntimeError("Secrets ausentes: TELEGRAM_BOT_TOKEN e/ou TELEGRAM_CHAT_ID_METALS")

    only_assets = _csv_env("METALS_ONLY_ASSETS")
    already_delivered = _csv_env("METALS_ALREADY_DELIVERED")
    if only_assets:
        print(f"[RECOVERY] Execução seletiva: {only_assets}")
    if already_delivered:
        print(f"[RECOVERY] Preservando entregas anteriores: {already_delivered}")

    snapshot = collect_all(selected_assets=only_assets or None)
    metals = snapshot.get("metals", {})
    if not metals:
        write_delivery_result(already_delivered, snapshot.get("collection_errors", {}), ["Nenhum ativo coletado nesta execução"])
        raise RuntimeError("Nenhum ativo válido foi coletado para envio.")

    reports = generate_all_reports(snapshot)
    if not reports:
        write_delivery_result(already_delivered, snapshot.get("collection_errors", {}), ["Nenhum relatório foi gerado"])
        raise RuntimeError("Nenhum relatório foi gerado a partir do snapshot.")

    asset_names = list(metals.keys())
    print(f"[OK] {len(reports)} relatórios gerados")
    newly_delivered, message_ids, send_errors = send_reports(asset_names, reports, send)
    delivered = set(already_delivered).union(newly_delivered)

    receipt = write_delivery_result(
        delivered,
        snapshot.get("collection_errors", {}),
        send_errors,
        message_ids,
    )
    if send_errors:
        raise RuntimeError("Falhas de envio: " + " | ".join(send_errors))
    if receipt["status"] != "DELIVERED":
        print("[AVISO] Relatório parcial; ativos ausentes não foram classificados como entregues.")
    print("== CONCLUÍDO ==")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"[ERRO FATAL] {exc}", file=sys.stderr)
        sys.exit(1)
