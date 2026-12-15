# Pipeline principal de metais - validação preventiva, coleta e envio.
import os
import sys
import json
from datetime import datetime
from zoneinfo import ZoneInfo

from collector_unified import collect_all
from report_unified import generate_all_reports
from telegram_sender import send


def validate_secrets():
    missing = [
        name for name in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID_METALS")
        if not os.getenv(name)
    ]
    if missing:
        raise RuntimeError("Secrets ausentes: " + ", ".join(missing))


def main():
    print("== METALS REPORTER INICIANDO ==")
    validate_secrets()
    print("[OK] Secrets necessários presentes")

    snapshot = collect_all()
    metals = snapshot.get("metals", {})
    if len(metals) < 2:
        raise RuntimeError(f"Coleta insuficiente para relatório: {len(metals)} ativo(s)")

    reports = generate_all_reports(snapshot)
    if not reports:
        raise RuntimeError("Nenhum relatório foi gerado a partir do snapshot.")
    print(f"[OK] {len(reports)} relatórios gerados")

    failures = []
    os.makedirs("delivery", exist_ok=True)
    receipt_path = "delivery/telegram-delivery.jsonl"
    for index, report in enumerate(reports, start=1):
        first_line = report.split("\n")[0]
        try:
            result = send(report)
            if not result.get("ok") or not isinstance(result.get("message_id"), int):
                raise RuntimeError(f"Telegram não confirmou message_id: {result}")
            evidence = {
                "report": "metals",
                "report_key": f"report_{index}",
                "title": first_line,
                "method": "sendMessage",
                "message_id": result["message_id"],
                "date_brt": datetime.now(ZoneInfo("America/Sao_Paulo")).date().isoformat(),
                "timestamp_utc": datetime.now(ZoneInfo("UTC")).isoformat(),
                "run_id": os.getenv("GITHUB_RUN_ID"),
                "repository": os.getenv("GITHUB_REPOSITORY"),
            }
            with open(receipt_path, "a", encoding="utf-8") as receipt_file:
                receipt_file.write(json.dumps(evidence, ensure_ascii=False) + "\n")
            print(f"[OK] Enviado e comprovado: {first_line} (message_id={result['message_id']})")
        except Exception as exc:
            failures.append(f"{first_line}: {exc}")
            print(f"[ERRO ENVIO] {first_line}: {exc}", file=sys.stderr)

    if failures:
        raise RuntimeError("Falhas de envio: " + " | ".join(failures))

    if snapshot.get("collection_errors"):
        print("[AVISO] Pipeline concluído com coleta parcial.")
        for name, error in snapshot["collection_errors"].items():
            print(f"[AVISO COLETA] {name}: {error}")

    print("== CONCLUÍDO ==")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"[ERRO FATAL] {e}", file=sys.stderr)
        sys.exit(1)
