import os
import re
import html
import time
import requests

_MIGRATED_CHAT_ID = None


def _plain_text(message: str) -> str:
    text = re.sub(r"</?(?:b|strong|i|em|u|s|strike|code|pre)>", "", message, flags=re.I)
    text = re.sub(r"<[^>]+>", "", text)
    return html.unescape(text)


def send(message: str, parse_mode: str = "HTML"):
    global _MIGRATED_CHAT_ID
    # Normalize escaped newline sequences across every generated report before Telegram delivery.
    message = message.replace("\\n", "\n")
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    original_chat_id = os.getenv("TELEGRAM_CHAT_ID_METALS")
    chat_id = _MIGRATED_CHAT_ID or original_chat_id
    if not token or not original_chat_id:
        raise RuntimeError("TELEGRAM_BOT_TOKEN e TELEGRAM_CHAT_ID_METALS devem estar configurados")

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    if len(message) > 4096:
        raise ValueError(f"Mensagem excede o limite do Telegram ({len(message)} caracteres)")

    def request_send(body):
        last_error = None
        for attempt in range(1, 4):
            try:
                response = requests.post(url, json=body, timeout=30)
                try:
                    result = response.json()
                except ValueError:
                    result = {"ok": False, "description": response.text[:1000]}
                if response.status_code >= 500 and attempt < 3:
                    print(f"[Telegram] HTTP {response.status_code}; retry {attempt}/3")
                    time.sleep(2 * attempt)
                    continue
                return response, result
            except requests.RequestException as exc:
                last_error = exc
                print(f"[Telegram] Falha de conexão; tentativa {attempt}/3: {exc}")
                if attempt < 3:
                    time.sleep(2 * attempt)
        raise RuntimeError(f"Erro de conexão com Telegram após 3 tentativas: {last_error}") from last_error

    def payload(target, text, mode):
        p = {"chat_id": target, "text": text, "disable_web_page_preview": True}
        if mode:
            p["parse_mode"] = mode
        return p

    response, result = request_send(payload(chat_id, message, parse_mode))
    if response.ok and result.get("ok"):
        return result

    migrate_id = (result.get("parameters") or {}).get("migrate_to_chat_id")
    if migrate_id:
        _MIGRATED_CHAT_ID = str(migrate_id)
        print("[Telegram] Migração para supergrupo detectada; ID atualizado em memória.")
        response, result = request_send(payload(_MIGRATED_CHAT_ID, message, parse_mode))
        if response.ok and result.get("ok"):
            print("[Telegram] Envio para supergrupo migrado concluído.")
            return result

    description = result.get("description", response.text[:1000])
    error_code = result.get("error_code", response.status_code)
    print(f"[Telegram] Envio rejeitado: HTTP={response.status_code}; code={error_code}; {description}")

    if parse_mode and parse_mode.upper() == "HTML":
        response, result = request_send(payload(_MIGRATED_CHAT_ID or chat_id, _plain_text(message), None))
        if response.ok and result.get("ok"):
            print("[Telegram] Envio fallback plain text concluído.")
            return result

    description = result.get("description", response.text[:1000])
    error_code = result.get("error_code", response.status_code)
    raise RuntimeError(f"Telegram API rejeitou a mensagem. HTTP={response.status_code}; error_code={error_code}; description={description}")
