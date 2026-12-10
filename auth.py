import base64
import time
from pathlib import Path

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

def require_credentials(key_id, pem_path):
    """Stop startup when the example key id or a missing PEM would otherwise be used."""
    problems = []
    key = (key_id or "").strip()
    folded = key.upper()
    if not key or folded in {"YOUR-KEY-ID-HERE", "CHANGE_ME", "CHANGEME"} or folded.startswith("CHANGE_ME"):
        problems.append(
            "KALSHI_API_KEY_ID is empty or still a placeholder; set the key id from the Kalshi dashboard"
        )
    path = Path(pem_path) if pem_path else None
    if path is None or not path.is_file() or path.stat().st_size == 0:
        problems.append(f"KALSHI_PEM_PATH is missing or empty ({pem_path})")
    if problems:
        raise SystemExit("Refusing to start: " + "; ".join(problems))

def load_private_key(pem_path: str):
    with open(pem_path, "rb") as f:
        return serialization.load_pem_private_key(f.read(), password=None)

def sign_headers(private_key, key_id: str, method: str, path: str) -> dict:
    """Sign timestamp + method + path (query stripped)."""
    path_clean = path.split("?")[0]
    timestamp = str(int(time.time() * 1000))
    message = f"{timestamp}{method.upper()}{path_clean}".encode()
    signature = private_key.sign(
        message,
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.DIGEST_LENGTH,
        ),
        hashes.SHA256(),
    )
    return {
        "KALSHI-ACCESS-KEY": key_id,
        "KALSHI-ACCESS-TIMESTAMP": timestamp,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode(),
    }
