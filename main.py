import base64
import hashlib
import hmac
import json
import time
from pathlib import Path

from azure.storage.blob import ContentSettings
from fastapi import Depends, FastAPI, File, HTTPException, UploadFile
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

from azure_clients import get_blob_container

USERNAME = "prajwal"
PASSWORD = "trainer"
JWT_SECRET = b"day-2-demo-secret"

app = FastAPI()
bearer = HTTPBearer()


class Login(BaseModel):
    username: str
    password: str


def encode_part(value):
    if isinstance(value, dict):
        json_text = json.dumps(value)
        value = json_text.encode()

    encoded_value = base64.urlsafe_b64encode(value)

    return encoded_value.rstrip(b"=").decode()


def create_signature(message):
    signature = hmac.new(
        JWT_SECRET,
        message.encode(),
        hashlib.sha256,
    ).digest()

    return encode_part(signature)


def decode_payload(payload):
    padding = "=" * (-len(payload) % 4)
    decoded_bytes = base64.urlsafe_b64decode(payload + padding)

    return json.loads(decoded_bytes)


def create_jwt(username):
    header = encode_part({"alg": "HS256", "typ": "JWT"})
    payload = encode_part({"sub": username, "exp": int(time.time()) + 3600})
    message = f"{header}.{payload}"
    signature = create_signature(message)

    return f"{message}.{signature}"


def read_jwt(token):
    try:
        header, payload, signature = token.split(".")
        message = f"{header}.{payload}"
        correct_signature = create_signature(message)

        if not hmac.compare_digest(signature, correct_signature):
            return None

        user_data = decode_payload(payload)

        if user_data["exp"] < time.time():
            return None

        return user_data

    except Exception:
        return None


@app.post("/token")
def create_token(login: Login):
    if login.username != USERNAME or login.password != PASSWORD:
        raise HTTPException(status_code=401, detail="Invalid username or password")

    return {"access_token": create_jwt(login.username), "token_type": "bearer"}


def current_user(credentials: HTTPAuthorizationCredentials = Depends(bearer)):
    user = read_jwt(credentials.credentials)

    if user is None:
        raise HTTPException(status_code=401, detail="Invalid or expired token")

    return user


@app.get("/protected")
def protected(user: dict = Depends(current_user)):
    return {"message": f"Hello, {user['sub']}"}


@app.post("/upload")
def upload_csv(file: UploadFile = File(...), user: dict = Depends(current_user)):
    filename = Path(file.filename or "").name

    if not filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Only .csv files are accepted")

    # Timestamp prefix keeps every upload; ingest.py picks the newest by default.
    blob_name = f"{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}_{filename}"
    container = get_blob_container()
    blob = container.upload_blob(
        blob_name,
        file.file,
        overwrite=True,
        content_settings=ContentSettings(content_type="text/csv"),
    )

    return {
        "container": container.container_name,
        "blob": blob_name,
        "size_bytes": blob.get_blob_properties().size,
        "uploaded_by": user["sub"],
    }
