import requests

OLLAMA_API = "http://ollama:11434/api/embeddings"


def get_embedding(text: str, model: str = "nomic-embed-text"):
    payload = {"model": model, "prompt": text}
    response = requests.post(OLLAMA_API, json=payload, timeout=30)
    response.raise_for_status()
    data = response.json()
    return data.get("embedding")
