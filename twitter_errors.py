import requests


def raise_if_discontinued(error: Exception) -> None:
    if not isinstance(error, requests.HTTPError):
        return
    response = error.response
    if response is None or response.status_code != 410:
        return
    try:
        body = response.json()
    except ValueError:
        return
    if isinstance(body, dict) and body.get("code") == "service_discontinued":
        raise RuntimeError("TwitterAPI.io has permanently discontinued its API. Stopping collection.") from error
