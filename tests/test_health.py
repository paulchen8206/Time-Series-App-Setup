from fastapi.testclient import TestClient

from time_series_app.main import app


def test_health_endpoint() -> None:
    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == 200
    assert "ok" in response.json()
