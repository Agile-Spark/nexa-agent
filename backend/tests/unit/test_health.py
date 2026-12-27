from fastapi.testclient import TestClient

from api.admin.app import app


def test_health_is_not_ready_without_db() -> None:
    client = TestClient(app)
    for path in ("/health", "/api/health"):
        response = client.get(path)
        assert response.status_code == 503
        assert response.json() == {"status": "not_ready"}
