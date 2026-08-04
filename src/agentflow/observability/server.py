from prometheus_client import start_http_server


class MetricsServer:
    def __init__(self, port: int) -> None:
        self._server, self._thread = start_http_server(port)

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)
