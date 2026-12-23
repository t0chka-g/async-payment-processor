"""Локальный webhook-получатель для интеграционных тестов"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field


@dataclass
class RecordedWebhook:
    """Зафиксированный входящий webhook-запрос"""

    headers: dict[str, str]
    body: bytes


@dataclass
class LocalWebhookReceiver:
    """Управляемый HTTP-получатель на loopback-интерфейсе"""

    host: str = "127.0.0.1"
    status_code: int = 204
    status_codes: list[int] | None = None
    drop_response: bool = False
    requests: list[RecordedWebhook] = field(default_factory=list)
    _server: asyncio.AbstractServer | None = None
    port: int = 0

    def _next_status_code(self) -> int:
        """Возвращает код ответа для текущего запроса"""
        if self.status_codes:
            return self.status_codes.pop(0)
        return self.status_code

    @property
    def url(self) -> str:
        """Возвращает HTTP URL получателя"""
        return f"http://{self.host}:{self.port}/hooks"

    async def start(self) -> None:
        """Запускает сервер на свободном порту"""
        self._server = await asyncio.start_server(self._handle, self.host, 0)
        sockets = self._server.sockets
        if not sockets:
            raise RuntimeError("Webhook receiver did not bind a socket")
        self.port = int(sockets[0].getsockname()[1])

    async def stop(self) -> None:
        """Останавливает сервер"""
        if self._server is None:
            return
        self._server.close()
        await self._server.wait_closed()
        self._server = None

    async def _handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Читает HTTP-запрос и отвечает либо обрывает соединение"""
        try:
            header_bytes = await reader.readuntil(b"\r\n\r\n")
            header_text = header_bytes.decode("iso-8859-1")
            lines = header_text.split("\r\n")
            headers: dict[str, str] = {}
            content_length = 0
            for line in lines[1:]:
                if not line or ":" not in line:
                    continue
                name, value = line.split(":", 1)
                headers[name.strip()] = value.strip()
                if name.strip().lower() == "content-length":
                    content_length = int(value.strip())
            body = await reader.readexactly(content_length) if content_length else b""
            self.requests.append(RecordedWebhook(headers=headers, body=body))
            if self.drop_response:
                writer.close()
                await writer.wait_closed()
                return
            status_code = self._next_status_code()
            reason = "No Content" if status_code == 204 else "OK"
            if status_code >= 500:
                reason = "Service Unavailable"
            elif status_code >= 400:
                reason = "Error"
            response = (
                f"HTTP/1.1 {status_code} {reason}\r\n"
                "Content-Length: 0\r\n"
                "Connection: close\r\n"
                "\r\n"
            )
            writer.write(response.encode("ascii"))
            await writer.drain()
        finally:
            if not writer.is_closing():
                writer.close()
                await writer.wait_closed()


@asynccontextmanager
async def running_webhook_receiver(
    *,
    status_code: int = 204,
    status_codes: list[int] | None = None,
    drop_response: bool = False,
) -> AsyncIterator[LocalWebhookReceiver]:
    """Поднимает локальный получатель на время теста"""
    receiver = LocalWebhookReceiver(
        status_code=status_code,
        status_codes=None if status_codes is None else list(status_codes),
        drop_response=drop_response,
    )
    await receiver.start()
    try:
        yield receiver
    finally:
        await receiver.stop()
