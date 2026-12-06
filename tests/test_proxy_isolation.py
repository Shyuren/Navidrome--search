import httpx

from tests.test_proxy import client_for, reply


async def test_upstream_cookie_jar_is_never_shared_between_callers():
    cookies = []

    def handler(request):
        cookies.append(request.headers.get("cookie"))
        return reply(b"ok", headers=[("set-cookie", "session=admin; Path=/")])

    async with client_for(handler) as client:
        await client.get("/one", headers={"cookie": "session=user1"})
        client.cookies.clear()
        await client.get("/two")
        await client.get("/three", headers={"cookie": "session=user3"})
    assert cookies == ["session=user1", None, "session=user3"]


async def test_stream_response_is_closed_after_downstream_completion():
    class Stream(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self):
            yield b"stream"

        async def aclose(self):
            self.closed = True

    stream = Stream()
    async with client_for(lambda request: httpx.Response(200, stream=stream)) as client:
        assert (await client.get("/audio")).content == b"stream"
    assert stream.closed
