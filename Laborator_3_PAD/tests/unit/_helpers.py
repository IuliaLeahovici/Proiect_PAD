class Request:
    def __init__(self, body, media):
        self.body = body
        self.headers = {"content-type": media}
    async def stream(self):
        yield self.body
