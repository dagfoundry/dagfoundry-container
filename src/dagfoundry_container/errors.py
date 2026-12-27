"""Only public error codes cross the container boundary."""


class RuntimeFailure(Exception):
    """An expected failure. Never include row or request data in the code."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code
