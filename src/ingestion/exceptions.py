"""Exceptions raised while talking to the MoSPI API."""


class IIPApiError(Exception):
    """Base class: the API call could not be completed."""


class IIPApiHTTPError(IIPApiError):
    """The API answered with a non-success HTTP status (after retries, if retryable)."""

    def __init__(self, message: str, status_code: int | None = None, body: str | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.body = body


class IIPApiResponseError(IIPApiError):
    """The API answered 200 but the body is not the documented JSON envelope."""


class IIPApiRateLimitError(IIPApiHTTPError):
    """HTTP 429 persisted after all retries."""
