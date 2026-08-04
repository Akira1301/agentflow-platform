class MessagingError(Exception):
    """Base class for messaging failures."""


class MessageSerializationError(MessagingError):
    """The message does not match the supported contract."""


class MessagePublishError(MessagingError):
    """The broker did not accept a message."""


class OutboxClaimLostError(MessagingError):
    """An outbox claim was recovered by another publisher."""
