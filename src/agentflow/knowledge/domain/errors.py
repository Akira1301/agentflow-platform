from uuid import UUID


class KnowledgeError(Exception):
    """Base error for the knowledge module."""


class KnowledgeValidationError(KnowledgeError):
    pass


class KnowledgeBaseNotFoundError(KnowledgeError):
    def __init__(self, knowledge_base_id: UUID) -> None:
        super().__init__(f"Knowledge base {knowledge_base_id} was not found")


class DocumentNotFoundError(KnowledgeError):
    def __init__(self, document_id: UUID) -> None:
        super().__init__(f"Document {document_id} was not found")


class DuplicateDocumentError(KnowledgeError):
    def __init__(self) -> None:
        super().__init__("The same document is already uploaded to this knowledge base")


class DocumentStatusTransitionError(KnowledgeError):
    pass


class KnowledgeIndexingError(KnowledgeError):
    pass
