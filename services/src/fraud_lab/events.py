from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


class Transaction(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    transaction_id: UUID = Field(default_factory=uuid4)
    card_id: str = Field(min_length=1)
    merchant_id: str = Field(min_length=1)
    amount_minor: int = Field(gt=0)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    country: str = Field(pattern=r"^[A-Z]{2}$")
    event_time_ms: int = Field(gt=0)
