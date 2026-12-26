from typing import Self

from pydantic import AwareDatetime, BaseModel, Field, model_validator


class CollectionStateWrite(BaseModel):
    """The whole state. Every field is required, so a field left out cannot end a pause by accident."""

    version: int = Field(ge=0, le=2**63 - 1, description="Orders the writes; only a newer version is stored")
    paused_from: AwareDatetime | None = Field(
        description=(
            "When the pause began, or null when there is none. The first pull after the pause goes back to it. "
            "Whether collection is paused depends on paused_until alone, so a paused_from slightly ahead of "
            "this server's clock is accepted and the pause holds at once"
        )
    )
    paused_until: AwareDatetime | None = Field(description="When the pause ends by itself, or null when there is none")
    not_before: AwareDatetime | None = Field(description="Nothing that begins before this is taken in")

    @model_validator(mode="after")
    def _a_pause_has_both_ends(self) -> Self:
        if (self.paused_from is None) != (self.paused_until is None):
            raise ValueError("paused_from and paused_until are set together, or both null")
        return self


class CollectionStateVersion(BaseModel):
    version: int = Field(description="The version stored now: the one sent, or a newer one that was kept")
